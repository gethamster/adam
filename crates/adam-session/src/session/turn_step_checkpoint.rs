//! Private completed-body receipts, separate from a workflow step's final completion ACK.

use adam_protocol::JsonValue;
use adam_workflow::{RunWritable, StepCtx, StepStatus};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::turn_step_types::DurableStepResult;
use crate::error::{SessionError, SessionResult};

const NAMESPACE: &str = "eve.internal.turn-step-completion.v1";
const PAGE_SIZE: usize = 128;

fn invalid() -> SessionError {
    SessionError::message("The retained turn-step result could not be verified.")
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    run_id: String,
    step_id: String,
    input_sha256: String,
    attempt: u32,
    value: JsonValue,
}

pub(crate) struct TurnStepCheckpoint {
    step: StepCtx,
    writable: RunWritable,
    input_sha256: String,
}

impl TurnStepCheckpoint {
    pub(crate) async fn open(step: &StepCtx, input: &JsonValue) -> SessionResult<Self> {
        let native = step
            .engine()
            .store()
            .get_step(&step.run_id, &step.step_id)
            .await?;
        if step.step_name != "turnStep"
            || native.step_name != step.step_name
            || native.status != StepStatus::Running
            || native.attempt != step.attempt
            || native.input != *input
            || step.step_id.is_empty()
        {
            return Err(invalid());
        }
        Ok(Self {
            step: step.clone(),
            writable: step.writable(Some(&format!("{NAMESPACE}.{}", step.step_id)))?,
            input_sha256: format!("{:x}", Sha256::digest(serde_json::to_vec(input)?)),
        })
    }

    fn validate(&self, record: &Record) -> SessionResult<()> {
        validate_record(
            record,
            &self.step.run_id,
            &self.step.step_id,
            &self.input_sha256,
            self.step.attempt,
        )
    }

    pub(crate) async fn load_complete(&self) -> SessionResult<Option<JsonValue>> {
        read_verified(
            &self.writable,
            &self.step.run_id,
            &self.step.step_id,
            &self.input_sha256,
            self.step.attempt,
        )
        .await
    }

    /// Reads a failed `turnStep`'s completion checkpoint without opening it for writes.
    ///
    /// Used by `interrupted_turn::recover` when a step body finished and saved its completion
    /// receipt, but every attempt to append the native `StepCompleted` event failed.
    pub(crate) async fn load_failed(
        step: &StepCtx,
        failed_id: &str,
        original_input: &JsonValue,
    ) -> SessionResult<Option<JsonValue>> {
        let native = step
            .engine()
            .store()
            .get_step(&step.run_id, failed_id)
            .await?;
        if native.run_id != step.run_id
            || native.step_id != failed_id
            || failed_id.is_empty()
            || native.status != StepStatus::Failed
            || native.step_name != "turnStep"
            || native.input != *original_input
            || native
                .error
                .as_ref()
                .and_then(|error| error.code.as_deref())
                != Some("STEP_RETRIES_EXHAUSTED")
        {
            return Err(invalid());
        }
        let writable = step.writable(Some(&format!("{NAMESPACE}.{failed_id}")))?;
        let input_sha256 = format!("{:x}", Sha256::digest(serde_json::to_vec(original_input)?));
        read_verified(
            &writable,
            &step.run_id,
            failed_id,
            &input_sha256,
            native.attempt,
        )
        .await
    }

    pub(crate) async fn save_complete(&self, value: JsonValue) -> SessionResult<()> {
        if let Some(prior) = self.load_complete().await? {
            return if prior == value {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let record = Record {
            version: 1,
            run_id: self.step.run_id.clone(),
            step_id: self.step.step_id.clone(),
            input_sha256: self.input_sha256.clone(),
            attempt: self.step.attempt,
            value,
        };
        self.validate(&record)?;
        let append = self
            .writable
            .write_many(vec![serde_json::to_vec(&record)?.into()])
            .await;
        if matches!(
            append,
            Err(adam_workflow::WorldError::ExecutionOwnershipLost)
        ) {
            return Err(adam_workflow::WorldError::ExecutionOwnershipLost.into());
        }
        // A committed append may lose its ACK. Reconcile the exact immutable result under
        // the same native fence; never rerun the body to discover whether its effects ran.
        if self.load_complete().await?.as_ref() != Some(&record.value) {
            return Err(invalid());
        }
        Ok(())
    }
}

fn validate_record(
    record: &Record,
    run_id: &str,
    step_id: &str,
    input_sha256: &str,
    max_attempt: u32,
) -> SessionResult<()> {
    if record.version != 1
        || record.run_id != run_id
        || record.step_id != step_id
        || record.input_sha256 != input_sha256
        || record.attempt == 0
        || record.attempt > max_attempt
    {
        return Err(invalid());
    }
    let result: DurableStepResult =
        serde_json::from_value(record.value.clone()).map_err(|_| invalid())?;
    if result.fields.session_state.session_id != run_id {
        return Err(invalid());
    }
    Ok(())
}

async fn read_verified(
    writable: &RunWritable,
    run_id: &str,
    step_id: &str,
    input_sha256: &str,
    max_attempt: u32,
) -> SessionResult<Option<JsonValue>> {
    writable.write_many(Vec::new()).await?;
    let end = writable
        .tail_index()
        .await?
        .checked_add(1)
        .and_then(|end| u64::try_from(end).ok())
        .ok_or_else(invalid)?;
    // turnStep uses the native default of three retries. One immutable receipt per
    // attempt is the largest valid prefix, including interrupted acknowledgements.
    if end > 4 {
        return Err(invalid());
    }
    let mut next = 0;
    let mut value: Option<JsonValue> = None;
    while next < end {
        let limit = (end - next).min(PAGE_SIZE as u64) as usize;
        let page = writable.read_chunks(next, limit).await?;
        if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
            return Err(invalid());
        }
        next += page.chunks.len() as u64;
        for bytes in page.chunks {
            let record: Record = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            validate_record(&record, run_id, step_id, input_sha256, max_attempt)?;
            if value.as_ref().is_some_and(|prior| prior != &record.value) {
                return Err(invalid());
            }
            value = Some(record.value);
        }
    }
    writable.write_many(Vec::new()).await?;
    Ok(value)
}
