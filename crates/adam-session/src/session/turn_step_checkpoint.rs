//! Private completed-body receipts, separate from a workflow step's final completion ACK.

use adam_protocol::JsonValue;
use adam_workflow::{JournalValueRef, RunWritable, StepCtx, StepStatus};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value_ref: Option<JournalValueRef>,
}

pub(crate) struct TurnStepCheckpoint {
    step: StepCtx,
    writable: RunWritable,
    input_sha256: String,
    native_input: Option<JournalValueRef>,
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
        let native_input = if super::turn_step_codec::has_native_input(input) {
            Some(super::native_step_effect::open(step, input).await?)
        } else {
            None
        };
        Ok(Self {
            native_input,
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

    pub(crate) async fn interrupt_prior_evaluations(&self) -> SessionResult<()> {
        if let Some(input) = &self.native_input {
            super::native_step_effect::interrupt_prior(&self.step, input).await?;
        }
        Ok(())
    }

    pub(crate) async fn begin_evaluation(&self) -> SessionResult<()> {
        if let Some(input) = &self.native_input {
            super::native_step_effect::begin(&self.step, input).await?;
        }
        Ok(())
    }

    pub(crate) async fn load_complete(&self) -> SessionResult<Option<JsonValue>> {
        if let Some(input) = &self.native_input {
            return super::native_step_effect::load(
                &self.step,
                &self.step.step_id,
                self.step.attempt,
                input,
            )
            .await;
        }
        read_verified(
            &self.step,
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
        if super::turn_step_codec::has_native_input(original_input) {
            let owner = step
                .owner
                .as_ref()
                .ok_or(adam_workflow::WorldError::ExecutionOwnershipLost)?;
            let reference = step
                .engine()
                .store()
                .put_journal_value_owned(&step.run_id, original_input.clone(), owner)
                .await?;
            return super::native_step_effect::load(step, failed_id, native.attempt, &reference)
                .await;
        }
        let writable = step.writable(Some(&format!("{NAMESPACE}.{failed_id}")))?;
        let input_sha256 = format!("{:x}", Sha256::digest(serde_json::to_vec(original_input)?));
        read_verified(
            step,
            &writable,
            &step.run_id,
            failed_id,
            &input_sha256,
            native.attempt,
        )
        .await
    }

    pub(crate) async fn save_complete(&self, value: JsonValue) -> SessionResult<()> {
        if let Some(input) = &self.native_input {
            return super::native_step_effect::save(&self.step, input, value).await;
        }
        if let Some(prior) = self.load_complete().await? {
            return if prior == value {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        validate_value(&value, &self.step.run_id)?;
        let owner = self
            .step
            .owner
            .as_ref()
            .ok_or(adam_workflow::WorldError::ExecutionOwnershipLost)?;
        let reference = self
            .step
            .engine()
            .store()
            .put_journal_value_owned(&self.step.run_id, value.clone(), owner)
            .await?;
        let record = Record {
            version: 2,
            run_id: self.step.run_id.clone(),
            step_id: self.step.step_id.clone(),
            input_sha256: self.input_sha256.clone(),
            attempt: self.step.attempt,
            value: None,
            value_ref: Some(reference),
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
        if self.load_complete().await?.as_ref() != Some(&value) {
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
    if !matches!(
        (record.version, &record.value, &record.value_ref),
        (1, Some(_), None) | (2, None, Some(_))
    ) || record.run_id != run_id
        || record.step_id != step_id
        || record.input_sha256 != input_sha256
        || record.attempt == 0
        || record.attempt > max_attempt
    {
        return Err(invalid());
    }
    if let Some(reference) = &record.value_ref {
        reference.identity()?;
    }
    Ok(())
}

fn validate_value(value: &JsonValue, run_id: &str) -> SessionResult<()> {
    super::turn_step_codec::validate_result(value, run_id)
}

async fn read_verified(
    step: &StepCtx,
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
            let resolved = match (record.value, record.value_ref) {
                (Some(value), None) => value,
                (None, Some(reference)) => {
                    step.engine()
                        .store()
                        .get_journal_value(run_id, &reference)
                        .await?
                }
                _ => return Err(invalid()),
            };
            validate_value(&resolved, run_id)?;
            if value.as_ref().is_some_and(|prior| prior != &resolved) {
                return Err(invalid());
            }
            value = Some(resolved);
        }
    }
    writable.write_many(Vec::new()).await?;
    Ok(value)
}
