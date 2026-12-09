//! Private, attempt-bound applied state retained before a retry may admit new work.

use super::turn_step_types::{DurableStepAction, DurableStepResult};
use crate::error::{SessionError, SessionResult};
use adam_protocol::JsonValue;
use adam_workflow::{JournalValueRef, StepCtx, StepStatus};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const NAMESPACE: &str = "eve.internal.turn-step-progress.v1";

#[derive(Clone, Default)]
pub(crate) struct ProgressCapture(Arc<Mutex<Option<DurableStepResult>>>);

tokio::task_local! { static CURRENT: ProgressCapture; }

pub(crate) fn active() -> bool {
    CURRENT.try_with(|_| ()).is_ok()
}

pub(crate) fn retain(result: DurableStepResult) {
    let _ = CURRENT.try_with(|capture| *capture.0.lock() = Some(result));
}

impl ProgressCapture {
    pub(crate) async fn scope<T>(&self, future: impl std::future::Future<Output = T>) -> T {
        CURRENT.scope(self.clone(), future).await
    }
    pub(crate) fn snapshot(&self) -> Option<DurableStepResult> {
        self.0.lock().clone()
    }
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
    result: Option<DurableStepResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result_ref: Option<JournalValueRef>,
}

struct VerifiedRecord {
    attempt: u32,
    result: DurableStepResult,
}

fn invalid() -> SessionError {
    SessionError::message("The interrupted turn-step state could not be verified.")
}

pub(crate) struct ProgressJournal {
    step: StepCtx,
    input_sha256: String,
    source_step_id: String,
    source_attempt: u32,
    native_input: Option<JournalValueRef>,
}

impl ProgressJournal {
    pub(crate) async fn open(step: &StepCtx, input: &JsonValue) -> SessionResult<Self> {
        let native = step
            .engine()
            .store()
            .get_step(&step.run_id, &step.step_id)
            .await?;
        if native.run_id != step.run_id
            || native.step_id != step.step_id
            || step.step_name != "turnStep"
            || native.step_name != step.step_name
            || native.status != StepStatus::Running
            || native.attempt != step.attempt
            || native.input != *input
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
            source_step_id: step.step_id.clone(),
            source_attempt: step.attempt,
            input_sha256: format!("{:x}", Sha256::digest(serde_json::to_vec(input)?)),
        })
    }

    async fn records(&self) -> SessionResult<Vec<VerifiedRecord>> {
        if let Some(input) = &self.native_input {
            let mut records = Vec::new();
            for attempt in 1..=self.source_attempt {
                if let Some(result) = super::native_step_effect::load_progress(
                    &self.step,
                    &self.source_step_id,
                    attempt,
                    input,
                )
                .await?
                {
                    records.push(VerifiedRecord { attempt, result });
                }
            }
            return Ok(records);
        }
        let writer = self
            .step
            .writable(Some(&format!("{NAMESPACE}.{}", self.source_step_id)))?;
        writer.write_many(Vec::new()).await?;
        let count = writer
            .tail_index()
            .await?
            .checked_add(1)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(invalid)?;
        if count > 4 {
            return Err(invalid());
        }
        if count == 0 {
            return Ok(Vec::new());
        }
        let page = writer.read_chunks(0, count).await?;
        if page.start_index != 0 || page.chunks.len() != count {
            return Err(invalid());
        }
        let mut records = Vec::<VerifiedRecord>::new();
        for bytes in page.chunks {
            let record: Record = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            let result = match (record.version, record.result, record.result_ref) {
                (1, Some(result), None) => result,
                (2, None, Some(reference)) => serde_json::from_value(
                    self.step
                        .engine()
                        .store()
                        .get_journal_value(&self.step.run_id, &reference)
                        .await?,
                )
                .map_err(|_| invalid())?,
                _ => return Err(invalid()),
            };
            if record.run_id != self.step.run_id
                || record.step_id != self.source_step_id
                || record.input_sha256 != self.input_sha256
                || record.attempt == 0
                || record.attempt > self.source_attempt
                || result.fields.session_state.session_id != self.step.run_id
                || !matches!(result.action, DurableStepAction::Cancelled)
                || records
                    .last()
                    .is_some_and(|prior| prior.attempt >= record.attempt)
            {
                return Err(invalid());
            }
            crate::durable_session_store::read_durable_session(&result.fields.session_state)?;
            records.push(VerifiedRecord {
                attempt: record.attempt,
                result,
            });
        }
        writer.write_many(Vec::new()).await?;
        Ok(records)
    }

    pub(crate) async fn failed(
        step: &StepCtx,
        failed_id: &str,
        original_input: &JsonValue,
    ) -> SessionResult<DurableStepResult> {
        let native = step
            .engine()
            .store()
            .get_step(&step.run_id, failed_id)
            .await?;
        if native.run_id != step.run_id
            || native.step_id != failed_id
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
        let native_input = if super::turn_step_codec::has_native_input(original_input) {
            Some(super::native_step_effect::open(step, original_input).await?)
        } else {
            None
        };
        let journal = Self {
            native_input,
            step: step.clone(),
            source_step_id: native.step_id,
            source_attempt: native.attempt,
            input_sha256: format!("{:x}", Sha256::digest(serde_json::to_vec(original_input)?)),
        };
        let records = journal.records().await?;
        let last = records
            .last()
            .filter(|record| record.attempt == journal.source_attempt)
            .ok_or_else(invalid)?;
        Ok(last.result.clone())
    }

    pub(crate) async fn resume(&self) -> SessionResult<Option<DurableStepResult>> {
        // Native takeover is decided by the effect's admission/result, not partial state.
        if self.native_input.is_some() {
            return Ok(None);
        }
        let records = self.records().await?;
        match records.last() {
            None => Ok(None),
            Some(record) if record.attempt + 1 == self.step.attempt => {
                Ok(Some(record.result.clone()))
            }
            _ => Err(invalid()),
        }
    }

    pub(crate) async fn persist(&self, result: DurableStepResult) -> SessionResult<()> {
        let prior = self.records().await?;
        if prior
            .last()
            .is_some_and(|record| record.attempt >= self.step.attempt)
        {
            return Err(invalid());
        }
        if result.fields.session_state.session_id != self.step.run_id
            || !matches!(result.action, DurableStepAction::Cancelled)
        {
            return Err(invalid());
        }
        if let Some(input) = &self.native_input {
            let value = super::turn_step_codec::encode_result(&self.step, &result, true).await?;
            return super::native_step_effect::save_progress(&self.step, input, value).await;
        }
        let owner = self
            .step
            .owner
            .as_ref()
            .ok_or(adam_workflow::WorldError::ExecutionOwnershipLost)?;
        let reference = self
            .step
            .engine()
            .store()
            .put_journal_value_owned(&self.step.run_id, serde_json::to_value(&result)?, owner)
            .await?;
        let record = Record {
            version: 2,
            run_id: self.step.run_id.clone(),
            step_id: self.step.step_id.clone(),
            input_sha256: self.input_sha256.clone(),
            attempt: self.step.attempt,
            result: None,
            result_ref: Some(reference),
        };
        let writer = self
            .step
            .writable(Some(&format!("{NAMESPACE}.{}", self.source_step_id)))?;
        let append = writer.write(serde_json::to_vec(&record)?).await;
        if matches!(
            append,
            Err(adam_workflow::WorldError::ExecutionOwnershipLost)
        ) {
            return Err(adam_workflow::WorldError::ExecutionOwnershipLost.into());
        }
        let after = self.records().await?;
        if after
            .last()
            .is_none_or(|saved| saved.attempt != record.attempt || saved.result != result)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
