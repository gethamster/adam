//! Private, attempt-bound applied state retained before a retry may admit new work.

use super::turn_step_types::{DurableStepAction, DurableStepResult};
use crate::error::{SessionError, SessionResult};
use adam_protocol::JsonValue;
use adam_workflow::{StepCtx, StepStatus};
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
        Ok(Self {
            step: step.clone(),
            source_step_id: step.step_id.clone(),
            source_attempt: step.attempt,
            input_sha256: format!("{:x}", Sha256::digest(serde_json::to_vec(input)?)),
        })
    }

    async fn records(&self) -> SessionResult<Vec<Record>> {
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
        let mut records = Vec::<Record>::new();
        for bytes in page.chunks {
            let record: Record = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            if record.version != 1
                || record.run_id != self.step.run_id
                || record.step_id != self.source_step_id
                || record.input_sha256 != self.input_sha256
                || record.attempt == 0
                || record.attempt > self.source_attempt
                || record.result.fields.session_state.session_id != self.step.run_id
                || !matches!(record.result.action, DurableStepAction::Cancelled)
                || records
                    .last()
                    .is_some_and(|prior| prior.attempt >= record.attempt)
            {
                return Err(invalid());
            }
            crate::durable_session_store::read_durable_session(
                &record.result.fields.session_state,
            )?;
            records.push(record);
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
        let journal = Self {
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
        let record = Record {
            version: 1,
            run_id: self.step.run_id.clone(),
            step_id: self.step.step_id.clone(),
            input_sha256: self.input_sha256.clone(),
            attempt: self.step.attempt,
            result,
        };
        if record.result.fields.session_state.session_id != self.step.run_id
            || !matches!(record.result.action, DurableStepAction::Cancelled)
        {
            return Err(invalid());
        }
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
            .is_none_or(|saved| saved.attempt != record.attempt || saved.result != record.result)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
