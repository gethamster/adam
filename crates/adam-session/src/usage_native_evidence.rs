//! Native usage is evidence on the current effect record, never a second recovery journal.
use super::{Record, invalid};
use crate::error::SessionResult;
use adam_harness::usage_handoff::UsageCheckpointer;
use adam_workflow::{JournalValueRef, StepCtx};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    version: u32,
    sealed: bool,
    observation: Record,
}

pub(super) async fn persist(
    step: &StepCtx,
    input: &JournalValueRef,
    observation: Record,
    mut sealed: bool,
) -> SessionResult<()> {
    let current = crate::session::native_step_effect::current(step)
        .await?
        .ok_or_else(invalid)?;
    if current.input != *input
        || observation.run_id != step.run_id
        || observation.session_id != step.run_id
        || observation.step_id != step.step_id
        || observation.attempt != step.attempt
        || observation.reserved > adam_harness::usage_handoff::MAX_CONTRIBUTIONS as u32
        || (current.phase == adam_workflow::SessionEffectPhase::Prepared
            && observation.reserved != 0)
    {
        return Err(invalid());
    }
    if let Some(previous) = &current.evidence {
        let old: Evidence = serde_json::from_value(
            step.engine()
                .store()
                .get_journal_value(&step.run_id, previous)
                .await?,
        )?;
        if old.version != 2
            || old.observation.input_sha256 != observation.input_sha256
            || old.observation.run_id != observation.run_id
            || old.observation.step_id != observation.step_id
            || old.observation.attempt != observation.attempt
            || old.observation.reserved > observation.reserved
            || old
                .observation
                .observations
                .iter()
                .any(|value| !observation.observations.contains(value))
            || (old.sealed
                && (old.observation.reserved != observation.reserved
                    || old.observation.observations != observation.observations))
        {
            return Err(invalid());
        }
        sealed |= old.sealed;
    }
    let usage = if sealed {
        if observation.observations.len() != observation.reserved as usize {
            return Err(invalid());
        }
        Some(serde_json::json!({
            "version":2,"run_id":observation.run_id,"step_id":observation.step_id,
            "attempt":observation.attempt,"input_sha256":observation.input_sha256,
            "reserved":observation.reserved,"observations":observation.observations,
        }))
    } else {
        None
    };
    let evidence = Evidence {
        version: 2,
        sealed,
        observation,
    };
    let evidence = serde_json::to_value(evidence)?;
    if serde_json::to_vec(&evidence)?.len() > super::MAX_RECORD_BYTES {
        return Err(invalid());
    }
    crate::session::native_step_effect::observe(step, input, evidence, usage).await
}

pub(super) fn checkpointer(
    step: &StepCtx,
    input: &JournalValueRef,
    digest: &str,
    manual_compaction: bool,
) -> UsageCheckpointer {
    let step = step.clone();
    let input = input.clone();
    let digest = digest.to_owned();
    let serial = Arc::new(tokio::sync::Mutex::new(()));
    Arc::new(move |snapshot| {
        let step = step.clone();
        let input = input.clone();
        let digest = digest.clone();
        let serial = serial.clone();
        Box::pin(async move {
            let _guard = serial.lock().await;
            let observation = Record::from_snapshot(&step, &digest, manual_compaction, snapshot);
            persist(&step, &input, observation, false)
                .await
                .map_err(|error| adam_harness::HarnessError::from_box(Box::new(error)))
        })
    })
}
