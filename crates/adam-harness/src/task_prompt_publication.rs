//! First publication of input parked beside native workflow tasks. This is not consent.
use std::collections::{BTreeMap, BTreeSet};

use adam_protocol::{InputRequestedData, RuntimeActionResult, StreamEventBody};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::coordination::{PENDING_COORDINATION_BATCH_KEY, PendingCoordinationBatch};
use crate::pending_input_batches::{PendingInputBatch, try_get_pending_input_batches};
use crate::types::{HarnessEmitFn, HarnessSession};
use crate::{HarnessError, HarnessResult};

pub(crate) const KEY: &str = "eve.runtime.taskPromptPublications";
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeferredPublication {
    coordination: String,
    task_ids: BTreeSet<String>,
    remaining: BTreeSet<String>,
    #[serde(default)]
    published: bool,
    #[serde(default)]
    answers: Vec<BoundAnswer>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BoundAnswer {
    request_id: String,
    fingerprint: String,
    candidate_id: Option<String>,
    #[serde(default)]
    delivered: bool,
}
fn invalid() -> HarnessError {
    HarnessError::type_error("The task-dependent prompt owner is unavailable")
}
fn digest(value: &impl Serialize) -> HarnessResult<String> {
    Ok(hex::encode(Sha256::digest(
        serde_json::to_vec(value).map_err(|_| invalid())?,
    )))
}
fn owner(session: &HarnessSession, batch: &PendingInputBatch) -> HarnessResult<String> {
    digest(&("task-prompt-v1", &session.session_id, batch))
}
fn records(session: &HarnessSession) -> HarnessResult<BTreeMap<String, DeferredPublication>> {
    session
        .state_value(KEY)
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| invalid()))
        .transpose()
        .map(Option::unwrap_or_default)
}
fn write(
    session: &HarnessSession,
    records: BTreeMap<String, DeferredPublication>,
) -> HarnessResult<HarnessSession> {
    if records.is_empty() {
        Ok(session.without_state_entry(KEY))
    } else {
        Ok(session.with_state_entry(KEY, serde_json::to_value(records).map_err(|_| invalid())?))
    }
}
fn current_coordination(
    session: &HarnessSession,
) -> HarnessResult<Option<PendingCoordinationBatch>> {
    session
        .state_value(PENDING_COORDINATION_BATCH_KEY)
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| invalid()))
        .transpose()
}

/// Captured only at the native task+input park, after workflow admission and batch creation.
pub(crate) fn defer_current(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let coordination = current_coordination(session)?.ok_or_else(invalid)?;
    if coordination.tasks.is_empty() {
        return Ok(session.clone());
    }
    let batch = try_get_pending_input_batches(session.state.as_ref())?
        .into_iter()
        .last()
        .ok_or_else(invalid)?;
    let event = batch.event.as_ref().ok_or_else(invalid)?;
    if event.sequence != coordination.event.sequence
        || event.step_index != coordination.event.step_index
        || event.turn_id != coordination.event.turn_id
    {
        return Err(invalid());
    }
    let task_ids = coordination
        .tasks
        .iter()
        .map(|task| task.call_id.clone())
        .collect::<BTreeSet<_>>();
    if task_ids.len() != coordination.tasks.len() {
        return Err(invalid());
    }
    let mut saved = records(session)?;
    saved.insert(
        owner(session, &batch)?,
        DeferredPublication {
            coordination: digest(&coordination)?,
            remaining: task_ids.clone(),
            task_ids,
            published: false,
            answers: Vec::new(),
        },
    );
    write(session, saved)
}

/// Hidden requests remain privately executable only after the original task coordination gate.
/// Neither a public event nor display metadata can clear this dependency.
pub(crate) fn is_hidden(
    session: &HarnessSession,
    batch: &PendingInputBatch,
) -> HarnessResult<bool> {
    let Some(record) = records(session)?.remove(&owner(session, batch)?) else {
        return Ok(false);
    };
    if record.published {
        return Ok(false);
    }
    if !record.remaining.is_subset(&record.task_ids) {
        return Err(invalid());
    }
    if let Some(current) = current_coordination(session)?
        && record.coordination != digest(&current)?
    {
        return Err(invalid());
    }
    Ok(true)
}

/// Reuse the existing coordinator's exact bound-result matching for EACH native task subset.
/// Runtime-action siblings do not delay publication once these tasks have actually completed.
pub(crate) fn observe_results(
    session: &HarnessSession,
    batch: &PendingCoordinationBatch,
    results: &[RuntimeActionResult],
) -> HarnessResult<HarnessSession> {
    let mut saved = records(session)?;
    let binding = digest(batch)?;
    for record in saved.values_mut().filter(|r| r.coordination == binding) {
        if !record.remaining.is_subset(&record.task_ids) {
            return Err(invalid());
        }
        record
            .remaining
            .retain(|id| !crate::coordination::has_bound_task_result(session, batch, id, results));
    }
    write(session, saved)
}

/// Called only by the native coordinator after result validation, after normal action-result
/// events on full completion. A partial task subset may publish while runtime actions still wait.
pub(crate) async fn publish_ready(
    session: &HarnessSession,
    batch: &PendingCoordinationBatch,
    emit: Option<&HarnessEmitFn>,
) -> HarnessResult<HarnessSession> {
    let mut saved = records(session)?;
    let binding = digest(batch)?;
    let mut ready = Vec::new();
    for pending in try_get_pending_input_batches(session.state.as_ref())? {
        let key = owner(session, &pending)?;
        if saved.get(&key).is_some_and(|record| {
            record.coordination == binding && record.remaining.is_empty() && !record.published
        }) {
            saved.get_mut(&key).expect("matched owner").published = true;
            ready.push(pending);
        }
    }
    if ready.is_empty() {
        return Ok(session.clone());
    }
    let next = write(session, saved)?;
    let next = crate::held_turn::input(&next, ready.last().expect("ready input"))?;
    let next = crate::prompt_selection::record_local_requests(&next).unwrap_or(next);
    crate::prompt_selection::publish_prompt_view(&next)?;
    if let Some(emit) = emit {
        for pending in ready {
            let event = pending.event.ok_or_else(invalid)?;
            emit(
                StreamEventBody::InputRequested(InputRequestedData {
                    requests: pending.requests,
                    sequence: event.sequence,
                    step_index: event.step_index,
                    turn_id: event.turn_id,
                }),
                None,
            )
            .await?;
        }
    }
    Ok(next)
}

pub(crate) fn prune(session: &HarnessSession, now: u64) -> HarnessResult<HarnessSession> {
    let mut saved = records(session)?;
    let live = try_get_pending_input_batches(session.state.as_ref())?
        .iter()
        .map(|batch| owner(session, batch))
        .collect::<HarnessResult<BTreeSet<_>>>()?;
    let stale = saved
        .iter()
        .filter(|(key, _)| !live.contains(*key))
        .flat_map(|(_, record)| record.answers.clone())
        .collect::<Vec<_>>();
    saved.retain(|owner, _| live.contains(owner));
    answers::retire(&write(session, saved)?, &stale, now)
}

#[cfg(test)]
#[path = "task_prompt_publication_tests.rs"]
mod tests;

#[path = "task_prompt_answers.rs"]
mod answers;
pub(crate) use answers::{candidate_for, retain_answers, take_answers};
