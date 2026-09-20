//! Pending HITL batches and deferred step input on `session.state`
//! (`harness/pending-input-batches.ts`).

use adam_context::ContextReaderExt;
use adam_context::current_context;
use adam_context::keys::ACTIVITY_ROOT_TURN_ID_KEY;
use adam_protocol::{InputRequest, JsonValue, ModelMessage};
use serde::{Deserialize, Serialize};

use crate::error::{HarnessError, HarnessResult};
use crate::messages::coalesce_turn_inputs;
use crate::types::{HarnessSession, SessionStateMap, StepInput, state_entry};

pub const PENDING_INPUT_BATCHES_KEY: &str = "eve.runtime.pendingInputBatches";
/// Pre-collection singleton key; read once for sessions parked before the upgrade.
pub const LEGACY_PENDING_INPUT_BATCH_KEY: &str = "eve.runtime.pendingInputBatch";
pub const DEFERRED_STEP_INPUT_KEY: &str = "eve.runtime.deferredStepInput";
const DUPLICATE_REQUEST_ID_MESSAGE: &str = "Internal pending input invariant violated: requestId must be unique across all pending batches";

/// Stream-emit coordinates carried so a parked batch's resolution can attribute its events to
/// the turn and step that requested the input.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingInputBatchEvent {
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// One parked assistant turn's requests plus its withheld model output.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingInputBatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<PendingInputBatchEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_root_turn_id: Option<String>,
    pub requests: Vec<InputRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_auth_required_request_ids: Option<Vec<String>>,
    pub response_messages: Vec<ModelMessage>,
}

impl PendingInputBatch {
    pub fn request_ids(&self) -> impl Iterator<Item = &str> {
        self.requests
            .iter()
            .map(|request| request.request_id.as_str())
    }
    pub fn requires_response_auth(&self, request_id: &str) -> bool {
        self.response_auth_required_request_ids
            .as_ref()
            .is_some_and(|ids| ids.iter().any(|id| id == request_id))
    }
}

pub fn has_pending_input_batch(state: Option<&SessionStateMap>) -> bool {
    !get_pending_input_batches(state).is_empty()
}

/// The request ids across every pending HITL batch.
pub fn get_pending_input_request_ids(
    state: Option<&SessionStateMap>,
) -> std::collections::HashSet<String> {
    get_pending_input_batches(state)
        .iter()
        .flat_map(|batch| batch.requests.iter().map(|r| r.request_id.clone()))
        .collect()
}

fn coerce_pending_input_batch(value: &JsonValue) -> Option<PendingInputBatch> {
    let object = value.as_object()?;
    if !object.get("requests").is_some_and(JsonValue::is_array)
        || !object
            .get("responseMessages")
            .is_some_and(JsonValue::is_array)
    {
        return None;
    }
    serde_json::from_value(value.clone()).ok()
}

/// The ordered pending batches. A legacy singleton reads as a one-element list.
pub fn get_pending_input_batches(state: Option<&SessionStateMap>) -> Vec<PendingInputBatch> {
    try_get_pending_input_batches(state).unwrap_or_else(|error| {
        // eve throws; the harness surfaces the invariant violation at the write site instead.
        tracing::error!(error = %error, "pending input batches invariant violated");
        Vec::new()
    })
}

/// The ordered pending batches, failing on duplicate request ids.
pub fn try_get_pending_input_batches(
    state: Option<&SessionStateMap>,
) -> HarnessResult<Vec<PendingInputBatch>> {
    let batches: Vec<PendingInputBatch> = match state_entry(state, PENDING_INPUT_BATCHES_KEY) {
        Some(JsonValue::Array(entries)) => entries
            .iter()
            .filter_map(coerce_pending_input_batch)
            .collect(),
        _ => state_entry(state, LEGACY_PENDING_INPUT_BATCH_KEY)
            .and_then(coerce_pending_input_batch)
            .into_iter()
            .collect(),
    };
    assert_unique_request_ids(&batches)?;
    Ok(batches)
}

fn assert_unique_request_ids(batches: &[PendingInputBatch]) -> HarnessResult<()> {
    let mut seen = std::collections::HashSet::new();
    for batch in batches {
        for request in &batch.requests {
            if !seen.insert(request.request_id.as_str()) {
                return Err(HarnessError::type_error(format!(
                    "{DUPLICATE_REQUEST_ID_MESSAGE}: {}.",
                    serde_json::to_string(&request.request_id).expect("serializes")
                )));
            }
        }
    }
    Ok(())
}

/// Removes the given batches and keeps every other batch open.
pub fn remove_pending_input_batches(
    session: &HarnessSession,
    batches: &[PendingInputBatch],
) -> HarnessSession {
    let remaining: Vec<PendingInputBatch> = get_pending_input_batches(session.state.as_ref())
        .into_iter()
        .filter(|batch| !batches.contains(batch))
        .collect();
    set_pending_input_batches(session, remaining)
}

fn set_pending_input_batches(
    session: &HarnessSession,
    batches: Vec<PendingInputBatch>,
) -> HarnessSession {
    if let Err(error) = assert_unique_request_ids(&batches) {
        tracing::error!(error = %error, "refusing to persist duplicate pending input request ids");
    }
    let mut state = session.state.clone().unwrap_or_default();
    state.remove(LEGACY_PENDING_INPUT_BATCH_KEY);
    if batches.is_empty() {
        state.remove(PENDING_INPUT_BATCHES_KEY);
    } else {
        state.insert(
            PENDING_INPUT_BATCHES_KEY.into(),
            serde_json::to_value(&batches).expect("serializes"),
        );
    }
    session.with_state(Some(state))
}

/// Appends one pending HITL batch for a parked assistant turn.
pub fn append_pending_input_batch(
    session: &HarnessSession,
    event: Option<PendingInputBatchEvent>,
    activity_root_turn_id: Option<String>,
    requests: Vec<InputRequest>,
    response_auth_required_request_ids: Option<Vec<String>>,
    response_messages: Vec<ModelMessage>,
) -> HarnessSession {
    let mut batches = get_pending_input_batches(session.state.as_ref());
    batches.push(PendingInputBatch {
        event,
        activity_root_turn_id: activity_root_turn_id.or_else(|| {
            current_context().and_then(|ctx| ctx.lock().get(&ACTIVITY_ROOT_TURN_ID_KEY).cloned())
        }),
        requests,
        response_auth_required_request_ids,
        response_messages,
    });
    set_pending_input_batches(session, batches)
}

pub fn activity_root_turn_id_for_input_responses(
    state: Option<&SessionStateMap>,
    request_ids: &std::collections::HashSet<String>,
) -> Option<String> {
    get_pending_input_batches(state)
        .into_iter()
        .find(|batch| {
            batch
                .requests
                .iter()
                .any(|r| request_ids.contains(&r.request_id))
        })
        .and_then(|batch| batch.activity_root_turn_id)
}

pub fn activity_request_ids_for_root_turn(
    state: Option<&SessionStateMap>,
    root_turn_id: &str,
) -> Vec<String> {
    get_pending_input_batches(state)
        .into_iter()
        .filter(|batch| batch.activity_root_turn_id.as_deref() == Some(root_turn_id))
        .flat_map(|batch| batch.requests.into_iter().map(|r| r.request_id))
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Deferred step input
// ---------------------------------------------------------------------------------------------

/// Merges queued follow-up input into the current step input and clears it from session state.
/// With `prefer_current_input`, fresh input is returned alone and the queued input stays deferred.
pub fn consume_deferred_step_input(
    session: &HarnessSession,
    input: Option<StepInput>,
    prefer_current_input: bool,
) -> (Option<StepInput>, HarnessSession) {
    let Some(deferred) = get_deferred_step_input(session) else {
        return (input, session.clone());
    };
    if prefer_current_input && input.is_some() {
        return (input, session.clone());
    }
    let session = clear_deferred_step_input(session);
    match input {
        None => (Some(deferred), session),
        Some(input) => (Some(coalesce_turn_inputs(&deferred, &input)), session),
    }
}

pub fn has_deferred_step_input(session: &HarnessSession) -> bool {
    get_deferred_step_input(session).is_some()
}

pub fn get_deferred_step_input(session: &HarnessSession) -> Option<StepInput> {
    let value = session.state_value(DEFERRED_STEP_INPUT_KEY)?;
    serde_json::from_value(value.clone()).ok()
}

pub fn queue_deferred_step_input(session: &HarnessSession, input: &StepInput) -> HarnessSession {
    let deferred = match get_deferred_step_input(session) {
        None => input.clone(),
        Some(existing) => coalesce_turn_inputs(&existing, input),
    };
    session.with_state_entry(
        DEFERRED_STEP_INPUT_KEY,
        serde_json::to_value(deferred).expect("serializes"),
    )
}

fn clear_deferred_step_input(session: &HarnessSession) -> HarnessSession {
    session.without_state_entry(DEFERRED_STEP_INPUT_KEY)
}
