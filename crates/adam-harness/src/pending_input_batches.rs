//! Pending HITL batches and deferred step input on `session.state`
//! (`harness/pending-input-batches.ts`).

use adam_context::ContextReaderExt;
use adam_context::current_context;
use adam_context::keys::{ACTIVITY_ROOT_TURN_ID_KEY, AUTH_KEY, SESSION_KEY};
use adam_protocol::{InputRequest, JsonValue, ModelMessage, SessionAuthContext};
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
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub workflow_calls:
        std::collections::BTreeMap<String, crate::workflow_admission::WorkflowCallDraft>,
    /// Original descriptors for pending turn-scoped dynamic calls, never model-visible.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub turn_tools: std::collections::BTreeMap<
        String,
        adam_context::dynamic_tool_metadata::CurrentDynamicToolMetadata,
    >,
    /// Policy-issued consent keys, private to this exact parked request.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub approval_memory:
        std::collections::BTreeMap<String, adam_definitions::approval::RememberRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<PendingInputBatchEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_root_turn_id: Option<String>,
    pub requests: Vec<InputRequest>,
    /// Narrow verified caller identity at the time this batch parked, never responder credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<SessionAuthContext>,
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
        Some(JsonValue::Array(entries)) => {
            entries.iter().try_for_each(assert_known_request_kinds)?;
            entries
                .iter()
                .filter_map(coerce_pending_input_batch)
                .collect()
        }
        _ => state_entry(state, LEGACY_PENDING_INPUT_BATCH_KEY)
            .and_then(coerce_pending_input_batch)
            .into_iter()
            .collect(),
    };
    assert_unique_request_ids(&batches)?;
    Ok(batches)
}

/// eve's resolver throws on a request kind it cannot route rather than treating the request as a
/// question; a typed decode would otherwise drop the whole batch silently.
fn assert_known_request_kinds(batch: &JsonValue) -> HarnessResult<()> {
    let requests = batch.get("requests").and_then(JsonValue::as_array);
    for request in requests.into_iter().flatten() {
        if let Some(kind) = request.get("kind").and_then(JsonValue::as_str)
            && serde_json::from_value::<adam_protocol::InputRequestKind>(JsonValue::from(kind))
                .is_err()
        {
            return Err(HarnessError::type_error(format!(
                "Unhandled pending input request kind: {kind}"
            )));
        }
    }
    Ok(())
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

pub(crate) fn set_pending_input_batches(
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
    batches.push(new_pending_input_batch(
        event,
        activity_root_turn_id,
        requests,
        response_auth_required_request_ids,
        response_messages,
    ));
    set_pending_input_batches(session, batches)
}

/// Captures the selected model call without borrowing a shadowed dynamic descriptor.
pub(crate) fn append_pending_input_batch_for_tools(
    session: &HarnessSession,
    event: Option<PendingInputBatchEvent>,
    activity_root_turn_id: Option<String>,
    requests: Vec<InputRequest>,
    response_auth_required_request_ids: Option<Vec<String>>,
    response_messages: Vec<ModelMessage>,
    authored_tools: &crate::types::HarnessToolMap,
) -> HarnessSession {
    let mut batch = new_pending_input_batch(
        event,
        activity_root_turn_id,
        requests,
        response_auth_required_request_ids,
        response_messages,
    );
    batch
        .turn_tools
        .retain(|_, metadata| !authored_tools.contains_key(&metadata.base.name));
    let mut batches = get_pending_input_batches(session.state.as_ref());
    batches.push(batch);
    set_pending_input_batches(session, batches)
}

/// Attaches native workflow provenance only to the batch the current model call just parked.
pub(crate) fn retain_last_workflow_calls(
    session: &HarnessSession,
    calls: &std::collections::BTreeMap<String, crate::workflow_admission::WorkflowCallDraft>,
) -> HarnessSession {
    let mut batches = get_pending_input_batches(session.state.as_ref());
    if let Some(batch) = batches.last_mut() {
        batch.workflow_calls = calls
            .iter()
            .filter(|(id, _)| {
                batch
                    .requests
                    .iter()
                    .any(|request| request.action.call_id.as_str() == id.as_str())
            })
            .map(|(id, draft)| (id.clone(), draft.clone()))
            .collect();
    }
    set_pending_input_batches(session, batches)
}

/// Appends one pending HITL batch, refusing to persist a duplicate request id.
///
/// eve's `appendPendingInputBatch` throws on the duplicate-id invariant; this is that call.
pub fn try_append_pending_input_batch(
    session: &HarnessSession,
    event: Option<PendingInputBatchEvent>,
    activity_root_turn_id: Option<String>,
    requests: Vec<InputRequest>,
    response_auth_required_request_ids: Option<Vec<String>>,
    response_messages: Vec<ModelMessage>,
) -> HarnessResult<HarnessSession> {
    let mut batches = try_get_pending_input_batches(session.state.as_ref())?;
    batches.push(new_pending_input_batch(
        event,
        activity_root_turn_id,
        requests,
        response_auth_required_request_ids,
        response_messages,
    ));
    assert_unique_request_ids(&batches)?;
    Ok(set_pending_input_batches(session, batches))
}

fn new_pending_input_batch(
    event: Option<PendingInputBatchEvent>,
    activity_root_turn_id: Option<String>,
    requests: Vec<InputRequest>,
    response_auth_required_request_ids: Option<Vec<String>>,
    response_messages: Vec<ModelMessage>,
) -> PendingInputBatch {
    PendingInputBatch {
        workflow_calls: Default::default(),
        turn_tools: crate::approval_tool_bindings::capture(&requests),
        approval_memory: crate::approval_memory::capture_requests(&requests),
        event,
        activity_root_turn_id: activity_root_turn_id.or_else(|| {
            current_context().and_then(|ctx| ctx.lock().get(&ACTIVITY_ROOT_TURN_ID_KEY).cloned())
        }),
        requests,
        requester: current_requester(),
        response_auth_required_request_ids,
        response_messages,
    }
}

/// Anonymous callers share one synthetic identity and cannot be attributed to a requester.
fn current_requester() -> Option<SessionAuthContext> {
    let context = current_context()?;
    let context = context.lock();
    context
        .get(&AUTH_KEY)
        .cloned()
        .unwrap_or_else(|| {
            context
                .get(&SESSION_KEY)
                .and_then(|session| session.auth.current.clone())
        })
        .filter(|auth| auth.principal_type != "anonymous")
}

/// Returns the original caller of the pending batch containing this request.
/// Old batches without a captured requester remain unattributed.
pub fn pending_input_requester(
    state: Option<&SessionStateMap>,
    request_id: &str,
) -> Option<SessionAuthContext> {
    get_pending_input_batches(state)
        .into_iter()
        .find(|batch| batch.request_ids().any(|id| id == request_id))
        .and_then(|batch| batch.requester)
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

/// Takes only a queued message for cancelled-turn history; unconsumed answers stay queued.
pub fn take_deferred_message(session: &HarnessSession) -> (HarnessSession, Option<StepInput>) {
    let Some(mut deferred) = get_deferred_step_input(session) else {
        return (session.clone(), None);
    };
    let Some(message) = deferred.message.take() else {
        return (session.clone(), None);
    };
    let message_selector = deferred
        .session_delivery_carriers
        .as_mut()
        .and_then(|carriers| carriers.message.take());
    let preserved = StepInput {
        session_delivery_carriers: message_selector.map(|selector| {
            Box::new(adam_protocol::SessionDeliveryCarriers {
                message: Some(selector),
                ..Default::default()
            })
        }),
        message: Some(message),
        history: deferred.history.take(),
        message_auth: deferred.message_auth.take(),
        input_text: deferred.input_text.take(),
        message_source_delivery_id: deferred.message_source_delivery_id.take(),
        framework_message_kind: deferred.framework_message_kind.take(),
        ..Default::default()
    };
    if deferred
        .session_delivery_carriers
        .as_ref()
        .is_some_and(|carriers| {
            carriers.plain_responses.is_empty()
                && carriers.attributed_responses.is_empty()
                && carriers.message.is_none()
        })
    {
        deferred.session_delivery_carriers = None;
    }
    let cleared = clear_deferred_step_input(session);
    let empty = StepInput {
        text_responses_disabled: deferred.text_responses_disabled,
        ..Default::default()
    };
    let next = if deferred == empty {
        cleared
    } else {
        queue_deferred_step_input(&cleared, &deferred)
    };
    (next, Some(preserved))
}

fn clear_deferred_step_input(session: &HarnessSession) -> HarnessSession {
    session.without_state_entry(DEFERRED_STEP_INPUT_KEY)
}

#[cfg(test)]
mod tests {
    //! Port of `harness/pending-input-batches.test.ts`.
    //!
    //! eve's `appendPendingInputBatch` / `getPendingInputBatches` throw on the duplicate-id
    //! invariant; adam's infallible accessors log instead, so the ported tests drive the
    //! fallible [`try_append_pending_input_batch`] / [`try_get_pending_input_batches`] pair.

    use super::*;
    use crate::input_requests::resolve_pending_input;
    use adam_context::container::{ContextContainer, share, with_context};
    use adam_protocol::{InputDisplay, InputRequestKind, InputResponse, ToolCallActionRequest};
    use serde_json::json;

    const DUPLICATE_ID_ERROR: &str = "Internal pending input invariant violated: requestId must be unique across all pending batches: \"duplicate\".";

    fn session(state: Option<SessionStateMap>) -> HarnessSession {
        HarnessSession {
            continuation_token: "test".into(),
            session_id: "session-1".into(),
            state,
            ..Default::default()
        }
    }

    fn approval(request_id: &str, call_id: &str) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: call_id.into(),
                input: Default::default(),
                kind: Default::default(),
                tool_name: "bash".into(),
            },
            allow_freeform: None,
            display: None,
            kind: InputRequestKind::ToolApproval,
            options: None,
            prompt: "Approve bash".into(),
            request_id: request_id.into(),
        }
    }

    fn question(request_id: &str, call_id: &str) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: call_id.into(),
                input: Default::default(),
                kind: Default::default(),
                tool_name: "ask_question".into(),
            },
            allow_freeform: None,
            display: Some(InputDisplay::Text),
            kind: InputRequestKind::Question,
            options: None,
            prompt: "Which option?".into(),
            request_id: request_id.into(),
        }
    }

    fn persisted_batch(requests: &[InputRequest]) -> JsonValue {
        json!({ "requests": requests, "responseMessages": [] })
    }

    #[test]
    fn captures_the_originating_turn_with_a_parked_request() {
        let mut container = ContextContainer::new();
        container.set(&ACTIVITY_ROOT_TURN_ID_KEY, "turn-origin".to_string());
        let ctx = share(container);
        let parked = with_context(&ctx, || {
            append_pending_input_batch(
                &session(None),
                None,
                None,
                vec![approval("approval-1", "call-1")],
                None,
                Vec::new(),
            )
        });

        assert_eq!(
            get_pending_input_batches(parked.state.as_ref())[0]
                .activity_root_turn_id
                .as_deref(),
            Some("turn-origin")
        );
        assert_eq!(
            activity_request_ids_for_root_turn(parked.state.as_ref(), "turn-origin"),
            vec!["approval-1".to_string()]
        );
    }

    #[test]
    fn rejects_duplicate_ids_within_a_newly_appended_batch() {
        let error = try_append_pending_input_batch(
            &session(None),
            None,
            None,
            vec![
                approval("duplicate", "call-1"),
                question("duplicate", "call-2"),
            ],
            None,
            Vec::new(),
        )
        .expect_err("duplicate ids are refused");

        assert_eq!(error.to_string(), DUPLICATE_ID_ERROR);
    }

    #[test]
    fn rejects_an_approval_question_id_collision_across_newly_appended_batches() {
        let first = try_append_pending_input_batch(
            &session(None),
            None,
            None,
            vec![approval("duplicate", "call-1")],
            None,
            Vec::new(),
        )
        .expect("first batch appends");

        let error = try_append_pending_input_batch(
            &first,
            None,
            None,
            vec![question("duplicate", "call-2")],
            None,
            Vec::new(),
        )
        .expect_err("duplicate ids are refused");

        assert_eq!(error.to_string(), DUPLICATE_ID_ERROR);
    }

    #[test]
    fn rejects_duplicate_ids_in_a_persisted_batch_collection() {
        let mut state = SessionStateMap::new();
        state.insert(
            PENDING_INPUT_BATCHES_KEY.into(),
            json!([
                persisted_batch(&[approval("duplicate", "call-1")]),
                persisted_batch(&[question("duplicate", "call-2")]),
            ]),
        );
        let persisted = session(Some(state));
        let step_input = StepInput {
            input_responses: Some(vec![InputResponse {
                option_id: Some("approve".into()),
                request_id: "duplicate".into(),
                text: None,
            }]),
            ..Default::default()
        };

        let error = resolve_pending_input(
            false,
            None,
            None,
            None,
            false,
            &persisted,
            Some(&step_input),
        )
        .expect_err("duplicate ids are refused");

        assert_eq!(error.to_string(), DUPLICATE_ID_ERROR);
    }

    #[test]
    fn rejects_duplicate_ids_in_a_persisted_legacy_singleton() {
        let mut state = SessionStateMap::new();
        state.insert(
            LEGACY_PENDING_INPUT_BATCH_KEY.into(),
            persisted_batch(&[
                question("duplicate", "call-1"),
                question("duplicate", "call-2"),
            ]),
        );
        let persisted = session(Some(state));

        let error = try_get_pending_input_batches(persisted.state.as_ref())
            .expect_err("duplicate ids are refused");

        assert_eq!(error.to_string(), DUPLICATE_ID_ERROR);
    }

    #[test]
    fn rejects_an_unknown_request_kind_instead_of_routing_it_as_a_question() {
        let mut request = serde_json::to_value(question("unknown-kind", "call-unknown")).unwrap();
        request["kind"] = json!("future-input-kind");
        let mut state = SessionStateMap::new();
        state.insert(
            PENDING_INPUT_BATCHES_KEY.into(),
            json!([{ "requests": [request], "responseMessages": [] }]),
        );
        let persisted = session(Some(state));

        let error = resolve_pending_input(false, None, None, None, false, &persisted, None)
            .expect_err("an unknown kind is refused");

        assert_eq!(
            error.to_string(),
            "Unhandled pending input request kind: future-input-kind"
        );
    }
}
