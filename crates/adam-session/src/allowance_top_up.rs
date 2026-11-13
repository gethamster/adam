//! A local child's one top-up from the owner that funded it. Product behavior: the session
//! limits section of `docs/agent-config.md`.
//!
//! An owner admits each workflow `agent()` call with a share of its unreserved token limits. A
//! child that reaches that ceiling sends exactly one `allowance-top-up-request` to its parent
//! session's inbox, and its turn waits for the answer. The parent answers every request in its
//! serialized step from the claimed handle for the call: the owner is the handle's, and only the
//! session the handle addresses is funded. The answer is a runtime action result on the child's
//! inbox. No channel or `/eve/v1` input produces that payload kind, so the answer needs no
//! provenance filter, and the request carries no amount, so nothing outside the owner can set a
//! grant.

use adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME;
use adam_harness::session_limit_enforcement::{
    ALLOWANCE_TOP_UP_STATE_KEY, AllowanceTopUp, AllowanceTopUpPhase,
};
use adam_harness::session_usage_limits::SessionRuntimeUsageLimits;
use adam_protocol::{
    AllowanceTopUpRequestHookPayload, JsonObject, JsonValue, RuntimeActionResult,
    RuntimeActionResultHookPayload, ToolResultActionResult,
};
use adam_workflow::Engine;

use crate::error::SessionResult;
use crate::tools::workflow::workflow::RESUME_OWNER_HOOK_STEP;

/// Subagent adapter-state flag: the owner reserved this child's limits.
pub const LOCAL_ALLOWANCE_ADAPTER_KEY: &str = "localAllowance";

/// Tool name of the owner's top-up answer on the child's inbox.
pub const ALLOWANCE_TOP_UP_TOOL_NAME: &str = "allowance-top-up";

/// The owner-funded local child's channel state: `(parentSessionId, callId)`.
fn local_allowance_channel(serialized_context: &JsonObject) -> Option<(&str, &str)> {
    let channel = serialized_context
        .get(CHANNEL_CONTEXT_KEY_NAME)?
        .as_object()?;
    if channel.get("kind").and_then(JsonValue::as_str) != Some("subagent") {
        return None;
    }
    let state = channel.get("state")?.as_object()?;
    if state.get(LOCAL_ALLOWANCE_ADAPTER_KEY) != Some(&JsonValue::Bool(true)) {
        return None;
    }
    Some((
        state.get("parentSessionId")?.as_str()?,
        state.get("callId")?.as_str()?,
    ))
}

/// The marker a new owner-funded invocation starts with. The first invocation keeps its started
/// ceiling with one top-up available; a later invocation (a resumed child) asks its owner for
/// the share reserved at its resume before any model call. A turn that continues the current
/// invocation (no caller, or the same one) keeps its marker.
pub fn begin_invocation(
    serialized_context: &JsonObject,
    state: Option<&adam_harness::types::SessionStateMap>,
    caller_call_id: Option<&str>,
) -> Option<AllowanceTopUp> {
    let (_, first_call_id) = local_allowance_channel(serialized_context)?;
    let current: Option<AllowanceTopUp> = state
        .and_then(|state| state.get(ALLOWANCE_TOP_UP_STATE_KEY))
        .and_then(|value| serde_json::from_value(value.clone()).ok());
    let (call_id, phase) = match (&current, caller_call_id) {
        (None, caller) => (
            caller.unwrap_or(first_call_id),
            AllowanceTopUpPhase::Available,
        ),
        (Some(current), Some(caller)) if current.call_id != caller => {
            (caller, AllowanceTopUpPhase::Resuming)
        }
        _ => return None,
    };
    Some(AllowanceTopUp {
        call_id: call_id.to_string(),
        phase,
    })
}

/// The parent a requested top-up goes to, when this child is owner-funded.
pub fn top_up_parent(serialized_context: &JsonObject) -> Option<&str> {
    local_allowance_channel(serialized_context).map(|(parent, _)| parent)
}

/// How many `agent()` calls `run_id` already sent to its owner, other than `invocation_id`, that
/// the owner has not admitted yet. The run's journaled owner messages are matched against the
/// owner's own state: `admitted` (the calls holding a live handle) and the calls the run already
/// reported settled. A call the run has not journaled yet is not counted; a refused call stays
/// counted, which only makes later shares of that run smaller.
pub async fn unadmitted_run_invocations(
    engine: &Engine,
    run_id: &str,
    invocation_id: &str,
    admitted: &[String],
) -> SessionResult<usize> {
    let steps = engine.store().list_steps(run_id).await?;
    let requests = steps
        .iter()
        .filter(|step| step.step_name == RESUME_OWNER_HOOK_STEP)
        .filter_map(|step| step.input.get("message")?.get("request"));
    let mut sent = Vec::new();
    let mut settled = Vec::new();
    for request in requests {
        match request.get("kind").and_then(JsonValue::as_str) {
            Some("agent-invoke") => {
                sent.extend(request.get("invocationId").and_then(JsonValue::as_str))
            }
            Some("agent-settled") => settled.extend(
                request
                    .get("result")
                    .and_then(|result| result.get("callId"))
                    .and_then(JsonValue::as_str),
            ),
            _ => {}
        }
    }
    Ok(sent
        .into_iter()
        .filter(|call| {
            *call != invocation_id
                && !settled.contains(call)
                && !admitted.iter().any(|admitted| admitted == call)
        })
        .count())
}

/// The child's top-up request for `call_id`, sent to its parent session's inbox.
pub fn top_up_request(call_id: &str, child_session_id: &str) -> JsonValue {
    serde_json::to_value(AllowanceTopUpRequestHookPayload {
        call_id: call_id.to_string(),
        child_session_id: child_session_id.to_string(),
        kind: Default::default(),
    })
    .expect("serializes")
}

/// The owner's answer to one top-up request.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TopUpAnswer {
    /// The owner reserved this much more for the child.
    Granted(SessionRuntimeUsageLimits),
    /// The owner funded this invocation but has nothing more for it, including after its run
    /// ended and released the handle.
    Zero,
    /// The owner never funded this call at the requesting session, so nothing funds the
    /// invocation: the child keeps the ordinary session-limit behavior.
    Unfunded,
}

/// The owner's answer to `call_id`, as a runtime action result on the child's inbox.
pub fn top_up_answer(call_id: &str, answer: &TopUpAnswer) -> JsonValue {
    serde_json::to_value(RuntimeActionResultHookPayload {
        kind: Default::default(),
        results: vec![RuntimeActionResult::ToolResult(ToolResultActionResult {
            call_id: call_id.to_string(),
            parent_call_id: None,
            is_error: None,
            kind: Default::default(),
            output: serde_json::to_value(answer).expect("serializes"),
            tool_name: ALLOWANCE_TOP_UP_TOOL_NAME.into(),
        })],
    })
    .expect("serializes")
}

/// The owner's answer to `call_id` among `results`. An answer that does not decode is zero.
pub fn read_top_up_answer(results: &[RuntimeActionResult], call_id: &str) -> Option<TopUpAnswer> {
    results.iter().find_map(|result| match result {
        RuntimeActionResult::ToolResult(result)
            if result.tool_name == ALLOWANCE_TOP_UP_TOOL_NAME && result.call_id == call_id =>
        {
            Some(serde_json::from_value(result.output.clone()).unwrap_or(TopUpAnswer::Zero))
        }
        _ => None,
    })
}
