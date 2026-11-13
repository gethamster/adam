//! A local child's one top-up from the owner that funded it.
//!
//! An owner admits each workflow `agent()` call with a share of its unreserved token limits. A
//! child that reaches that ceiling sends exactly one `allowance-top-up` request along the route
//! its invocation was admitted on, and its turn waits for the owner's answer. The owner answers
//! every request in its serialized step, with a reserved grant or with zero, as a runtime action
//! result on the child's inbox. No channel or `/eve/v1` input produces that payload kind, and the
//! request carries no amount, so nothing outside the owner can set a grant.

use adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME;
use adam_harness::session_limit_enforcement::{
    ALLOWANCE_TOP_UP_STATE_KEY, AllowanceTopUp, AllowanceTopUpPhase,
};
use adam_harness::session_usage_limits::SessionRuntimeUsageLimits;
use adam_protocol::{
    DeliverPayload, DeliverTaskEnvelope, JsonObject, JsonValue, RuntimeActionResult,
    RuntimeActionResultHookPayload, SendCommand, TaskAgentRequestDelivery, ToolResultActionResult,
    WorkflowToolAgentRequest, WorkflowToolRequest, WorkflowToolRunRequestMessage,
};
use adam_workflow::{Engine, EventData};

use crate::error::{SessionError, SessionResult};
use crate::session_inbox::resume::{SessionAddress, resume_session_inbox};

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

/// The marker a new owner-funded invocation starts with: its one top-up is available. A turn
/// that continues the current invocation (no caller, or the same one) keeps its marker.
pub fn begin_invocation(
    serialized_context: &JsonObject,
    state: Option<&adam_harness::types::SessionStateMap>,
    caller_call_id: Option<&str>,
) -> Option<AllowanceTopUp> {
    let (_, first_call_id) = local_allowance_channel(serialized_context)?;
    let current: Option<AllowanceTopUp> = state
        .and_then(|state| state.get(ALLOWANCE_TOP_UP_STATE_KEY))
        .and_then(|value| serde_json::from_value(value.clone()).ok());
    let call_id = match (&current, caller_call_id) {
        (None, caller) => caller.unwrap_or(first_call_id),
        (Some(current), Some(caller)) if current.call_id != caller => caller,
        _ => return None,
    };
    Some(AllowanceTopUp {
        call_id: call_id.to_string(),
        phase: AllowanceTopUpPhase::Available,
    })
}

/// The parent a requested top-up goes to, when this child is owner-funded.
pub fn top_up_parent(serialized_context: &JsonObject) -> Option<&str> {
    local_allowance_channel(serialized_context).map(|(parent, _)| parent)
}

fn is_invocation(request: &WorkflowToolAgentRequest, invocation_id: &str) -> bool {
    matches!(
        request,
        WorkflowToolAgentRequest::AgentInvoke { invocation_id: admitted, .. }
            if admitted == invocation_id
    )
}

/// Sends the child's top-up request on the route its invocation was admitted on: the owner inbox
/// that received the admitted `agent-invoke` request, or the parent session's task envelope for
/// a task-delivered invocation. Fails when that route no longer exists.
pub async fn send_allowance_top_up(
    engine: &Engine,
    parent_session_id: &str,
    invocation_id: &str,
    child_session_id: &str,
) -> SessionResult<()> {
    let request = WorkflowToolAgentRequest::AllowanceTopUp {
        invocation_id: invocation_id.to_string(),
        child_session_id: child_session_id.to_string(),
    };
    let steps = engine.store().list_steps(parent_session_id).await?;
    for step in steps
        .iter()
        .rev()
        .filter(|step| step.step_name == "dispatchTaskAgentInvocation")
    {
        if step.input.get("admitted") == Some(&JsonValue::Bool(true))
            && let Some(message) = step.input.get("message")
        {
            let mut message: WorkflowToolRunRequestMessage =
                serde_json::from_value(message.clone())?;
            let WorkflowToolRequest::Agent(admitted) = &message.request else {
                continue;
            };
            if !is_invocation(admitted, invocation_id) {
                continue;
            }
            let inbox = admitted_owner_inbox(engine, parent_session_id, &message).await?;
            message.request = WorkflowToolRequest::Agent(request);
            let mut payload = serde_json::to_value(message)?;
            payload
                .as_object_mut()
                .expect("request messages serialize as objects")
                .insert("kind".into(), JsonValue::String("request".into()));
            engine.resume_hook(&inbox, payload).await?;
            return Ok(());
        }
        if let Some(delivery) = step.input.get("delivery") {
            let mut delivery: TaskAgentRequestDelivery = serde_json::from_value(delivery.clone())?;
            if !is_invocation(&delivery.request, invocation_id) {
                continue;
            }
            let task_delivery_id = format!("{}:agent:{invocation_id}:top-up", delivery.task_id);
            delivery.request = request;
            let command = SendCommand {
                payload: DeliverPayload {
                    task: Some(DeliverTaskEnvelope {
                        agent_requests: Some(vec![delivery]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                task_delivery_id: Some(task_delivery_id),
                ..Default::default()
            };
            resume_session_inbox(
                engine,
                &SessionAddress::session(parent_session_id),
                serde_json::to_value(command)?,
            )
            .await?;
            return Ok(());
        }
    }
    Err(SessionError::message(
        "The local invocation has no admitted owner request.",
    ))
}

/// The owner inbox that durably received the admitted request, while its owner still holds it.
async fn admitted_owner_inbox(
    engine: &Engine,
    parent_session_id: &str,
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<String> {
    let mut after = 0;
    loop {
        let page = engine
            .store()
            .list_events(parent_session_id, after, 500)
            .await?;
        let Some(last) = page.last() else {
            return Err(SessionError::message(
                "The admitted owner request has no durable inbox receipt.",
            ));
        };
        after = last.slot;
        let inbox = page.into_iter().find_map(|event| {
            let EventData::HookReceived {
                token: Some(token),
                payload,
            } = event.data
            else {
                return None;
            };
            if payload.get("kind").and_then(JsonValue::as_str) != Some("request") {
                return None;
            }
            let received: WorkflowToolRunRequestMessage = serde_json::from_value(payload).ok()?;
            (received.from == message.from
                && received.reply_to == message.reply_to
                && received.request == message.request)
                .then_some(token)
        });
        if let Some(inbox) = inbox {
            if engine.get_hook_by_token(&inbox).await?.run_id != parent_session_id {
                return Err(SessionError::message(
                    "The admitted owner inbox is no longer held by its owner.",
                ));
            }
            return Ok(inbox);
        }
    }
}

/// The owner's answer: the reserved grant, or `null` for zero.
pub fn top_up_answer(invocation_id: &str, grant: Option<SessionRuntimeUsageLimits>) -> JsonValue {
    serde_json::to_value(RuntimeActionResultHookPayload {
        kind: Default::default(),
        results: vec![RuntimeActionResult::ToolResult(ToolResultActionResult {
            call_id: invocation_id.to_string(),
            parent_call_id: None,
            is_error: None,
            kind: Default::default(),
            output: serde_json::to_value(grant).expect("serializes"),
            tool_name: ALLOWANCE_TOP_UP_TOOL_NAME.into(),
        })],
    })
    .expect("serializes")
}

/// The owner's answer to `invocation_id` among `results`: `Some(None)` is a zero answer.
pub fn read_top_up_answer(
    results: &[RuntimeActionResult],
    invocation_id: &str,
) -> Option<Option<SessionRuntimeUsageLimits>> {
    results.iter().find_map(|result| match result {
        RuntimeActionResult::ToolResult(result)
            if result.tool_name == ALLOWANCE_TOP_UP_TOOL_NAME
                && result.call_id == invocation_id =>
        {
            Some(serde_json::from_value(result.output.clone()).unwrap_or(None))
        }
        _ => None,
    })
}
