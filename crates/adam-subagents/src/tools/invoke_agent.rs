//! Invoking an agent from a workflow tool (`execution/tools/subagent/invoke-agent.ts`).
//!
//! Spawning needs owner-held material (auth, capabilities, the agent handle store) that a workflow
//! tool body never has, so the body asks its owning session to do it and waits on its own reply
//! hook for the answer. Child HITL and authorization events arrive on that same hook and are
//! forwarded straight back to the owner, so a parked child never blocks the run's own protocol.

use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{
    HookPayload, InternalAgentInput, JsonObject, JsonValue, RuntimeActionResult,
    RuntimeActionResultHookPayload, SubagentResult, WorkflowToolAgentRequest, WorkflowToolRequest,
    WorkflowToolRunRef,
};
use adam_session::tools::workflow::agent_delegate::WorkflowDelegateCall;
use adam_session::tools::workflow::workflow::send_owner_message;
use adam_workflow::{HookOptions, HookPurpose, WorkflowCtx};

/// One reply delivered to the invoking run's hook.
#[derive(Clone, Debug, PartialEq)]
pub enum AgentInvocationReply {
    /// The owner applied the settlement this run reported.
    AgentSettled { call_id: String },
    /// Results the owner routed to this run (the child's terminal answer among them).
    RuntimeActionResult(RuntimeActionResultHookPayload),
    /// A child event to re-proxy: HITL batches and authorization events.
    Event(HookPayload),
}

/// Why an `agent()` invocation did not produce the child's output.
#[derive(Clone, Debug, PartialEq)]
pub enum InvokeAgentError {
    /// The invocation itself failed (invalid input, a closed hook, an unsendable request).
    Message(String),
    /// The child settled with an error: its output value, thrown as-is (`throw result.output`).
    Thrown(JsonValue),
}

impl From<String> for InvokeAgentError {
    fn from(message: String) -> Self {
        InvokeAgentError::Message(message)
    }
}

/// Parses one raw hook payload into an [`AgentInvocationReply`].
pub fn parse_agent_invocation_reply(value: &JsonValue) -> Option<AgentInvocationReply> {
    match value.get("kind").and_then(JsonValue::as_str)? {
        "agent-settled" => Some(AgentInvocationReply::AgentSettled {
            call_id: value
                .get("callId")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
        }),
        "runtime-action-result" => serde_json::from_value(value.clone())
            .ok()
            .map(AgentInvocationReply::RuntimeActionResult),
        "subagent-input-request" | "subagent-authorization-event" | "subagent-interaction" => {
            serde_json::from_value(value.clone())
                .ok()
                .map(AgentInvocationReply::Event)
        }
        _ => None,
    }
}

/// Validates the model-facing / authored `agent()` input.
pub fn validate_agent_input(input: &InternalAgentInput) -> Result<(), String> {
    if input.target.trim().is_empty() {
        return Err("agent() requires a non-empty agent name as its first argument.".into());
    }
    let message = match &input.message {
        adam_protocol::UserContent::Text(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    };
    if message.trim().is_empty() {
        return Err("agent() requires a non-empty `message`.".into());
    }
    crate::session_model_override::validate_model_override_input(input)?;
    Ok(())
}

/// Invokes an agent with a framework-selected replay-stable invocation id.
///
/// Returns the child's terminal output, or [`InvokeAgentError::Thrown`] carrying the child's
/// error output.
pub async fn invoke_agent(
    call: WorkflowDelegateCall<'_>,
    input: InternalAgentInput,
    invocation_id: Option<String>,
) -> Result<JsonValue, InvokeAgentError> {
    validate_agent_input(&input)?;
    let ctx: &WorkflowCtx = call.ctx;
    let replies = ctx.create_hook(HookOptions {
        purpose: Some(HookPurpose::RemoteReply),
        ..Default::default()
    });
    let invocation_id =
        invocation_id.unwrap_or_else(|| format!("{}:{}", call.from.call_id, replies.token()));

    let result = run_invocation(&call, ctx, &replies, &input, &invocation_id).await;
    replies.dispose();
    result
}

async fn run_invocation(
    call: &WorkflowDelegateCall<'_>,
    ctx: &WorkflowCtx,
    replies: &adam_workflow::HookHandle,
    input: &InternalAgentInput,
    invocation_id: &str,
) -> Result<JsonValue, InvokeAgentError> {
    send_request(
        ctx,
        call.owner_inbox,
        call.from,
        replies.token(),
        WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentInvoke {
            input: input.clone(),
            invocation_id: invocation_id.to_string(),
        }),
        None,
        None,
        None,
    )
    .await?;

    loop {
        let raw = next_agent_reply(replies, call.abort).await?;
        let Some(reply) = parse_agent_invocation_reply(&raw) else {
            continue;
        };
        match reply {
            AgentInvocationReply::AgentSettled { .. } => continue,
            AgentInvocationReply::RuntimeActionResult(payload) => {
                let Some(result) = payload
                    .results
                    .iter()
                    .find_map(|candidate| match candidate {
                        RuntimeActionResult::SubagentResult(result)
                            if result.call_id() == invocation_id =>
                        {
                            Some(result.clone())
                        }
                        _ => None,
                    })
                else {
                    continue;
                };
                if let SubagentResult::Child(child) = &result {
                    // The enclosing workflow cannot finish before its owner applies settlement.
                    send_request(
                        ctx,
                        call.owner_inbox,
                        call.from,
                        replies.token(),
                        WorkflowToolRequest::Agent(WorkflowToolAgentRequest::AgentSettled {
                            result: child.clone(),
                        }),
                        None,
                        None,
                        None,
                    )
                    .await?;
                    loop {
                        let raw = next_agent_reply(replies, call.abort).await?;
                        match parse_agent_invocation_reply(&raw) {
                            Some(AgentInvocationReply::AgentSettled { call_id })
                                if call_id == invocation_id =>
                            {
                                break;
                            }
                            _ => continue,
                        }
                    }
                }
                if result.is_error() {
                    // `throw result.output`: the child's error value itself, not an `Error`.
                    return Err(InvokeAgentError::Thrown(result.output().clone()));
                }
                return Ok(result.output().clone());
            }
            AgentInvocationReply::Event(HookPayload::SubagentInputRequest(payload))
                if payload.call_id == invocation_id && payload.subagent_name == input.target =>
            {
                // Current session inboxes use their physical token. A remote child's create-once
                // operation hook is already a narrowed reply capability.
                // The logical session-command token: `route_deliver_payload` stores this
                // verbatim as the proxy route's `childContinuationToken`, which later reaches a
                // bare child (no `childSessionInbox` on that route) through
                // `resumeSessionInbox`'s own single `session_inbox_hook_token` wrap. Wrapping it
                // here too double-wraps the token, so the eventual answer addresses a hook that
                // was never registered and the child never resumes.
                let reply_to = match &payload.child_session_inbox {
                    Some(inbox) if inbox.session_id == payload.child_session_id => {
                        session_command_hook_token(&inbox.session_id)
                    }
                    _ => payload.child_continuation_token.clone(),
                };
                send_request(
                    ctx,
                    call.owner_inbox,
                    call.from,
                    &reply_to,
                    WorkflowToolRequest::InputBatch {
                        requests: payload.event.requests.clone(),
                    },
                    Some(adam_protocol::RequestCoordinates {
                        sequence: payload.event.sequence,
                        step_index: payload.event.step_index,
                        turn_id: payload.event.turn_id.clone(),
                    }),
                    Some(adam_protocol::SubagentInputRequestOwner {
                        call_id: payload.call_id.clone(),
                        child_session_id: payload.child_session_id.clone(),
                        turn_id: payload.event.turn_id.clone(),
                    }),
                    payload.input_source.clone(),
                )
                .await?;
            }
            AgentInvocationReply::Event(HookPayload::SubagentInteraction(payload))
                if payload.call_id == invocation_id && payload.subagent_name == input.target =>
            {
                send_request(
                    ctx,
                    call.owner_inbox,
                    call.from,
                    replies.token(),
                    WorkflowToolRequest::Interaction { payload },
                    None,
                    None,
                    None,
                )
                .await?;
            }
            AgentInvocationReply::Event(HookPayload::SubagentAuthorizationEvent(event))
                if event.call_id == invocation_id && event.subagent_name == input.target =>
            {
                send_request(
                    ctx,
                    call.owner_inbox,
                    call.from,
                    replies.token(),
                    WorkflowToolRequest::Authorization { event },
                    None,
                    None,
                    None,
                )
                .await?;
            }
            AgentInvocationReply::Event(_) => continue,
        }
    }
}

/// `nextAgentReply`: the next reply, or the abort reason once the body is cancelled.
async fn next_agent_reply(
    replies: &adam_workflow::HookHandle,
    abort: &adam_definitions::context::CancelToken,
) -> Result<JsonValue, InvokeAgentError> {
    if abort.is_cancelled() {
        return Err(InvokeAgentError::Message(AGENT_INVOCATION_ABORTED.into()));
    }
    let next = replies.next();
    let cancelled = abort.cancelled();
    futures::pin_mut!(next, cancelled);
    match futures::future::select(next, cancelled).await {
        futures::future::Either::Left((reply, _)) => {
            reply.map_err(|error| InvokeAgentError::Message(error.to_string()))
        }
        futures::future::Either::Right(((), _)) => {
            Err(InvokeAgentError::Message(AGENT_INVOCATION_ABORTED.into()))
        }
    }
}

/// The error an aborted `agent()` wait rejects with (`signal.reason`).
const AGENT_INVOCATION_ABORTED: &str = "The workflow tool run was cancelled.";

#[expect(
    clippy::too_many_arguments,
    reason = "native forwarding retains the existing explicit invocation owner and source arguments"
)]
async fn send_request(
    ctx: &WorkflowCtx,
    owner_inbox: &str,
    from: &WorkflowToolRunRef,
    reply_to: &str,
    request: WorkflowToolRequest,
    coordinates: Option<adam_protocol::RequestCoordinates>,
    request_owner: Option<adam_protocol::SubagentInputRequestOwner>,
    input_source: Option<String>,
) -> Result<(), String> {
    let mut message = JsonObject::new();
    message.insert("kind".into(), JsonValue::String("request".into()));
    message.insert(
        "from".into(),
        serde_json::to_value(from).map_err(|error| error.to_string())?,
    );
    message.insert("replyTo".into(), JsonValue::String(reply_to.to_string()));
    message.insert(
        "request".into(),
        serde_json::to_value(&request).map_err(|error| error.to_string())?,
    );
    if let Some(coordinates) = coordinates {
        message.insert(
            "requestCoordinates".into(),
            serde_json::to_value(coordinates).map_err(|error| error.to_string())?,
        );
    }
    if let Some(request_owner) = request_owner {
        message.insert(
            "requestOwner".into(),
            serde_json::to_value(request_owner).map_err(|error| error.to_string())?,
        );
    }
    if let Some(source) = input_source {
        if source.is_empty() {
            return Err("The child input source is unavailable.".into());
        }
        message.insert("inputSource".into(), JsonValue::String(source));
    }
    send_owner_message(ctx, owner_inbox, JsonValue::Object(message))
        .await
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/invoke-agent.test.ts` (the pure half).

    use super::*;
    use adam_protocol::UserContent;
    use serde_json::json;

    fn input(target: &str, message: &str) -> InternalAgentInput {
        InternalAgentInput {
            model: None,
            agent_id: None,
            message: UserContent::Text(message.into()),
            output_schema: None,
            target: target.into(),
        }
    }

    // eve: "requires a non-empty positional agent name" (plus the empty-message half).
    #[test]
    fn requires_a_non_empty_positional_agent_name() {
        assert_eq!(
            validate_agent_input(&input("  ", "go")),
            Err("agent() requires a non-empty agent name as its first argument.".into())
        );
        assert_eq!(
            validate_agent_input(&input("writer", "   ")),
            Err("agent() requires a non-empty `message`.".into())
        );
        assert_eq!(validate_agent_input(&input("writer", "go")), Ok(()));
    }

    #[test]
    fn parses_every_reply_arm() {
        assert_eq!(
            parse_agent_invocation_reply(&json!({"kind": "agent-settled", "callId": "c1"})),
            Some(AgentInvocationReply::AgentSettled {
                call_id: "c1".into()
            })
        );
        let result = json!({
            "kind": "runtime-action-result",
            "results": [{
                "callId": "c1", "kind": "subagent-result", "origin": "child",
                "outcome": {"kind": "terminal", "result": {"kind": "succeeded", "output": "ok"},
                            "usageDelta": {"cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0}},
                "output": "ok", "subagentName": "writer",
            }],
        });
        assert!(matches!(
            parse_agent_invocation_reply(&result),
            Some(AgentInvocationReply::RuntimeActionResult(_))
        ));
        assert_eq!(parse_agent_invocation_reply(&json!({"kind": "nope"})), None);
    }
}
