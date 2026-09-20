//! Continuation delivery for task-owned agent sessions (`subagents/handle-dispatch.ts`).

use std::sync::Arc;

use adam_channel::runtime::Runtime;
use adam_harness::handles::store::{AgentAddress, AgentHandle, AgentIdentity};
use adam_harness::types::HarnessSession;
use adam_protocol::routes::create_eve_callback_route_path;
use adam_protocol::{
    ActivityObserverConfig, JsonValue, RuntimeAgentDispatchRequest, SendCommand,
    SessionAuthContext, SessionCommand, SessionCommandResult, SessionSendCommandResult,
    SubagentDispatchFailure, TurnCaller, TurnReplyTo,
};
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;
use adam_session::workflow_callback_url::create_workflow_callback_url;

use crate::agent_handle_errors::AGENT_UNREACHABLE;
use crate::http::RemoteHttp;
use crate::invocation::normalize_requested_output_schema;
use crate::remote_dispatch::{
    ContinueRemoteAgentSession, DynamicRemoteAgentCredentials, RemoteAgentCallback,
    continue_remote_agent_session, is_ambiguous_remote_agent_continue_error,
    is_retryable_remote_agent_continue_error, resolve_remote_agent_for_action,
};
use crate::tool::{dispatch_action_name, read_dispatch_action, read_subagent_message};

/// Narrows an action to the kinds that may carry an `agentId` continuation.
///
/// In adam the agent-handle action type *is* [`RuntimeAgentDispatchRequest`]: the protocol crate
/// already models only `subagent-call` and `remote-agent-call` in that enum, so the eve-side
/// narrowing is total.
pub fn is_agent_handle_action(_action: &RuntimeAgentDispatchRequest) -> bool {
    true
}

/// Outcome of dispatching one planned agent task: an adopted child ready for the
/// `subagent.called` emission tail, or a per-task error result. Either way the (possibly updated)
/// session snapshot rides along.
///
/// `address` is the same confirmed [`AgentAddress`] recorded on the child's running handle;
/// consumers project it into wire shapes (e.g. the flat `childSessionId` / `remote` fields of
/// `subagent.called`) at the emission site instead of this type re-encoding them.
#[derive(Clone, Debug, PartialEq)]
pub enum DispatchOutcome {
    Called {
        address: AgentAddress,
        call_id: String,
        name: String,
        session: HarnessSession,
        tool_name: String,
    },
    Error {
        delivery_ambiguous: Option<bool>,
        delivery_permanent: Option<bool>,
        result: SubagentDispatchFailure,
        session: HarnessSession,
    },
}

impl DispatchOutcome {
    pub fn session(&self) -> &HarnessSession {
        match self {
            DispatchOutcome::Called { session, .. } | DispatchOutcome::Error { session, .. } => {
                session
            }
        }
    }
    pub fn is_error(&self) -> bool {
        matches!(self, DispatchOutcome::Error { .. })
    }
}

/// Where the callee reports its result. A new turn replies to the caller's hook; steering an
/// active turn keeps that turn's original reply target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentReplyTarget {
    Reply {
        parent_token: String,
        task_id: Option<String>,
    },
    Steer,
}

/// Everything one claimed-address delivery needs from its caller.
pub struct DispatchToClaimedAgentAddress<'a> {
    pub activity_observer: Option<ActivityObserverConfig>,
    pub action: &'a RuntimeAgentDispatchRequest,
    pub auth: Option<SessionAuthContext>,
    /// Registry of the bundle the continuation resolves delivery configuration against.
    pub registry: &'a RuntimeSubagentRegistry,
    /// Overlay of live dynamic credentials for a dynamic remote node.
    pub dynamic_remote_agent: Option<&'a adam_context::keys::DynamicRemoteAgentConfig>,
    pub dynamic_credentials: Option<&'a DynamicRemoteAgentCredentials>,
    pub current_session: HarnessSession,
    /// The claimed handle (`phase: "claimed"`).
    pub handle: &'a AgentHandle,
    pub reply: AgentReplyTarget,
    /// Runtime that owns local child sessions of this node.
    pub local_runtime: Arc<dyn Runtime>,
    pub http: &'a dyn RemoteHttp,
}

/// Delivers a continuation after the session handle store atomically claimed it for one owner.
pub async fn dispatch_to_claimed_agent_address(
    input: DispatchToClaimedAgentAddress<'_>,
) -> DispatchOutcome {
    let (identity, address) = match input.handle {
        AgentHandle::Claimed {
            identity, address, ..
        } => (identity.clone(), address.clone()),
        other => {
            return DispatchOutcome::Error {
                delivery_ambiguous: None,
                delivery_permanent: Some(true),
                result: create_agent_error_result(
                    input.action,
                    AGENT_UNREACHABLE,
                    &format!(
                        "Agent \"{}\" with id \"{}\" is not claimed (phase \"{}\").",
                        other.identity().name,
                        other.identity().id,
                        other.phase()
                    ),
                ),
                session: input.current_session,
            };
        }
    };
    let agent_id = identity.id.clone();
    let name = dispatch_action_name(input.action).to_string();

    match deliver_to_agent_address(&input, &identity, &address).await {
        Ok(()) => DispatchOutcome::Called {
            address,
            call_id: read_dispatch_action(input.action).0.to_string(),
            name,
            session: input.current_session,
            tool_name: identity.name,
        },
        Err(failure) => {
            tracing::warn!(
                agent_id = %agent_id,
                call_id = %read_dispatch_action(input.action).0,
                node_id = %identity.node_id,
                permanent = failure.permanent,
                subagent_name = %identity.name,
                error = %failure.cause,
                "task agent delivery failed"
            );
            DispatchOutcome::Error {
                delivery_ambiguous: Some(failure.delivery_ambiguous),
                delivery_permanent: Some(failure.permanent),
                result: create_agent_error_result(
                    input.action,
                    AGENT_UNREACHABLE,
                    &if failure.permanent {
                        format!(
                            "Agent \"{}\" with id \"{agent_id}\" is no longer reachable.",
                            identity.name
                        )
                    } else {
                        format!(
                            "Agent \"{}\" with id \"{agent_id}\" is temporarily unreachable. Try again.",
                            identity.name
                        )
                    },
                ),
                session: input.current_session,
            }
        }
    }
}

struct DeliveryFailure {
    cause: String,
    delivery_ambiguous: bool,
    permanent: bool,
}

/// Attempts the continuation delivery once and classifies the failure.
///
/// Transient failures are never retried automatically: the callee may have accepted the message
/// even though the response was lost, so a re-send could deliver the same turn twice. The caller
/// surfaces a retryable `AGENT_UNREACHABLE` instead and the model decides whether to try again.
/// Failing the step is equally unsafe — a durable-step retry would re-dispatch already-started
/// siblings.
async fn deliver_to_agent_address(
    input: &DispatchToClaimedAgentAddress<'_>,
    identity: &AgentIdentity,
    address: &AgentAddress,
) -> Result<(), DeliveryFailure> {
    let (call_id, _, _, action_input) = read_dispatch_action(input.action);
    let task_id = match &input.reply {
        AgentReplyTarget::Reply {
            parent_token,
            task_id,
        } => task_id.clone().or_else(|| {
            adam_tasks::inbox_token::read_task_id_from_inbox_token(parent_token).map(str::to_string)
        }),
        AgentReplyTarget::Steer => None,
    };

    if let AgentAddress::Remote {
        session_id,
        url,
        callback_base_url,
        ..
    } = address
    {
        let resolved_remote = match resolve_remote_agent_for_action(
            input.registry,
            &identity.node_id,
            &identity.name,
            input.dynamic_remote_agent,
            input.dynamic_credentials,
        ) {
            Ok(remote) => remote,
            // The agent's node is gone from the compiled bundle; no retry can reach this handle
            // again.
            Err(error) => {
                return Err(DeliveryFailure {
                    cause: error.to_string(),
                    delivery_ambiguous: false,
                    permanent: true,
                });
            }
        };
        let callback = match &input.reply {
            AgentReplyTarget::Steer => None,
            AgentReplyTarget::Reply { parent_token, .. } => Some(RemoteAgentCallback {
                call_id: call_id.to_string(),
                subagent_name: identity.name.clone(),
                task_id: task_id.clone(),
                token: parent_token.clone(),
                url: create_workflow_callback_url(
                    callback_base_url,
                    &create_eve_callback_route_path(parent_token),
                ),
            }),
        };
        let remote = adam_runtime::types::ResolvedRuntimeRemoteAgentNode {
            url: url.clone(),
            ..resolved_remote
        };
        return continue_remote_agent_session(
            input.http,
            ContinueRemoteAgentSession {
                activity_observer: input.activity_observer.as_ref(),
                auth: input.auth.as_ref(),
                callback: callback.as_ref(),
                message: read_subagent_message(action_input).to_string(),
                output_schema: normalize_requested_output_schema(action_input.get("outputSchema")),
                remote: &remote,
                session_id,
            },
        )
        .await
        .map_err(|error| DeliveryFailure {
            delivery_ambiguous: is_ambiguous_remote_agent_continue_error(&error),
            permanent: !is_retryable_remote_agent_continue_error(&error),
            cause: error.to_string(),
        });
    }

    let caller = match &input.reply {
        AgentReplyTarget::Steer => None,
        AgentReplyTarget::Reply { parent_token, .. } => Some(TurnCaller {
            activity_observer: input.activity_observer.clone(),
            call_id: call_id.to_string(),
            subagent_name: identity.name.clone(),
            task_id: task_id.clone(),
            reply_to: TurnReplyTo::Hook {
                token: parent_token.clone(),
            },
        }),
    };
    let command = SessionCommand::Send(SendCommand {
        auth: Some(input.auth.clone()),
        caller,
        payload: adam_protocol::DeliverPayload {
            message: Some(adam_protocol::UserContent::Text(
                read_subagent_message(action_input).to_string(),
            )),
            output_schema: normalize_requested_output_schema(action_input.get("outputSchema")),
            ..Default::default()
        },
        ..Default::default()
    });
    match input
        .local_runtime
        .dispatch_session(address.session_id(), command)
        .await
    {
        Ok(SessionCommandResult::Send(SessionSendCommandResult::Accepted { .. })) => Ok(()),
        Ok(SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive {
            retryable,
        })) => Err(DeliveryFailure {
            cause: format!(
                "Agent session \"{}\" is not available.",
                address.session_id()
            ),
            delivery_ambiguous: false,
            permanent: retryable != Some(true),
        }),
        Ok(_) => Err(DeliveryFailure {
            cause: format!(
                "Agent session \"{}\" is not available.",
                address.session_id()
            ),
            delivery_ambiguous: false,
            permanent: true,
        }),
        Err(error) => Err(DeliveryFailure {
            cause: error.to_string(),
            delivery_ambiguous: true,
            permanent: false,
        }),
    }
}

/// Builds the dispatch-origin failure result for one agent action.
pub fn create_agent_error_result(
    action: &RuntimeAgentDispatchRequest,
    code: &str,
    message: &str,
) -> SubagentDispatchFailure {
    let (call_id, _, subagent_name, _) = read_dispatch_action(action);
    SubagentDispatchFailure {
        call_id: call_id.to_string(),
        is_error: adam_protocol::True,
        kind: Default::default(),
        origin: Default::default(),
        output: JsonValue::Object(
            [
                ("code".to_string(), JsonValue::String(code.to_string())),
                (
                    "message".to_string(),
                    JsonValue::String(message.to_string()),
                ),
            ]
            .into_iter()
            .collect(),
        ),
        subagent_name: subagent_name.to_string(),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/handle-dispatch.test.ts`.

    use super::*;
    use serde_json::json;

    fn action() -> RuntimeAgentDispatchRequest {
        RuntimeAgentDispatchRequest::SubagentCall {
            call_id: "call-1".into(),
            description: "writes".into(),
            input: json!({"message": "go"})
                .as_object()
                .cloned()
                .expect("object"),
            name: "writer".into(),
            node_id: "node-1".into(),
            subagent_name: "writer".into(),
        }
    }

    #[test]
    fn builds_a_dispatch_origin_error_result() {
        let result = create_agent_error_result(&action(), AGENT_UNREACHABLE, "gone");
        assert_eq!(result.call_id, "call-1");
        assert_eq!(result.subagent_name, "writer");
        assert_eq!(
            result.output,
            json!({"code": AGENT_UNREACHABLE, "message": "gone"})
        );
        assert_eq!(
            serde_json::to_value(&result).unwrap(),
            json!({
                "callId": "call-1",
                "isError": true,
                "kind": "subagent-result",
                "origin": "dispatch",
                "output": {"code": AGENT_UNREACHABLE, "message": "gone"},
                "subagentName": "writer",
            })
        );
    }

    #[test]
    fn names_a_remote_agent_by_its_remote_name() {
        let remote = RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id: "call-2".into(),
            description: "remote".into(),
            input: json!({}).as_object().cloned().expect("object"),
            name: "tool".into(),
            node_id: "node-2".into(),
            remote_agent_name: "researcher".into(),
        };
        assert_eq!(
            create_agent_error_result(&remote, AGENT_UNREACHABLE, "gone").subagent_name,
            "researcher"
        );
        assert!(is_agent_handle_action(&remote));
    }
}
