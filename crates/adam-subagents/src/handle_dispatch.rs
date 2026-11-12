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
    pub local_allowance: Option<adam_protocol::LocalInvocationAllowance>,
    pub http: &'a dyn RemoteHttp,
}

/// Delivers a continuation after the session handle store atomically claimed it for one owner.
pub async fn dispatch_to_claimed_agent_address(
    mut input: DispatchToClaimedAgentAddress<'_>,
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

    match deliver_to_agent_address(&mut input, &identity, &address).await {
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
    input: &mut DispatchToClaimedAgentAddress<'_>,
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

    if let Some(grant) = &input.local_allowance
        && (grant.identity.child_session_id != address.session_id()
            || grant.identity.parent_session_id != input.current_session.session_id
            || grant.identity.call_id != call_id
            || !matches!(input.handle, AgentHandle::Claimed { operation_id, owner_id, .. }
                if operation_id == &grant.identity.operation_id && owner_id == &grant.identity.owner_id))
    {
        return Err(DeliveryFailure {
            delivery_ambiguous: false,
            permanent: true,
            cause: "The local grant does not match the admitted child invocation.".to_owned(),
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
        delivery_id: input.local_allowance.as_ref().map(|allowance| {
            format!(
                "local-allowance:{}:{}",
                allowance.identity.operation_id, allowance.generation
            )
        }),
        auth: Some(input.auth.clone()),
        caller,
        payload: adam_protocol::DeliverPayload {
            local_allowance: input
                .local_allowance
                .take()
                .map(|allowance| adam_protocol::LocalAllowanceDelivery::Grant { allowance }),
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

    // -- eve's `describe("claimed child delivery")` (`subagents/handle-dispatch.test.ts`) --

    use crate::http::testing::FakeRemoteHttp;
    use crate::test_support::RecordingRuntimes;
    use adam_harness::handles::store::AgentIdentity;
    use adam_runtime::subagent_registry::{RuntimeRegisteredSubagent, RuntimeSubagentRegistry};
    use adam_runtime::types::ResolvedRuntimeDelegationNode;

    fn research_action() -> RuntimeAgentDispatchRequest {
        RuntimeAgentDispatchRequest::SubagentCall {
            call_id: "update-call".into(),
            description: "Research".into(),
            input: json!({ "message": "Use Alice's updated requirements" })
                .as_object()
                .cloned()
                .expect("object"),
            name: "research".into(),
            node_id: "subagents/research".into(),
            subagent_name: "research".into(),
        }
    }

    fn claimed_handle(address: AgentAddress) -> AgentHandle {
        AgentHandle::Claimed {
            identity: AgentIdentity {
                id: "agent".into(),
                name: "research".into(),
                node_id: "subagents/research".into(),
            },
            operation_id: "original-operation".into(),
            call_id: Some("original-call".into()),
            address,
            owner_id: "original-task".into(),
        }
    }

    fn parent_session() -> HarnessSession {
        HarnessSession {
            continuation_token: "parent-token".into(),
            session_id: "parent".into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn steers_without_replacing_the_active_turns_caller() {
        let action = research_action();
        let handle = claimed_handle(AgentAddress::Local {
            session_id: "child".into(),
            continuation_token: "child-token".into(),
        });
        let runtimes = RecordingRuntimes::new("unused", None);
        let registry = RuntimeSubagentRegistry::default();
        let http = FakeRemoteHttp::constant(200, "");

        let outcome = dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
            local_allowance: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            dynamic_remote_agent: None,
            dynamic_credentials: None,
            current_session: parent_session(),
            handle: &handle,
            reply: AgentReplyTarget::Steer,
            local_runtime: runtimes.runtime.clone(),
            http: &http,
        })
        .await;

        assert!(matches!(outcome, DispatchOutcome::Called { .. }));
        assert_eq!(
            runtimes.runtime.sent.lock().unwrap().as_slice(),
            [(
                "child".to_string(),
                SessionCommand::Send(SendCommand {
                    auth: Some(None),
                    caller: None,
                    payload: adam_protocol::DeliverPayload {
                        message: Some(adam_protocol::UserContent::Text(
                            "Use Alice's updated requirements".into()
                        )),
                        output_schema: None,
                        ..Default::default()
                    },
                    ..Default::default()
                })
            )]
        );
    }

    #[tokio::test]
    async fn supplies_a_new_caller_when_continuing_an_idle_child() {
        let action = research_action();
        let handle = claimed_handle(AgentAddress::Local {
            session_id: "child".into(),
            continuation_token: "child-token".into(),
        });
        let runtimes = RecordingRuntimes::new("unused", None);
        let registry = RuntimeSubagentRegistry::default();
        let http = FakeRemoteHttp::constant(200, "");

        dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
            local_allowance: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            dynamic_remote_agent: None,
            dynamic_credentials: None,
            current_session: parent_session(),
            handle: &handle,
            reply: AgentReplyTarget::Reply {
                parent_token: "reply-token".into(),
                task_id: Some("new-task".into()),
            },
            local_runtime: runtimes.runtime.clone(),
            http: &http,
        })
        .await;

        let sent = runtimes.runtime.sent.lock().unwrap();
        let (_, command) = sent.first().expect("one send");
        let SessionCommand::Send(SendCommand { caller, .. }) = command else {
            panic!("expected a send command");
        };
        assert_eq!(
            caller,
            &Some(TurnCaller {
                activity_observer: None,
                call_id: "update-call".into(),
                subagent_name: "research".into(),
                task_id: Some("new-task".into()),
                reply_to: TurnReplyTo::Hook {
                    token: "reply-token".into(),
                },
            })
        );
    }

    #[tokio::test]
    async fn reports_a_missing_child_without_starting_a_replacement() {
        let action = research_action();
        let handle = claimed_handle(AgentAddress::Local {
            session_id: "child".into(),
            continuation_token: "child-token".into(),
        });
        let runtimes = RecordingRuntimes::new("unused", None);
        runtimes
            .runtime
            .session_not_active
            .lock()
            .unwrap()
            .insert("child".into());
        let registry = RuntimeSubagentRegistry::default();
        let http = FakeRemoteHttp::constant(200, "");

        let outcome = dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
            local_allowance: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            dynamic_remote_agent: None,
            dynamic_credentials: None,
            current_session: parent_session(),
            handle: &handle,
            reply: AgentReplyTarget::Steer,
            local_runtime: runtimes.runtime.clone(),
            http: &http,
        })
        .await;

        assert!(matches!(
            outcome,
            DispatchOutcome::Error {
                delivery_permanent: Some(true),
                ..
            }
        ));
        assert_eq!(runtimes.runtime.dispatched.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn steers_a_remote_child_without_replacing_its_callback() {
        let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id: "update-call".into(),
            description: "Research".into(),
            input: json!({ "message": "Use Alice's updated requirements" })
                .as_object()
                .cloned()
                .expect("object"),
            name: "research".into(),
            node_id: "subagents/research".into(),
            remote_agent_name: "research".into(),
        };
        let handle = claimed_handle(AgentAddress::Remote {
            session_id: "remote-child".into(),
            url: "https://child.example".into(),
            callback_base_url: "https://parent.example".into(),
            credential_resolver: None,
        });
        let runtimes = RecordingRuntimes::new("unused", None);
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "subagents/research".into(),
            RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(
                    adam_runtime::types::ResolvedRuntimeRemoteAgentNode {
                        name: "research".into(),
                        node_id: "subagents/research".into(),
                        description: "Research".into(),
                        auth: None,
                        forward_principal: false,
                        headers: None,
                        output_schema: None,
                        path: "/eve/v1/session".into(),
                        tool: None,
                        url: "https://original.example".into(),
                        source: adam_definitions::source_ref::ModuleSourceRef::new(
                            "src",
                            "agent/subagents/research",
                        ),
                    },
                ),
                prepared: None,
            },
        );
        let http = FakeRemoteHttp::constant(200, r#"{"ok":true}"#);

        let outcome = dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
            local_allowance: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            dynamic_remote_agent: None,
            dynamic_credentials: None,
            current_session: parent_session(),
            handle: &handle,
            reply: AgentReplyTarget::Steer,
            local_runtime: runtimes.runtime.clone(),
            http: &http,
        })
        .await;

        assert!(matches!(outcome, DispatchOutcome::Called { .. }));
        assert!(runtimes.runtime.dispatched.lock().unwrap().is_empty());
        let request = http.last_request().expect("one remote request");
        assert_eq!(
            request.url,
            "https://child.example/eve/v1/session/remote-child"
        );
        let body = http.last_body().expect("json body");
        assert_eq!(body["message"], json!("Use Alice's updated requirements"));
        assert!(body.get("callback").is_none());
    }
}
