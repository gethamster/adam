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
    ContinueRemoteAgentSession, RemoteAgentCallback, continue_remote_agent_session,
    is_ambiguous_remote_agent_continue_error, is_retryable_remote_agent_continue_error,
    resolve_remote_agent_for_action,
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
    pub child_bindings: Option<&'a crate::ChildBindingLog>,
    pub bundle: Option<&'a adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle>,
    pub current_session: HarnessSession,
    /// Actual native caller position; required before a versioned remote continuation.
    pub parent_position: Option<adam_protocol::RequestCoordinates>,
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
            let logical = adam_protocol::inbox::session_command_hook_token(address.session_id());
            let physical = adam_protocol::inbox::session_inbox_hook_token(&logical);
            let parent = match &input.reply {
                AgentReplyTarget::Reply { parent_token, .. } => parent_token.as_str(),
                AgentReplyTarget::Steer => "",
            };
            let diagnostic = adam_channel::capability_error::format_capability_error(
                &std::io::Error::other(failure.cause.clone()),
                &[parent, &logical, &physical],
            );
            tracing::warn!(
                agent_id = %agent_id,
                call_id = %read_dispatch_action(input.action).0,
                node_id = %identity.node_id,
                permanent = failure.permanent,
                subagent_name = %identity.name,
                error_id = %diagnostic.error_id,
                error = %diagnostic.message,
                error_detail = %diagnostic.detail,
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
        credential_resolver,
    } = address
    {
        let resolver_id = credential_resolver
            .as_ref()
            .and_then(|resolver| resolver.resolver_id.as_deref());
        let resolved = async {
            if crate::child_binding::is_dynamic_resolver(resolver_id) {
                let bindings = input.child_bindings.ok_or_else(crate::child_binding::invalid)?;
                let bundle = input.bundle.ok_or_else(crate::child_binding::invalid)?;
                let (action_call, action_node, action_name, _) = read_dispatch_action(input.action);
                if identity.node_id != action_node || identity.name != action_name
                    || (matches!(input.reply, AgentReplyTarget::Reply { .. })
                        && !matches!(input.handle, AgentHandle::Claimed { call_id: Some(recorded), .. } if recorded == action_call))
                { return Err(crate::child_binding::invalid()); }
                let remote = crate::child_credentials::resolve_child_remote(bundle, bindings,
                    crate::child_credentials::ChildRemote {
                        parent_session_id: &input.current_session.session_id,
                        child_session_id: session_id, call_id: None,
                        name: &identity.name, url, resolver_id,
                        owner_node_id: Some(&bundle.node.node_id),
                    }).await?;
                Ok(remote)
            } else {
                let remote = resolve_remote_agent_for_action(input.registry, &identity.node_id, &identity.name)
                    .map_err(|_| crate::child_binding::invalid())?;
                if remote.url != *url { return Err(crate::child_binding::invalid()); }
                Ok(remote)
            }
        }.await;
        let resolved_remote = match resolved {
            Ok(remote) => remote,
            Err(_) => {
                return Err(DeliveryFailure {
                    cause: "The retained remote child destination could not be verified.".into(),
                    delivery_ambiguous: false,
                    permanent: true,
                });
            }
        };
        let current = if resolved_remote.remote_protocol
            == adam_definitions::subagent::RemoteAgentProtocol::Current
        {
            let bindings = input.child_bindings.ok_or_else(|| DeliveryFailure {
                cause: "Current continuation requires its retained opening.".into(),
                delivery_ambiguous: false,
                permanent: false,
            })?;
            let position = input
                .parent_position
                .clone()
                .ok_or_else(|| DeliveryFailure {
                    cause: "Current continuation requires its actual native parent position."
                        .into(),
                    delivery_ambiguous: false,
                    permanent: false,
                })?;
            let current = bindings.request_current_continuation(crate::child_binding::CurrentContinuationRequest {
                child: session_id, name: &identity.name, url, resolver: resolver_id.ok_or_else(|| DeliveryFailure { cause: "Current continuation has no retained credential resolver.".into(), delivery_ambiguous: false, permanent: false })?,
                call: call_id, parent_position: position, reply: matches!(input.reply, AgentReplyTarget::Reply { .. }),
            }).await.map_err(|_| DeliveryFailure { cause: "The current continuation may already have been delivered; the existing child was retained without another POST.".into(), delivery_ambiguous: true, permanent: false })?;
            if current.confirmed {
                return Ok(());
            }
            Some((bindings, current))
        } else {
            None
        };
        if current.is_none() && crate::child_binding::is_dynamic_resolver(resolver_id) {
            // The exact claimed continuation association is durable before credentials or HTTP.
            let bindings = input.child_bindings.ok_or_else(|| DeliveryFailure {
                cause: "The private child opening store is unavailable.".into(),
                delivery_ambiguous: false,
                permanent: false,
            })?;
            if bindings.associate_call(session_id, call_id).await.is_err() {
                return Err(DeliveryFailure {
                    cause: "The child continuation association could not be confirmed; the existing child was retained.".into(),
                    delivery_ambiguous: false, permanent: false,
                });
            }
        }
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
        let continuation = ContinueRemoteAgentSession {
            activity_observer: input.activity_observer.as_ref(),
            auth: input.auth.as_ref(),
            callback: callback.as_ref(),
            message: read_subagent_message(action_input).to_string(),
            output_schema: normalize_requested_output_schema(action_input.get("outputSchema")),
            remote: &resolved_remote,
            session_id,
        };
        let result = match &current {
            Some((_, current)) => {
                crate::remote_dispatch::continue_remote_agent_session_current(
                    input.http,
                    continuation,
                    current.protocol_version,
                    &current.continuation_id,
                )
                .await
            }
            None => continue_remote_agent_session(input.http, continuation).await,
        };
        if result.is_ok()
            && let Some((bindings, current)) = &current
        {
            bindings.confirm_current_continuation(current).await.map_err(|_| DeliveryFailure { cause: "The current continuation was accepted but its confirmation is unknown; do not resend automatically.".into(), delivery_ambiguous: true, permanent: false })?;
        }
        return result.map_err(|error| DeliveryFailure {
            delivery_ambiguous: is_ambiguous_remote_agent_continue_error(&error),
            // A current receipt failure forbids another POST but does not mean the known
            // child stopped existing. Keep its handle and its sticky requested operation.
            permanent: !is_retryable_remote_agent_continue_error(&error)
                && !(current.is_some() && is_ambiguous_remote_agent_continue_error(&error)),
            cause: if crate::child_binding::is_dynamic_resolver(resolver_id) {
                "The dynamic remote child request failed.".into()
            } else {
                error.to_string()
            },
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
            parent_position: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            child_bindings: None,
            bundle: None,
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
            parent_position: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            child_bindings: None,
            bundle: None,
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
            parent_position: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            child_bindings: None,
            bundle: None,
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
                        remote_protocol:
                            adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                        name: "research".into(),
                        node_id: "subagents/research".into(),
                        description: "Research".into(),
                        auth: None,
                        forward_principal: false,
                        headers: None,
                        output_schema: None,
                        path: "/eve/v1/session".into(),
                        tool: None,
                        // The retained static source is the one that opened this child.
                        url: "https://child.example".into(),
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
            parent_position: None,
            activity_observer: None,
            action: &action,
            auth: None,
            registry: &registry,
            child_bindings: None,
            bundle: None,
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
