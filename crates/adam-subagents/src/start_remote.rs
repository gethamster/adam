//! Starting one remote subagent after dispatch planning selected its target
//! (`subagents/start-remote.ts`).

use crate::child_binding::{ChildBindingLog, StartState, dynamic_resolver_id};
use adam_context::keys::DynamicRemoteAgentConfig;
use adam_harness::handles::store::{AgentAddress, CredentialResolverRef};
use adam_harness::types::HarnessSession;
use adam_protocol::activity::ActivityWorkKind;
use adam_protocol::{ActivityObserverConfig, RuntimeAgentDispatchRequest, SessionAuthContext};
use adam_runtime::dynamic_remote_credentials::{
    DynamicRemoteOpeningBinding, restore_dynamic_remote_opening,
};
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;

use crate::activity_work::derive_child_activity_observer_config;
use crate::agent_handle_errors::REMOTE_AGENT_START_FAILED;
use crate::handle_dispatch::{DispatchOutcome, create_agent_error_result};
use crate::http::RemoteHttp;
use crate::invocation::SubagentParentContext;
use crate::remote_dispatch::{StartRemoteAgentSession, resolve_remote_agent_for_action};
use crate::tool::{dispatch_action_name, read_dispatch_action};
use crate::tools::receipt_identity::{StartOperationMint, mint_start_operation};

/// Input to [`start_remote_subagent`].
pub struct StartRemoteSubagent<'a> {
    pub capabilities: Option<adam_protocol::SessionCapabilities>,
    pub action: &'a RuntimeAgentDispatchRequest,
    pub auth: Option<&'a SessionAuthContext>,
    pub registry: &'a RuntimeSubagentRegistry,
    pub callback_base_url: Option<&'a str>,
    pub current_session: HarnessSession,
    pub dynamic_remote_agent: Option<&'a DynamicRemoteAgentConfig>,
    pub opening: Option<DynamicRemoteOpeningBinding>,
    pub bundle: Option<adam_runtime::runtime_context_keys::CompiledBundle>,
    pub start_operation: Option<StartOperationMint>,
    pub bindings: Option<ChildBindingLog>,
    pub initiator_auth: Option<&'a SessionAuthContext>,
    pub parent: &'a SubagentParentContext,
    pub activity_observer: Option<&'a ActivityObserverConfig>,
    /// Already resolved task-owned work; do not derive another child identity.
    pub task_activity_observer: Option<&'a ActivityObserverConfig>,
    pub session: &'a HarnessSession,
    pub task_id: Option<String>,
    pub http: &'a dyn RemoteHttp,
}

/// Starts one remote subagent: `POST <url>/eve/v1/session` with the parent's callback,
/// traceparent and baggage.
pub async fn start_remote_subagent(input: StartRemoteSubagent<'_>) -> DispatchOutcome {
    let (call_id, node_id, remote_agent_name, _) = read_dispatch_action(input.action);
    let name = dispatch_action_name(input.action).to_string();
    let parent_turn_id = input
        .parent
        .lineage
        .as_ref()
        .map(|lineage| lineage.turn.id.clone())
        .unwrap_or_default();
    let derived_observer = derive_child_activity_observer_config(
        input.activity_observer,
        call_id,
        ActivityWorkKind::RemoteAgent,
        remote_agent_name,
        &input.session.session_id,
        &parent_turn_id,
    );
    let activity_observer = input.task_activity_observer.cloned().or(derived_observer);

    // Preflight resolution failures happen before ownership exists, so they reject without
    // touching the handle store.
    let Some(callback_base_url) = input.callback_base_url else {
        if input.start_operation.is_some() {
            return ambiguous_start_failure(
                input.action,
                input.current_session,
                remote_agent_name,
                node_id,
                call_id,
            );
        }
        return remote_start_failure(
            input.action,
            input.current_session,
            "Cannot dispatch remote agent without a callback base URL.",
            remote_agent_name,
            node_id,
            call_id,
        );
    };
    let mut operation = input.start_operation.clone().unwrap_or_else(|| {
        mint_start_operation(
            call_id,
            remote_agent_name,
            node_id,
            &input.session.session_id,
            &parent_turn_id,
        )
    });
    let parent_position = remote_parent_position(&input, &operation);
    let mut known_child = None;
    let mut resumed_lower_contract = false;
    let (resolved_remote, bindings) = if input.dynamic_remote_agent.is_some() {
        let binding = match input.opening {
            Some(binding) => binding,
            None => {
                return remote_start_failure(
                    input.action,
                    input.current_session,
                    "Dynamic remote start requires its retained opening evaluation.",
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
        };
        let bindings = match input.bindings {
            Some(bindings) => bindings,
            None => {
                return remote_start_failure(
                    input.action,
                    input.current_session,
                    "Dynamic remote start requires private parent binding storage.",
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
        };
        let reserved = adam_harness::handles::query::read_agent_handles(input.current_session.state.as_ref())
            .iter().any(|handle| matches!(handle,
                adam_harness::handles::store::AgentHandle::Reserved { identity, operation_id, call_id: recorded_call, .. }
                if identity == &operation.identity && operation_id == operation.operation_id()
                    && recorded_call.as_deref() == Some(call_id)
            ));
        if !reserved
            || input.current_session.session_id != input.session.session_id
            || input
                .dynamic_remote_agent
                .is_some_and(|config| config.url != binding.destination_url())
        {
            return remote_start_failure(
                input.action,
                input.current_session,
                "Dynamic remote opening could not be committed for this parent reservation.",
                remote_agent_name,
                node_id,
                call_id,
            );
        }
        operation = match bindings.prepare(&operation, &binding).await {
            Ok(original) => original,
            Err(_) => {
                return ambiguous_start_failure(
                    input.action,
                    input.current_session,
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
        };
        match bindings.start_state(operation.operation_id()).await {
            Ok(StartState::Prepared) => {}
            Ok(StartState::RefusedBeforeAdmission) => resumed_lower_contract = true,
            Ok(StartState::RefusedTerminal) => {
                return remote_start_failure(
                    input.action,
                    input.current_session,
                    "Remote protocol mismatch refused before admission. No remote session was accepted.",
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
            Ok(StartState::Started(child)) => known_child = Some(child),
            _ => {
                return ambiguous_start_failure(
                    input.action,
                    input.current_session,
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
        }
        let bundle = match input.bundle {
            Some(bundle) => bundle,
            None => {
                return remote_start_failure(
                    input.action,
                    input.current_session,
                    "Dynamic remote start requires its retained runtime source.",
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
        };
        // Prepare is durable before any reconstruction or credential callback can execute.
        let remote = match restore_dynamic_remote_opening(&bundle, &binding).await {
            Ok(remote) => remote,
            Err(_) => {
                return remote_start_failure(
                    input.action,
                    input.current_session,
                    "Dynamic remote opening source or destination could not be reconstructed.",
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
        };
        (remote, Some(bindings))
    } else {
        let remote =
            match resolve_remote_agent_for_action(input.registry, node_id, remote_agent_name) {
                Ok(remote) => remote,
                Err(_) => {
                    return ambiguous_start_failure(
                        input.action,
                        input.current_session,
                        remote_agent_name,
                        node_id,
                        call_id,
                    );
                }
            };
        let Some(bindings) = input.bindings else {
            return ambiguous_start_failure(
                input.action,
                input.current_session,
                remote_agent_name,
                node_id,
                call_id,
            );
        };
        let handles =
            adam_harness::handles::query::read_agent_handles(input.current_session.state.as_ref());
        let owner = handles.iter().find_map(|handle| match handle {
            adam_harness::handles::store::AgentHandle::Reserved {
                identity,
                operation_id,
                call_id: recorded_call,
                owner_id,
            } if identity == &operation.identity
                && operation_id == operation.operation_id()
                && recorded_call.as_deref() == Some(call_id) =>
            {
                Some(owner_id.as_str())
            }
            _ => None,
        });
        let Some(owner) =
            owner.filter(|_| input.current_session.session_id == input.session.session_id)
        else {
            return ambiguous_start_failure(
                input.action,
                input.current_session,
                remote_agent_name,
                node_id,
                call_id,
            );
        };
        // Never prepare here: a retained reservation without a record may already have dispatched.
        match bindings
            .static_start_state(&operation, owner, &remote, callback_base_url)
            .await
        {
            Ok(StartState::Prepared) => {}
            Ok(StartState::RefusedBeforeAdmission) => resumed_lower_contract = true,
            Ok(StartState::RefusedTerminal) => {
                return remote_start_failure(
                    input.action,
                    input.current_session,
                    "Remote protocol mismatch refused before admission. No remote session was accepted.",
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
            Ok(StartState::Started(child)) => known_child = Some(child),
            _ => {
                return ambiguous_start_failure(
                    input.action,
                    input.current_session,
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
        }
        (remote, Some(bindings))
    };
    let credential_resolver = CredentialResolverRef {
        resolver_id: match input.dynamic_remote_agent {
            None => Some(node_id.to_string()),
            Some(_) => Some(dynamic_resolver_id(node_id)),
        },
    };

    if let Some(session_id) = known_child {
        return DispatchOutcome::Called {
            address: AgentAddress::Remote {
                session_id,
                url: resolved_remote.url.clone(),
                callback_base_url: callback_base_url.to_string(),
                credential_resolver: Some(credential_resolver),
            },
            call_id: call_id.to_string(),
            name,
            session: input.current_session,
            tool_name: remote_agent_name.to_string(),
        };
    }
    let request_contract = if resumed_lower_contract {
        crate::remote_dispatch::RemoteCreateRequestContract::Protocol2
    } else {
        match resolved_remote.remote_protocol {
            adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned => {
                crate::remote_dispatch::RemoteCreateRequestContract::NativeUnversioned
            }
            adam_definitions::subagent::RemoteAgentProtocol::Current => {
                crate::remote_dispatch::RemoteCreateRequestContract::Protocol3
            }
        }
    };
    if resolved_remote.remote_protocol == adam_definitions::subagent::RemoteAgentProtocol::Current
        && !resumed_lower_contract
        && parent_position.is_none()
    {
        return remote_start_failure(
            input.action,
            input.current_session,
            "Current remote dispatch requires its actual native parent opening coordinates.",
            remote_agent_name,
            node_id,
            call_id,
        );
    }
    let forward_principal = resolved_remote.forward_principal;
    let before_dispatch: Option<crate::remote_dispatch::BeforeRemoteStart> =
        bindings.as_ref().map(|bindings| {
            let bindings = bindings.clone();
            let operation_id = operation.operation_id().to_string();
            let parent_position = parent_position.clone();
            std::sync::Arc::new(move |event| {
                let bindings = bindings.clone();
                let operation_id = operation_id.clone();
                let parent_position = parent_position.clone();
                Box::pin(async move {
                    bindings
                        .dispatch_versioned_start(
                            &operation_id,
                            event,
                            parent_position,
                            forward_principal,
                        )
                        .await
                })
                    as adam_definitions::BoxFuture<'static, Result<(), adam_definitions::BoxError>>
            }) as crate::remote_dispatch::BeforeRemoteStart
        });
    match crate::remote_dispatch::start_remote_agent_session_with_contract(
        input.http,
        StartRemoteAgentSession {
            capabilities: input.capabilities,
            before_dispatch,
            action: input.action,
            auth: input.auth,
            callback_base_url: Some(callback_base_url),
            origin_audience: input.parent.origin_audience,
            activity_observer: activity_observer.as_ref(),
            initiator_auth: input.initiator_auth,
            operation_id: Some(operation.operation_id()),
            parent: Some(input.parent),
            remote: &resolved_remote,
            session: input.session,
            task_id: input.task_id.clone(),
        },
        request_contract,
    )
    .await
    {
        Ok(child) => {
            if let Some(bindings) = &bindings
                && bindings
                    .started_versioned(
                        operation.operation_id(),
                        &child.session_id,
                        child.protocol_version,
                    )
                    .await
                    .is_err()
            {
                return ambiguous_start_failure(
                    input.action,
                    input.current_session,
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
            DispatchOutcome::Called {
                address: AgentAddress::Remote {
                    session_id: child.session_id,
                    url: resolved_remote.url.clone(),
                    callback_base_url: callback_base_url.to_string(),
                    credential_resolver: Some(credential_resolver),
                },
                call_id: call_id.to_string(),
                name,
                session: input.current_session,
                tool_name: remote_agent_name.to_string(),
            }
        }
        Err(error) => {
            if let (crate::remote_dispatch::RemoteDispatchError::Start(error), Some(bindings)) =
                (&error, &bindings)
                && let Some(outcome) =
                    crate::child_binding::NamedUnconfirmedStart::from_error(error)
                && bindings
                    .unconfirmed_start(operation.operation_id(), &outcome)
                    .await
                    .is_err()
            {
                // Requested remains sticky even if the named outcome append cannot be confirmed.
                return ambiguous_start_failure(
                    input.action,
                    input.current_session,
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
            let unconfirmed = match &bindings {
                Some(bindings) => !matches!(
                    bindings.start_state(operation.operation_id()).await,
                    Ok(StartState::Prepared | StartState::RefusedTerminal)
                ),
                None => false,
            };
            if unconfirmed || crate::remote_dispatch::is_ambiguous_remote_agent_start_error(&error)
            {
                return ambiguous_start_failure(
                    input.action,
                    input.current_session,
                    remote_agent_name,
                    node_id,
                    call_id,
                );
            }
            remote_start_failure(
                input.action,
                input.current_session,
                &if input.dynamic_remote_agent.is_some() {
                    "The dynamic remote child start was refused before dispatch.".to_string()
                } else {
                    error.to_string()
                },
                remote_agent_name,
                node_id,
                call_id,
            )
        }
    }
}

fn ambiguous_start_failure(
    action: &RuntimeAgentDispatchRequest,
    session: HarnessSession,
    name: &str,
    node_id: &str,
    call_id: &str,
) -> DispatchOutcome {
    let mut failure = remote_start_failure(
        action,
        session,
        "The remote child start may have been accepted; its opening binding requires reconciliation before retry.",
        name,
        node_id,
        call_id,
    );
    if let DispatchOutcome::Error {
        delivery_ambiguous,
        result,
        ..
    } = &mut failure
    {
        *delivery_ambiguous = Some(true);
        if let Some(output) = result.output.as_object_mut() {
            output.insert("deliveryAmbiguous".into(), serde_json::Value::Bool(true));
        }
    }
    failure
}

fn remote_start_failure(
    action: &RuntimeAgentDispatchRequest,
    session: HarnessSession,
    message: &str,
    remote_agent_name: &str,
    node_id: &str,
    call_id: &str,
) -> DispatchOutcome {
    tracing::warn!(
        remote_agent_name = %remote_agent_name,
        node_id = %node_id,
        call_id = %call_id,
        error = %message,
        "remote agent start failed"
    );
    DispatchOutcome::Error {
        delivery_ambiguous: None,
        delivery_permanent: None,
        result: create_agent_error_result(action, REMOTE_AGENT_START_FAILED, message),
        session,
    }
}

#[cfg(test)]
#[path = "start_remote_binding_tests.rs"]
mod binding_tests;

#[cfg(test)]
#[path = "start_remote_static_tests.rs"]
mod static_tests;

#[cfg(test)]
mod tests {
    //! Port of `subagents/start-remote.test.ts`.

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use adam_definitions::source_ref::ModuleSourceRef;
    use adam_protocol::activity::{ActivityVersion1, ActivityWorkIdentityV1};
    use adam_protocol::{ActivitySinkV1, JsonObject, SessionParent, SessionTurn};
    use adam_runtime::subagent_registry::RuntimeRegisteredSubagent;
    use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeRemoteAgentNode};
    use serde_json::json;

    fn registry() -> RuntimeSubagentRegistry {
        let mut registry = RuntimeSubagentRegistry::default();
        registry.subagents_by_node_id.insert(
            "remoteAgents/research".into(),
            RuntimeRegisteredSubagent {
                definition: ResolvedRuntimeDelegationNode::Remote(ResolvedRuntimeRemoteAgentNode {
                    remote_protocol:
                        adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
                    name: "research".into(),
                    node_id: "remoteAgents/research".into(),
                    description: "Research remotely".into(),
                    auth: None,
                    forward_principal: false,
                    headers: None,
                    output_schema: None,
                    path: "/eve/v1/session".into(),
                    tool: None,
                    url: "https://remote.example".into(),
                    source: ModuleSourceRef::new("src", "agent/remote-agents/research"),
                }),
                prepared: None,
            },
        );
        registry
    }

    #[tokio::test]
    async fn derives_a_child_identity_when_no_task_owned_observer_is_supplied() {
        let task_observer = ActivityObserverConfig {
            sink: ActivitySinkV1 {
                url: "https://parent.example/activity".into(),
                version: ActivityVersion1,
            },
            work_identity: Some(ActivityWorkIdentityV1 {
                extra: Default::default(),
                call_id: None,
                id: "work:task".into(),
                kind: ActivityWorkKind::Task,
                label: None,
                name: Some("research-task".into()),
                parent_id: Some("work:root".into()),
                root_session_id: "root-session".into(),
                root_turn_id: "root-turn".into(),
                session_id: None,
                turn_id: None,
            }),
        };
        let mut message = JsonObject::new();
        message.insert("message".into(), json!("Find it"));
        let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id: "call-remote".into(),
            description: "Research remotely".into(),
            input: message,
            name: "remote_research".into(),
            node_id: "remoteAgents/research".into(),
            remote_agent_name: "research".into(),
        };
        let parent = SubagentParentContext {
            conversation_id: Some("root-session".into()),
            lineage: Some(SessionParent {
                call_id: "call-remote".into(),
                root_session_id: "root-session".into(),
                session_id: "parent-session".into(),
                turn: SessionTurn {
                    id: "parent-turn".into(),
                    sequence: 0,
                },
            }),
            continuation_token: Some("parent-token".into()),
            trace_context: None,
            origin_audience: Some(adam_protocol::ChannelAudience::Unknown),
        };
        let session = HarnessSession {
            session_id: "parent-session".into(),
            ..Default::default()
        };
        let registry = registry();
        let workflows = adam_workflow::WorkflowRegistry::new();
        workflows.register_fn("observer-parent", |_, _| {
            Box::pin(async { Ok(json!(null)) })
        });
        let engine = adam_workflow::Engine::new(
            std::sync::Arc::new(adam_workflow::MemoryStore::new()),
            workflows,
            Default::default(),
        );
        engine
            .start(
                "observer-parent",
                json!(null),
                adam_workflow::StartOptions {
                    run_id: Some(session.session_id.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let bindings = ChildBindingLog::for_parent(&engine, &session.session_id).unwrap();
        let mint = mint_start_operation(
            "call-remote",
            "research",
            "remoteAgents/research",
            &session.session_id,
            "parent-turn",
        );
        let remote =
            resolve_remote_agent_for_action(&registry, "remoteAgents/research", "research")
                .unwrap();
        bindings
            .prepare_static(&mint, "observer-owner", &remote, "https://parent.example")
            .await
            .unwrap();
        let (_, session) = adam_harness::handles::transitions::apply_task_agent_handle_command(
            &session,
            &adam_harness::handles::store::AgentHandleStoreCommand::Reserve {
                identity: mint.identity.clone(),
                operation_id: mint.operation_id().into(),
                call_id: Some("call-remote".into()),
                owner_id: "observer-owner".into(),
            },
        )
        .unwrap();
        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok": true, "sessionId": "remote-session", "status": "accepted"}).to_string(),
        );

        let outcome = start_remote_subagent(StartRemoteSubagent {
            capabilities: None,
            action: &action,
            auth: None,
            registry: &registry,
            callback_base_url: Some("https://parent.example"),
            current_session: session.clone(),
            dynamic_remote_agent: None,
            opening: None,
            bundle: None,
            start_operation: Some(mint),
            bindings: Some(bindings),
            initiator_auth: None,
            parent: &parent,
            activity_observer: Some(&task_observer),
            task_activity_observer: None,
            session: &session,
            task_id: Some("task-1".into()),
            http: &http,
        })
        .await;
        assert!(
            matches!(outcome, DispatchOutcome::Called { .. }),
            "{outcome:?}"
        );

        let body = http.last_body().expect("create request body");
        let observer = &body["activityObserver"];
        assert_eq!(observer["sink"], json!(task_observer.sink));
        let work = &observer["workIdentity"];
        assert_eq!(work["callId"], json!("call-remote"));
        assert_eq!(work["kind"], json!("remote-agent"));
        assert_eq!(work["name"], json!("research"));
        assert_eq!(work["parentId"], json!("work:task"));
        assert_eq!(work["rootSessionId"], json!("root-session"));
        assert_eq!(work["rootTurnId"], json!("root-turn"));
        assert_eq!(body["callback"]["taskId"], json!("task-1"));
    }
}

/// A mirror uses an actual native parent position, never a child's subject as a turn id.
fn remote_parent_position(
    input: &StartRemoteSubagent<'_>,
    operation: &StartOperationMint,
) -> Option<adam_protocol::RequestCoordinates> {
    let parent = input.parent.lineage.as_ref()?;
    let owner =
        adam_harness::handles::query::read_agent_handles(input.current_session.state.as_ref())
            .into_iter()
            .find_map(|handle| match handle {
                adam_harness::handles::store::AgentHandle::Reserved {
                    operation_id,
                    owner_id,
                    identity,
                    ..
                } if operation_id == operation.operation_id() && identity == operation.identity => {
                    Some(owner_id)
                }
                _ => None,
            });
    crate::invocation::native_parent_position(
        &input.current_session,
        owner.as_deref(),
        &parent.turn.id,
        parent.turn.sequence,
    )
}
