//! Starting one remote subagent after dispatch planning selected its target
//! (`subagents/start-remote.ts`).

use adam_context::keys::DynamicRemoteAgentConfig;
use adam_harness::handles::store::{AgentAddress, CredentialResolverRef};
use adam_harness::types::HarnessSession;
use adam_protocol::activity::ActivityWorkKind;
use adam_protocol::{ActivityObserverConfig, RuntimeAgentDispatchRequest, SessionAuthContext};
use adam_runtime::subagent_registry::RuntimeSubagentRegistry;

use crate::activity_work::derive_child_activity_observer_config;
use crate::agent_handle_errors::REMOTE_AGENT_START_FAILED;
use crate::handle_dispatch::{DispatchOutcome, create_agent_error_result};
use crate::http::RemoteHttp;
use crate::invocation::SubagentParentContext;
use crate::remote_dispatch::{
    DynamicRemoteAgentCredentials, StartRemoteAgentSession, resolve_remote_agent_for_action,
    start_remote_agent_session,
};
use crate::tool::{dispatch_action_name, read_dispatch_action};
use crate::tools::receipt_identity::mint_start_operation;

/// Input to [`start_remote_subagent`].
pub struct StartRemoteSubagent<'a> {
    pub action: &'a RuntimeAgentDispatchRequest,
    pub auth: Option<&'a SessionAuthContext>,
    pub registry: &'a RuntimeSubagentRegistry,
    pub callback_base_url: Option<&'a str>,
    pub current_session: HarnessSession,
    pub dynamic_remote_agent: Option<&'a DynamicRemoteAgentConfig>,
    pub dynamic_credentials: Option<&'a DynamicRemoteAgentCredentials>,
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
        return remote_start_failure(
            input.action,
            input.current_session,
            "Cannot dispatch remote agent without a callback base URL.",
            remote_agent_name,
            node_id,
            call_id,
        );
    };
    let resolved_remote = match resolve_remote_agent_for_action(
        input.registry,
        node_id,
        remote_agent_name,
        input.dynamic_remote_agent,
        input.dynamic_credentials,
    ) {
        Ok(remote) => remote,
        Err(error) => {
            return remote_start_failure(
                input.action,
                input.current_session,
                &error.to_string(),
                remote_agent_name,
                node_id,
                call_id,
            );
        }
    };

    let operation = mint_start_operation(
        call_id,
        remote_agent_name,
        node_id,
        &input.session.session_id,
        &parent_turn_id,
    );
    let credential_resolver = CredentialResolverRef {
        resolver_id: Some(match input.dynamic_remote_agent {
            None => node_id.to_string(),
            Some(dynamic) => dynamic.credentials_step_id.clone().unwrap_or_default(),
        }),
    };

    match start_remote_agent_session(
        input.http,
        StartRemoteAgentSession {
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
    )
    .await
    {
        Ok(child) => DispatchOutcome::Called {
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
        },
        Err(error) => remote_start_failure(
            input.action,
            input.current_session,
            &error.to_string(),
            remote_agent_name,
            node_id,
            call_id,
        ),
    }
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
