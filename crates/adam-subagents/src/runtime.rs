//! The parent-side child-session runtime (`adam_session::ChildSessionRuntime`).
//!
//! This is the object the session tier calls for every child-facing step: routing a delivery to
//! descendants, cancelling and terminating them, notifying a delegating caller, and proxying a
//! child's HITL or authorization event onto the parent stream.

use std::sync::Arc;

use adam_channel::runtime::{Runtime, RuntimeExt};
use adam_context::deserialize_context;
use adam_definitions::BoxFuture;
use adam_harness::handles::query::{
    is_inbox_subagent_result_from_running_handle, read_agent_handles,
};
use adam_harness::handles::store::{AgentAddress, AgentHandle};
use adam_harness::proxy_input_requests::{ProxyInputRequest, retire_proxy_input_requests};
use adam_harness::types::{HarnessSession, SessionStateMap};
use adam_protocol::{
    CancelCommand, DeliverHookPayload, DeliverPayload, HookPayload, JsonObject, JsonValue,
    RuntimeActionResult, SendCommand, SubagentAuthorizationEventHookPayload,
    SubagentInputRequestHookPayload, TokenUsage, TurnCaller, TurnReplyTo,
};
use adam_session::child_session_runtime::{
    CallerLifecycle, ChildSessionRuntime, NotifyTurnCallerInput, RoutedDelivery,
    SessionStateTransition, set_child_session_runtime,
};
use adam_session::durable_session_store::{
    DurableSessionState, read_durable_session, replace_durable_session_snapshot,
};
use adam_session::error::{SessionError, SessionResult};
use adam_workflow::Engine;

use crate::adapter::{ParentHookResumer, set_parent_hook_resumer};
use crate::callback_step::fire_session_callback;
use crate::child_runtime::{ChildRuntimeFactory, SubagentTierConfig};
use crate::event_proxy_step::proxy_subagent_event;
use crate::hitl_proxy::{RoutedParentAction, route_deliver_payload};
use crate::http::{HttpRequest, RemoteHttp};
use crate::parent_notification::{
    TurnLifecycle, create_cancelled_task_caller_result, create_settled_turn_result,
    read_parent_continuation_token, settled_turn_callback_body, with_delegated_usage,
};
use crate::parent_result::{
    create_delegated_subagent_error_result, create_delegated_subagent_success_result,
};
use crate::remote_dispatch::{reset_remote_agent_session, resolve_remote_agent_for_action};

/// The installed subagent tier.
#[derive(Clone)]
pub struct SubagentChildRuntime {
    config: SubagentTierConfig,
}

impl std::fmt::Debug for SubagentChildRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubagentChildRuntime")
            .field("config", &self.config)
            .finish()
    }
}

impl SubagentChildRuntime {
    pub fn new(config: SubagentTierConfig) -> Arc<Self> {
        Arc::new(SubagentChildRuntime { config })
    }

    pub fn config(&self) -> &SubagentTierConfig {
        &self.config
    }

    fn engine(&self) -> &Arc<Engine> {
        &self.config.engine
    }

    fn http(&self) -> &dyn RemoteHttp {
        self.config.http.as_ref()
    }

    /// The runtime that owns local child sessions of `node_id`.
    fn runtime_for(&self, node_id: Option<&str>) -> Arc<dyn Runtime> {
        self.config.child_runtime(node_id, None)
    }

    async fn resume(&self, token: &str, payload: HookPayload) -> Result<(), String> {
        let value = serde_json::to_value(&payload).map_err(|error| error.to_string())?;
        self.engine()
            .resume_hook(token, value)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    /// The child handles this session still owns, in store order.
    fn handles(state: &DurableSessionState) -> Vec<AgentHandle> {
        read_durable_session(state)
            .ok()
            .and_then(|durable| durable.state)
            .map(|state| read_agent_handles(Some(&state)))
            .unwrap_or_default()
    }

    async fn forward_child_delivery(
        &self,
        route_token: &str,
        child_response_url: Option<&str>,
        task_id: Option<&str>,
        responses: Vec<adam_protocol::InputResponse>,
    ) -> Result<(), String> {
        // A remote task child answers through its parent-derived capability URL.
        if let Some(url) = child_response_url {
            let body = match task_id {
                None => serde_json::json!({ "inputResponses": responses }),
                Some(task_id) => serde_json::json!({
                    "inputResponses": responses,
                    "taskId": task_id,
                }),
            };
            let request = HttpRequest::post(url)
                .with_json_body(&body)
                .map_err(|error| error.to_string())?;
            let response = self
                .http()
                .send(request)
                .await
                .map_err(|error| error.to_string())?;
            return if response.ok() {
                Ok(())
            } else {
                Err(format!(
                    "Child task-input delivery failed with HTTP {}.",
                    response.status
                ))
            };
        }

        // A local child is addressed by the continuation token its adapter recorded.
        let command = SendCommand {
            payload: DeliverPayload {
                input_responses: Some(responses),
                ..Default::default()
            },
            ..Default::default()
        };
        self.runtime_for(None)
            .send_to_continuation(route_token, command)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

/// Reads the session id stamped on a serialized run context.
fn context_session_id(serialized_context: &JsonObject) -> String {
    serialized_context
        .get("eve.sessionId")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Applies proxy-route retirement to a durable session state.
fn retire_routes(
    state: &DurableSessionState,
    request_ids: &[String],
) -> Option<DurableSessionState> {
    let durable = read_durable_session(state).ok()?;
    let session = HarnessSession {
        session_id: durable.session_id.clone(),
        continuation_token: durable.continuation_token.clone(),
        state: durable.state.clone(),
        ..Default::default()
    };
    let retired = retire_proxy_input_requests(&session, request_ids);
    if retired.state == durable.state {
        return None;
    }
    let mut next = durable;
    next.state = retired.state;
    Some(replace_durable_session_snapshot(state, &next))
}

fn durable_state_map(state: &DurableSessionState) -> Option<SessionStateMap> {
    read_durable_session(state)
        .ok()
        .and_then(|durable| durable.state)
}

impl ChildSessionRuntime for SubagentChildRuntime {
    fn route_deliver_to_children<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        delivery: DeliverHookPayload,
    ) -> BoxFuture<'a, SessionResult<RoutedDelivery>> {
        Box::pin(async move {
            let state = durable_state_map(session_state);
            let mut remaining: Vec<DeliverPayload> = Vec::new();
            let mut cancel_turn = false;
            let mut retired: Vec<String> = Vec::new();

            for payload in &delivery.payloads {
                let routed = route_deliver_payload(payload, state.as_ref(), None);
                if routed.parent_action == Some(RoutedParentAction::CancelTurn) {
                    cancel_turn = true;
                }
                for bucket in routed.for_children {
                    match self
                        .forward_child_delivery(
                            &bucket.child_continuation_token,
                            bucket.child_response_url.as_deref(),
                            bucket.task_id.as_deref(),
                            bucket.payload,
                        )
                        .await
                    {
                        Ok(()) => retired.extend(bucket.retire_request_ids),
                        Err(error) => tracing::warn!(
                            child_continuation_token = %bucket.child_continuation_token,
                            %error,
                            "failed to forward a proxied answer to its child"
                        ),
                    }
                }
                if let Some(remainder) = routed.for_self {
                    remaining.push(remainder);
                }
            }

            let transition = SessionStateTransition {
                serialized_context: None,
                session_state: (!retired.is_empty())
                    .then(|| retire_routes(session_state, &retired))
                    .flatten(),
            };
            if cancel_turn {
                return Ok(RoutedDelivery::CancelTurn { transition });
            }
            Ok(RoutedDelivery::Remainder {
                transition,
                remainder: (!remaining.is_empty()).then(|| DeliverHookPayload {
                    payloads: remaining,
                    ..delivery
                }),
            })
        })
    }

    fn cancel_descendant_turns<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            for handle in Self::handles(session_state) {
                let Some(address) = handle.address() else {
                    continue;
                };
                if address.is_remote() {
                    // A remote child's cancellation needs its resolved credentials; the task tier
                    // performs it through `tools::task_cancel`.
                    continue;
                }
                if let Err(error) = self
                    .runtime_for(Some(&handle.identity().node_id))
                    .cancel_session(address.session_id(), CancelCommand::default())
                    .await
                {
                    tracing::warn!(
                        agent_id = %handle.identity().id,
                        %error,
                        "failed to cancel a descendant turn"
                    );
                }
            }
            Ok(())
        })
    }

    fn terminate_child_sessions<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let container = deserialize_context(serialized_context.clone())
                .await
                .map_err(SessionError::from)?;
            let bundle = {
                use adam_context::ContextReaderExt;
                container
                    .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
                    .cloned()
            };
            for handle in Self::handles(session_state) {
                let identity = handle.identity().clone();
                let Some(address) = handle.address() else {
                    continue;
                };
                match address {
                    AgentAddress::Remote {
                        session_id, url, ..
                    } => {
                        let Some(bundle) = &bundle else { continue };
                        let resolved = resolve_remote_agent_for_action(
                            bundle.subagent_registry(),
                            &identity.node_id,
                            &identity.name,
                            None,
                            None,
                        );
                        let Ok(remote) = resolved else { continue };
                        let remote = adam_runtime::types::ResolvedRuntimeRemoteAgentNode {
                            url: url.clone(),
                            ..remote
                        };
                        if let Err(error) =
                            reset_remote_agent_session(self.http(), &remote, session_id, None).await
                        {
                            tracing::warn!(agent_id = %identity.id, %error, "failed to reset a remote child session");
                        }
                    }
                    other => {
                        if let Err(error) = self
                            .runtime_for(Some(&identity.node_id))
                            .reset_session(
                                other.session_id(),
                                Some("Parent session ended".to_string()),
                            )
                            .await
                        {
                            tracing::warn!(agent_id = %identity.id, %error, "failed to reset a child session");
                        }
                    }
                }
            }
            Ok(())
        })
    }

    fn cancel_indexed_session_tasks<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            // Every nonterminal task's child turns are cancelled; the task index itself is owned
            // by `adam-tasks` and settled by the session's own task tier.
            let _ = self
                .cancel_descendant_turns(&JsonObject::new(), session_state)
                .await;
            Ok(SessionStateTransition::default())
        })
    }

    fn resolve_initial_turn_caller<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
    ) -> BoxFuture<'a, SessionResult<Option<TurnCaller>>> {
        Box::pin(async move {
            crate::parent_notification::resolve_initial_turn_caller(serialized_context)
                .map_err(SessionError::message)
        })
    }

    fn bind_turn_caller_context<'a>(
        &'a self,
        caller: &'a TurnCaller,
        serialized_context: JsonObject,
    ) -> BoxFuture<'a, SessionResult<JsonObject>> {
        Box::pin(async move {
            crate::parent_notification::bind_turn_caller_context(caller, serialized_context)
                .map_err(SessionError::message)
        })
    }

    fn notify_turn_caller<'a>(
        &'a self,
        input: NotifyTurnCallerInput,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let settled = crate::parent_notification::SettledTurnNotification {
                output: input.settled.output.clone(),
                is_error: input.settled.is_error == Some(true),
                usage: input.settled.usage.clone(),
            };
            let lifecycle = match input.lifecycle {
                CallerLifecycle::Parked => TurnLifecycle::Parked,
                CallerLifecycle::Terminal => TurnLifecycle::Terminal,
            };
            let result = create_settled_turn_result(&input.caller, lifecycle, &settled);
            self.deliver_settled_result(&input.caller, &result, &input.session_id)
                .await
        })
    }

    fn notify_cancelled_task_caller<'a>(
        &'a self,
        caller: Option<TurnCaller>,
        session_id: &'a str,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let Some(caller) = caller else { return Ok(()) };
            let result = create_cancelled_task_caller_result(&caller, usage);
            self.deliver_settled_result(&caller, &result, session_id)
                .await
        })
    }

    fn finalize_delegated_session<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        output: JsonValue,
        is_error: bool,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            // `fireSessionCallbackStep`: the session's own configured callback.
            let (callback_output, callback_error) = if is_error {
                (None, Some(&output))
            } else {
                (Some(&output), None)
            };
            fire_session_callback(
                self.http(),
                serialized_context,
                callback_output,
                callback_error,
                usage.as_ref(),
            )
            .await
            .map_err(SessionError::message)?;

            // `notifyDelegatedParentStep`: the parent hook of a locally delegated child.
            let Some(parent_token) = read_parent_continuation_token(serialized_context) else {
                return Ok(());
            };
            let result = if is_error {
                create_delegated_subagent_error_result(
                    serialized_context,
                    &crate::parent_notification::to_error_message(&output),
                )
            } else {
                create_delegated_subagent_success_result(serialized_context, output.clone())
            };
            let Some(result) = result else { return Ok(()) };
            let result = with_delegated_usage(&result, usage.as_ref());
            self.resume(
                &parent_token,
                HookPayload::RuntimeActionResult(adam_protocol::RuntimeActionResultHookPayload {
                    kind: Default::default(),
                    results: vec![RuntimeActionResult::SubagentResult(
                        adam_protocol::SubagentResult::Child(result),
                    )],
                }),
            )
            .await
            .map_err(SessionError::message)
        })
    }

    fn proxy_subagent_input_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a SubagentInputRequestHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            self.proxy_event(
                serialized_context,
                session_state,
                HookPayload::SubagentInputRequest(payload.clone()),
            )
            .await
        })
    }

    fn proxy_subagent_authorization_event<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a SubagentAuthorizationEventHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            self.proxy_event(
                serialized_context,
                session_state,
                HookPayload::SubagentAuthorizationEvent(payload.clone()),
            )
            .await
        })
    }

    fn accepts_subagent_result(
        &self,
        session_state: &DurableSessionState,
        result: &RuntimeActionResult,
    ) -> bool {
        let RuntimeActionResult::SubagentResult(adam_protocol::SubagentResult::Child(child)) =
            result
        else {
            return false;
        };
        is_inbox_subagent_result_from_running_handle(
            durable_state_map(session_state).as_ref(),
            child,
        )
    }

    fn accepts_proxy_payload(
        &self,
        session_state: &DurableSessionState,
        call_id: &str,
        subagent_name: &str,
        child_session_id: &str,
    ) -> bool {
        Self::handles(session_state).iter().any(|handle| {
            matches!(
                handle,
                AgentHandle::Running { identity, operation, address }
                    if operation.call_id() == call_id
                        && identity.name == subagent_name
                        && address.session_id() == child_session_id
            )
        })
    }
}

impl SubagentChildRuntime {
    async fn proxy_event(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        payload: HookPayload,
    ) -> SessionResult<SessionStateTransition> {
        let container = deserialize_context(serialized_context.clone())
            .await
            .map_err(SessionError::from)?;
        let session_id = context_session_id(serialized_context);
        let writable = self.engine().writable(&session_id, None);
        proxy_subagent_event(
            container,
            session_state,
            writable,
            &payload,
            None,
            None,
            true,
        )
        .await
        .map_err(SessionError::message)
    }

    async fn deliver_settled_result(
        &self,
        caller: &TurnCaller,
        result: &adam_protocol::SubagentChildResult,
        session_id: &str,
    ) -> SessionResult<()> {
        match &caller.reply_to {
            TurnReplyTo::Callback { url, .. } => {
                let body = settled_turn_callback_body(result, session_id);
                crate::callback_step::post_session_callback_request(self.http(), url, &body, "Turn")
                    .await
                    .map_err(SessionError::message)
            }
            TurnReplyTo::Hook { token } => {
                // A caller whose hook is already gone is not an error: the turn still settled.
                if let Err(error) = self
                    .resume(
                        token,
                        HookPayload::RuntimeActionResult(
                            adam_protocol::RuntimeActionResultHookPayload {
                                kind: Default::default(),
                                results: vec![RuntimeActionResult::SubagentResult(
                                    adam_protocol::SubagentResult::Child(result.clone()),
                                )],
                            },
                        ),
                    )
                    .await
                {
                    tracing::warn!(
                        call_id = %result.call_id,
                        caller_token = %token,
                        %error,
                        "turn caller hook no longer exists"
                    );
                }
                Ok(())
            }
        }
    }
}

impl ParentHookResumer for SubagentChildRuntime {
    fn resume<'a>(
        &'a self,
        token: &'a str,
        payload: HookPayload,
    ) -> BoxFuture<'a, Result<(), adam_channel::BoxError>> {
        Box::pin(async move {
            SubagentChildRuntime::resume(self, token, payload)
                .await
                .map_err(|error| -> adam_channel::BoxError { error.into() })
        })
    }
}

// -------------------------------------------------------------------------------------------
// Boot
// -------------------------------------------------------------------------------------------

/// Installs the subagent tier process-wide: the child-session runtime the session tier calls, the
/// parent-hook resumer the subagent adapter forwards through, and the workflow agent delegate a
/// workflow tool body reaches its owner with.
///
/// This is what the `adam` facade calls at boot, once, after building the workflow engine. The
/// facade must additionally:
///
/// * install [`crate::dynamic_tools::dynamic_subagent_tools_fn`] on the tool loop's
///   `dynamic_subagent_tools`;
/// * mount [`crate::callback_route::session_callback_route_handler`] and
///   [`crate::task_input_route::task_input_route_handler`] as the eve channel's
///   `session_callback` and `task_input` framework routes;
/// * install a `RemoteAgentStreamHeadersResolver` built from
///   [`crate::stream_proxy::remote_agent_stream_headers_resolver`].
pub fn install_subagent_runtime(config: SubagentTierConfig) -> Arc<SubagentChildRuntime> {
    let runtime = SubagentChildRuntime::new(config);
    adam_session::child_session_runtime::set_default_child_session_runtime(runtime.clone());
    set_parent_hook_resumer(runtime.clone());
    crate::adapter::register_subagent_adapter();
    crate::execute_workflow::register_subagent_tool_execute_workflow();
    crate::workflow_delegate::install_workflow_agent_delegate();
    runtime
}

/// Installs the child-session runtime on one context container
/// (`set_child_session_runtime` with the subagent implementation).
pub fn install_child_session_runtime(
    ctx: &mut adam_context::ContextContainer,
    runtime: Arc<SubagentChildRuntime>,
) {
    set_child_session_runtime(ctx, runtime);
}

/// The proxy routes a session currently holds, for diagnostics and tests.
pub fn session_proxy_routes(
    session_state: &DurableSessionState,
) -> indexmap::IndexMap<String, ProxyInputRequest> {
    adam_harness::proxy_input_requests::get_proxy_input_requests(
        durable_state_map(session_state).as_ref(),
    )
}
