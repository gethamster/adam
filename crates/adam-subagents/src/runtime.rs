//! The parent-side child-session runtime (`adam_session::ChildSessionRuntime`).
//!
//! This is the object the session tier calls for every child-facing step: routing a delivery to
//! descendants, cancelling and terminating them, notifying a delegating caller, and proxying a
//! child's HITL or authorization event onto the parent stream.

use std::sync::Arc;

use adam_channel::runtime::Runtime;
use adam_context::keys::{
    ACTIVITY_OBSERVER_KEY, AUTH_KEY, CAPABILITIES_KEY, CHANNEL_INSTRUMENTATION_KEY,
    CONVERSATION_CONTEXT_KEY, CONVERSATION_ID_KEY, INITIATOR_AUTH_KEY,
};
use adam_context::{ContextReaderExt, deserialize_context};
use adam_definitions::BoxFuture;
use adam_harness::handles::query::{
    is_inbox_subagent_result_from_running_handle, read_agent_handles,
};
use adam_harness::handles::store::{AgentAddress, AgentHandle};
use adam_harness::proxy_input_requests::{AnswerHookRoute, ProxyInputRequest};
use adam_harness::types::{HarnessSession, SessionStateMap};
use adam_protocol::{
    AllowanceTopUpRequestHookPayload, DeliverHookPayload, HookPayload, JsonObject, JsonValue,
    RuntimeActionResult, RuntimeActionResultHookPayload, SubagentAuthorizationEventHookPayload,
    SubagentChildResult, SubagentDispatchFailure, SubagentInputRequestHookPayload, SubagentResult,
    TaskAgentRequestDelivery, TokenUsage, TurnCaller, TurnReplyTo, WorkflowToolAgentRequest,
    WorkflowToolRequest, WorkflowToolRunRequestMessage,
};
use adam_session::allowance_top_up::TopUpAnswer;
use adam_session::child_session_runtime::{
    CallerLifecycle, ChildSessionRuntime, NotifyTurnCallerInput, RoutedDelivery,
    SessionEventPublication, SessionStateTransition, set_child_session_runtime,
};
use adam_session::durable_session_store::{
    DurableSessionState, read_durable_session, replace_durable_session_snapshot,
};
use adam_session::error::{SessionError, SessionResult};
use adam_workflow::{Engine, RunWritable};

use crate::adapter::{ParentHookResumer, set_parent_hook_resumer};
use crate::callback_step::fire_session_callback;
use crate::child_runtime::{ChildRuntimeFactory, SubagentTierConfig};
use crate::event_proxy_step::proxy_subagent_event;
use crate::http::{HttpRequest, RemoteHttp};
use crate::parent_notification::{
    TurnLifecycle, create_cancelled_task_caller_result, create_settled_turn_result,
    read_parent_continuation_token, with_delegated_usage,
};
use crate::parent_result::{
    create_delegated_subagent_error_result, create_delegated_subagent_success_result,
};
use crate::start_local::{
    StartLocalSubagent, start_local_subagent, subagent_adapter_from_registry,
};
use crate::start_remote::{StartRemoteSubagent, start_remote_subagent};
use crate::terminate_child_sessions::{RemoteTerminationContext, terminate_child_handles};
use crate::token_budget::FundedInvocation;
use crate::tool::BuildSubagentRunInput;
use crate::tools::emit_event_step::emit_subagent_event;
use crate::tools::invoke_preparation::{plan_agent_dispatch, resolve_agent_invocation_action};
use crate::tools::invoke_step::{
    AgentInvocationDispatchResult, DispatchAgentInvocation, dispatch_agent_invocation,
    release_agent_invocation_owner,
};
use crate::tools::start::{SubagentStartTarget, subagent_parent_context};
use crate::tools::task_agent_requests::{
    AgentRequestDelivery, AppliedTaskAgentRequest, apply_task_agent_request,
};
use crate::tools::task_cancel::cancel_agent_invocation_owner;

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
}

/// Reads the session id stamped on a serialized run context.
fn context_session_id(serialized_context: &JsonObject) -> String {
    serialized_context
        .get("eve.sessionId")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Rebuilds the transient session projection from the receiving context and durable turn.
pub(crate) fn hydrate_event_context(
    container: adam_context::ContextContainer,
    state: Option<&JsonObject>,
) -> SessionResult<adam_context::ContextContainer> {
    let ctx = Arc::new(parking_lot::Mutex::new(container));
    let session = adam_context::session_provider::derive_session(&ctx, state)
        .map_err(|error| SessionError::message(error.to_string()))?;
    let mut container = Arc::try_unwrap(ctx)
        .expect("session hydration does not retain the context")
        .into_inner();
    container.set_virtual_context(&adam_context::keys::SESSION_KEY, session);
    Ok(container)
}

fn durable_state_map(state: &DurableSessionState) -> Option<SessionStateMap> {
    read_durable_session(state)
        .ok()
        .and_then(|durable| durable.state)
}

/// Reconstructs the [`HarnessSession`] fields a workflow-owned agent dispatch needs from a durable
/// checkpoint. Limited to the fields [`persist_session_state`] writes back, so the pair round-trips
/// without touching the durable projections (`agent`, `history`, `compaction`) this path never
/// rebuilds.
fn session_from_durable(state: &DurableSessionState) -> SessionResult<HarnessSession> {
    let durable = read_durable_session(state)?;
    Ok(HarnessSession {
        session_id: durable.session_id,
        root_session_id: durable.root_session_id,
        continuation_token: durable.continuation_token,
        state: durable.state,
        sandbox_state: durable.sandbox_state,
        limits: durable.limits,
        output_schema: durable.output_schema,
        task_id: durable.task_id,
        ..Default::default()
    })
}

/// Writes back the fields [`session_from_durable`] reconstructed, leaving every other durable
/// projection untouched.
fn persist_session_state(
    state: &DurableSessionState,
    session: &HarnessSession,
) -> SessionResult<DurableSessionState> {
    let mut durable = read_durable_session(state)?;
    durable.session_id = session.session_id.clone();
    durable.root_session_id = session.root_session_id.clone();
    durable.continuation_token = session.continuation_token.clone();
    durable.state = session.state.clone();
    durable.sandbox_state = session.sandbox_state.clone();
    durable.limits = session.limits;
    durable.output_schema = session.output_schema.clone();
    durable.task_id = session.task_id.clone();
    Ok(replace_durable_session_snapshot(state, &durable))
}

/// Synthesizes a `subagent-result` dispatch failure for an `agent-invoke` request this session
/// cannot dispatch, without a resolved [`adam_protocol::RuntimeAgentDispatchRequest`] to project it
/// from (`createUnavailableDynamicSubagentResult` and friends all assume one; this path sometimes
/// fails before one exists).
fn create_local_dispatch_failure(
    call_id: &str,
    subagent_name: &str,
    code: &str,
    message: &str,
) -> SubagentDispatchFailure {
    SubagentDispatchFailure {
        call_id: call_id.to_string(),
        is_error: adam_protocol::True,
        kind: Default::default(),
        origin: Default::default(),
        output: serde_json::json!({ "code": code, "message": message }),
        subagent_name: subagent_name.to_string(),
    }
}

/// The failure an `agent-invoke` request gets when its run no longer owns the invocation
/// (`AGENT_INVOCATION_NOT_ADMITTED` in `session-workflow-tool-run.ts`).
fn not_admitted_dispatch_failure(invocation_id: &str, target: &str) -> SubagentDispatchFailure {
    create_local_dispatch_failure(
        invocation_id,
        target,
        crate::agent_handle_errors::AGENT_INVOCATION_NOT_ADMITTED,
        "The workflow tool run no longer owns this agent invocation.",
    )
}

impl crate::proxied_deliver::ProxiedDeliverTransport for SubagentChildRuntime {
    fn send_task_answer<'a>(
        &'a self,
        task_inbox_token: &'a str,
        answer: adam_protocol::TaskInboundAnswerInput,
    ) -> BoxFuture<'a, SessionResult<crate::proxied_deliver::TaskAnswerDelivery>> {
        Box::pin(async move {
            let payload =
                serde_json::to_value(adam_protocol::TaskRunInboundPayload::Answer(answer))?;
            match self.engine().resume_hook(task_inbox_token, payload).await {
                Ok(_) => Ok(crate::proxied_deliver::TaskAnswerDelivery::Delivered),
                Err(error) if error.is_inactive_target() => {
                    Ok(crate::proxied_deliver::TaskAnswerDelivery::Unreachable)
                }
                Err(error) => Err(SessionError::from(error)),
            }
        })
    }

    fn resume_answer_hook<'a>(
        &'a self,
        token: &'a str,
        responses: Vec<adam_protocol::InputResponse>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.resume_answer_hook_with_responder(token, responses, None)
    }

    fn resume_answer_hook_with_responder<'a>(
        &'a self,
        token: &'a str,
        responses: Vec<adam_protocol::InputResponse>,
        responder: Option<adam_protocol::ResponderIdentity>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            for response in responses {
                let mut answer = serde_json::json!({
                    "optionId": response.option_id,
                    "text": response.text,
                });
                if let Some(responder) = &responder {
                    answer["responder"] = serde_json::to_value(responder)?;
                }
                self.engine()
                    .resume_hook(token, answer)
                    .await
                    .map_err(SessionError::from)?;
            }
            Ok(())
        })
    }

    fn resume_child_inbox<'a>(
        &'a self,
        child_continuation_token: &'a str,
        child_session_inbox: Option<&'a adam_protocol::inbox::SessionInboxAddress>,
        delivery: DeliverHookPayload,
    ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>> {
        Box::pin(async move {
            // The persisted session address wins: the continuation token the child was proxied
            // under may have been aliased since.
            let address = match child_session_inbox {
                Some(inbox) => {
                    adam_session::session_inbox::resume::SessionAddress::Session(inbox.clone())
                }
                None => adam_session::session_inbox::resume::SessionAddress::Token(
                    child_continuation_token.to_string(),
                ),
            };
            adam_session::session_inbox::resume::resume_session_inbox(
                self.engine(),
                &address,
                serde_json::to_value(&delivery)?,
            )
            .await
            .map(|accepted| accepted.receipt)
        })
    }

    fn post_remote_interaction_answers<'a>(
        &'a self,
        input: crate::proxied_deliver::RemoteInteractionAnswer,
    ) -> BoxFuture<'a, SessionResult<Option<String>>> {
        Box::pin(async move {
            crate::workflow_answer::post_current_answers(
                self.http(),
                &self.config.compiled_artifacts_source,
                self.engine(),
                input,
            )
            .await
            .map_err(SessionError::message)
        })
    }

    fn post_remote_answers<'a>(
        &'a self,
        url: &'a str,
        responses: Vec<adam_protocol::InputResponse>,
    ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>> {
        Box::pin(async move {
            // eve's task input delivery posts with `redirect: "error"`.
            let request = HttpRequest::post(url)
                .refusing_redirects()
                .with_json_body(&serde_json::json!({ "inputResponses": responses }))
                .map_err(|error| SessionError::message(error.to_string()))?;
            let response = self
                .http()
                .send(request)
                .await
                .map_err(|error| SessionError::message(error.to_string()))?;
            if response.ok() {
                Ok(None)
            } else {
                Err(SessionError::message(format!(
                    "Child task-input delivery failed with HTTP {}.",
                    response.status
                )))
            }
        })
    }
    fn post_remote_answers_with_responder<'a>(
        &'a self,
        parent_session_id: &'a str,
        url: &'a str,
        responses: Vec<adam_protocol::InputResponse>,
        responder: Option<adam_protocol::ResponderIdentity>,
        child_token: &'a str,
        target: Option<adam_protocol::RemoteWorkflowAnswerTarget>,
    ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>> {
        Box::pin(async move {
            match crate::workflow_answer::post_answers(crate::workflow_answer::PostRemoteAnswers {
                http: self.http(),
                source: &self.config.compiled_artifacts_source,
                engine: self.engine(),
                parent_session_id,
                url,
                responses: &responses,
                responder: responder.as_ref(),
                child_token,
                target: target.as_ref(),
            })
            .await
            .map_err(SessionError::message)?
            {
                adam_session::tasks::child::DeliverTaskInputOutcome::Delivered { receipt } => {
                    Ok(receipt)
                }
                adam_session::tasks::child::DeliverTaskInputOutcome::Unreachable => Err(
                    SessionError::message("Child task-input target is no longer pending."),
                ),
            }
        })
    }
}

impl ChildSessionRuntime for SubagentChildRuntime {
    fn prepare_background_agent_start<'a>(
        &'a self,
        context: &'a adam_context::SharedContext,
        session: &'a HarnessSession,
        owner_id: &'a str,
        identity: &'a adam_session::tasks::parent::subagent_task_projection::SubagentTaskIdentity,
    ) -> BoxFuture<
        'a,
        SessionResult<adam_session::tasks::parent::subagent_task_projection::SubagentTaskIdentity>,
    > {
        Box::pin(async move {
            let bundle = context
                .lock()
                .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
                .cloned()
                .ok_or_else(|| {
                    SessionError::message("Fresh remote preparation requires its compiled bundle.")
                })?;
            let registry = bundle.subagent_registry();
            if registry
                .dynamic_node_ids
                .contains(&identity.identity.node_id)
            {
                // Dynamic openings retain their evaluation at the existing dispatch boundary.
                return Ok(identity.clone());
            }
            let handles =
                adam_harness::handles::store::get_agent_handle_store(session.state.as_ref())
                    .map_err(|error| SessionError::message(error.to_string()))?;
            if handles.is_some_and(|store| {
                store
                    .handles
                    .iter()
                    .any(|handle| handle.identity().id == identity.identity.id)
            }) {
                return Err(SessionError::message(
                    "An existing reservation cannot establish a fresh remote opening.",
                ));
            }
            let remote = crate::remote_dispatch::resolve_remote_agent_for_action(
                registry,
                &identity.identity.node_id,
                &identity.identity.name,
            )
            .map_err(|error| SessionError::message(error.to_string()))?;
            let callback = self.config.resolved_callback_base_url().ok_or_else(|| {
                SessionError::message("Fresh remote preparation requires its callback destination.")
            })?;
            let bindings = crate::child_binding::ChildBindingLog::for_parent(
                self.engine(),
                &session.session_id,
            )
            .map_err(|error| SessionError::message(error.to_string()))?;
            let mint = crate::tools::receipt_identity::StartOperationMint {
                identity: identity.identity.clone(),
                operation: identity.operation.clone(),
            };
            let original = bindings
                .prepare_static(&mint, owner_id, &remote, &callback)
                .await
                .map_err(|error| SessionError::message(error.to_string()))?;
            Ok(
                adam_session::tasks::parent::subagent_task_projection::SubagentTaskIdentity {
                    identity: original.identity,
                    operation: original.operation,
                },
            )
        })
    }

    fn route_deliver_to_children<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        delivery: DeliverHookPayload,
        receipt_evidence: &'a [adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
        publication: SessionEventPublication,
    ) -> BoxFuture<'a, SessionResult<RoutedDelivery>> {
        Box::pin(async move {
            let mut durable = read_durable_session(session_state)?;
            let original = HarnessSession {
                session_id: durable.session_id.clone(),
                state: durable.state.clone(),
                ..Default::default()
            };
            let reconciled = adam_session::session::prompt_reconciliation::reconcile_prompt_state(
                &self.engine().writable(&durable.session_id, None),
                &original,
            )
            .await
            .ok();
            let changed = reconciled
                .as_ref()
                .is_some_and(|s| s.state != durable.state);
            if let Some(reconciled) = reconciled {
                durable.state = reconciled.state;
            }
            let current = adam_session::durable_session_store::replace_durable_session_snapshot(
                session_state,
                &durable,
            );
            let mut routed = crate::proxied_deliver::route_proxied_deliver(
                self,
                serialized_context,
                &current,
                delivery,
                receipt_evidence,
                Arc::new(move |input| {
                    let publication = publication.clone();
                    Box::pin(async move { publication.publish(input).await })
                }),
            )
            .await?;
            if changed {
                let transition = match &mut routed {
                    RoutedDelivery::CancelTurn { transition }
                    | RoutedDelivery::Remainder { transition, .. } => transition,
                };
                if transition.session_state.is_none() {
                    transition.session_state = Some(current);
                }
            }
            Ok(routed)
        })
    }

    fn cancel_descendant_turns<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(crate::cancel_descendant_turns::cancel_descendant_turns(
            Some(self.engine()),
            &self.config,
            self.http(),
            serialized_context,
            session_state,
        ))
    }

    fn cancel_descendant_turns_for_clear<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(
            crate::cancel_descendant_turns::cancel_descendant_turns_for_clear(
                Some(self.engine()),
                &self.config,
                self.http(),
                serialized_context,
                session_state,
            ),
        )
    }

    fn terminate_child_sessions<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let handles = Self::handles(session_state);
            if handles.is_empty() {
                return Ok(());
            }
            let has_remote = handles.iter().any(|handle| {
                handle
                    .address()
                    .is_some_and(|address| matches!(address, AgentAddress::Remote { .. }))
            });
            if !has_remote {
                terminate_child_handles(
                    &handles,
                    &session_state.session_id,
                    &self.config,
                    self.http(),
                    None,
                )
                .await;
                return Ok(());
            }
            let container = deserialize_context(serialized_context.clone())
                .await
                .map_err(SessionError::from)?;
            let bundle = container
                .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
                .cloned()
                .ok_or_else(|| {
                    SessionError::message("Child finalization requires serialized runtime context.")
                })?;
            let resolver_registries = vec![bundle.subagent_registry()];
            let bindings = crate::child_binding::ChildBindingLog::for_parent(
                self.engine(),
                &session_state.session_id,
            )
            .map_err(|_| SessionError::message("Private child binding storage is unavailable."))?;
            let remote = RemoteTerminationContext {
                registry: bundle.subagent_registry(),
                resolver_registries,
                bundle: Some(bundle.as_ref()),
                child_bindings: Some(&bindings),
            };
            terminate_child_handles(
                &handles,
                &session_state.session_id,
                &self.config,
                self.http(),
                Some(&remote),
            )
            .await;
            Ok(())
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

    fn fire_session_callback<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        output: JsonValue,
        is_error: bool,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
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
            .map_err(SessionError::message)
        })
    }

    fn fire_task_event_callback<'a>(
        &'a self,
        callback: &'a adam_protocol::SessionCallback,
        child_continuation_token: &'a str,
        child_session_id: &'a str,
        event: &'a adam_protocol::StreamEventBody,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let Some(event) = crate::callback_step::task_callback_event(event) else {
                return Ok(());
            };
            crate::callback_step::fire_task_event_callback(
                self.http(),
                callback,
                child_continuation_token,
                child_session_id,
                &event,
            )
            .await
            .map_err(SessionError::message)
        })
    }

    fn notify_delegated_parent<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        output: JsonValue,
        is_error: bool,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            // The parent hook of a locally delegated child.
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
        answer_hook: Option<&'a AnswerHookRoute>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            self.proxy_event(
                serialized_context,
                session_state,
                HookPayload::SubagentInputRequest(payload.clone()),
                answer_hook,
                None,
            )
            .await
        })
    }

    fn proxy_subagent_interaction<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a adam_protocol::SubagentInteractionHookPayload,
        answer_hook: Option<&'a AnswerHookRoute>,
        parent_task_id: Option<&'a str>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            self.proxy_event(
                serialized_context,
                session_state,
                HookPayload::SubagentInteraction(payload.clone()),
                answer_hook,
                parent_task_id,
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
                None,
                None,
            )
            .await
        })
    }

    fn emit_task_input_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        request: &'a adam_protocol::TaskInputRequestDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            let Some(payload) = crate::event_proxy_step::task_input_request_payload(request) else {
                return Ok(SessionStateTransition::default());
            };
            let container = deserialize_context(serialized_context.clone())
                .await
                .map_err(SessionError::from)?;
            let durable = read_durable_session(session_state)?;
            let container = hydrate_event_context(container, durable.state.as_ref())?;
            let session_id = context_session_id(serialized_context);
            let writable = self.engine().writable(&session_id, None);
            // The routes were committed by `recordTaskInputRequestStep`; emitting must not
            // re-record them under the now-namespaced parent request ids.
            crate::event_proxy_step::proxy_subagent_event(
                container,
                session_state,
                writable,
                &HookPayload::SubagentInputRequest(payload),
                None,
                Some(&request.task_id),
                false,
            )
            .await
            .map_err(SessionError::message)
        })
    }

    fn apply_task_authorization_event<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        delivery: &'a adam_protocol::TaskAuthorizationEventDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            let session = session_from_durable(session_state)?;
            if !crate::tools::accept_event_step::accept_task_authorization_event(
                delivery,
                session.state.as_ref(),
            ) {
                return Ok(SessionStateTransition::default());
            }
            let state =
                crate::event_proxy_step::apply_task_answer_receipts(session_state, delivery)?;
            self.proxy_event(
                serialized_context,
                &state,
                HookPayload::SubagentAuthorizationEvent(delivery.hook_payload.clone()),
                None,
                Some(&delivery.task_id),
            )
            .await
        })
    }

    fn cancel_task_owned_work<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        task_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let container = deserialize_context(serialized_context.clone())
                .await
                .map_err(SessionError::from)?;
            let session = session_from_durable(session_state)?;
            let bindings = crate::child_binding::ChildBindingLog::for_parent(
                self.engine(),
                &session.session_id,
            )
            .map_err(|_| SessionError::message("Private child binding storage is unavailable."))?;
            cancel_agent_invocation_owner(
                &container,
                task_id,
                session.state.as_ref(),
                self.runtime_for(None),
                self.http(),
                Some(&bindings),
            )
            .await
            .map_err(SessionError::message)
        })
    }

    fn apply_workflow_agent_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        session_writable: &'a RunWritable,
        message: &'a WorkflowToolRunRequestMessage,
        admitted: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            let WorkflowToolRequest::Agent(agent_request) = &message.request else {
                return Ok(SessionStateTransition::default());
            };
            if !admitted {
                if let WorkflowToolAgentRequest::AgentInvoke {
                    input,
                    invocation_id,
                } = agent_request
                {
                    let failure = not_admitted_dispatch_failure(invocation_id, &input.target);
                    if let Err(error) = self
                        .resume(
                            &message.reply_to,
                            HookPayload::RuntimeActionResult(RuntimeActionResultHookPayload {
                                kind: Default::default(),
                                results: vec![RuntimeActionResult::SubagentResult(
                                    SubagentResult::Dispatch(failure),
                                )],
                            }),
                        )
                        .await
                    {
                        let diagnostic = adam_channel::capability_error::format_capability_error(
                            &std::io::Error::other(error),
                            &[&message.reply_to],
                        );
                        tracing::warn!(
                            invocation_id = %invocation_id,
                            error_id = %diagnostic.error_id,
                            error = %diagnostic.message,
                            error_detail = %diagnostic.detail,
                            "the not-admitted agent invocation's reply hook no longer exists"
                        );
                    }
                }
                return Ok(SessionStateTransition::default());
            }
            // A background run's invocations are owned by its task; a blocking run's by the
            // run itself.
            let owner_id = message
                .from
                .task_id
                .as_deref()
                .unwrap_or(&message.from.run_id);
            match agent_request {
                WorkflowToolAgentRequest::AgentInvoke {
                    input,
                    invocation_id,
                } => {
                    self.apply_agent_invoke(
                        serialized_context,
                        session_state,
                        session_writable,
                        owner_id,
                        &message.from.turn_id,
                        message.from.sequence,
                        message.from.task_id.as_deref(),
                        &message.reply_to,
                        input,
                        invocation_id,
                        adam_harness::approval_tool_bindings::approved_call_requester(
                            session_state.session_state(),
                            &session_state.session().history,
                            &message.from.call_id,
                        )
                        .map_err(|error| SessionError::message(error.to_string()))?,
                    )
                    .await
                }
                WorkflowToolAgentRequest::AgentSettled { result } => {
                    self.apply_agent_settled(
                        serialized_context,
                        session_state,
                        session_writable,
                        owner_id,
                        message.from.task_id.as_deref(),
                        &message.reply_to,
                        result,
                    )
                    .await
                }
            }
        })
    }

    fn apply_task_agent_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        session_writable: &'a RunWritable,
        delivery: &'a TaskAgentRequestDelivery,
        turn_id: &'a str,
        sequence: u64,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            let task_id = delivery.task_id.as_str();
            match &delivery.request {
                WorkflowToolAgentRequest::AgentInvoke {
                    input,
                    invocation_id,
                } => {
                    self.apply_agent_invoke(
                        serialized_context,
                        session_state,
                        session_writable,
                        task_id,
                        turn_id,
                        sequence,
                        Some(task_id),
                        &delivery.reply_to,
                        input,
                        invocation_id,
                        None,
                    )
                    .await
                }
                WorkflowToolAgentRequest::AgentSettled { result } => {
                    self.apply_agent_settled(
                        serialized_context,
                        session_state,
                        session_writable,
                        task_id,
                        Some(task_id),
                        &delivery.reply_to,
                        result,
                    )
                    .await
                }
            }
        })
    }

    fn cancel_workflow_agent_owner<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        owner_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let session = session_from_durable(session_state)?;
            let container = deserialize_context(serialized_context.clone())
                .await
                .map_err(SessionError::from)?;
            let bindings = crate::child_binding::ChildBindingLog::for_parent(
                self.engine(),
                &session.session_id,
            )
            .map_err(|_| SessionError::message("Private child binding storage is unavailable."))?;
            if let Err(error) = cancel_agent_invocation_owner(
                &container,
                owner_id,
                session.state.as_ref(),
                self.runtime_for(None),
                self.http(),
                Some(&bindings),
            )
            .await
            {
                tracing::warn!(
                    owner_id = %owner_id,
                    %error,
                    "failed to cancel every child turn owned by a completed workflow tool run"
                );
            }
            Ok(())
        })
    }

    fn release_workflow_agent_owner<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        owner_id: &'a str,
        cancelled: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            let session = session_from_durable(session_state)?;
            let released = release_agent_invocation_owner(owner_id, &session, cancelled);
            let updated_state = persist_session_state(session_state, &released)?;
            Ok(SessionStateTransition {
                serialized_context: None,
                session_state: Some(updated_state),
            })
        })
    }

    fn prepare_background_subagent_completed(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        session_writable: &adam_workflow::RunWritable,
        event: adam_protocol::StreamEventBody,
    ) -> adam_session::child_session_runtime::BackgroundSubagentCompletion {
        let (context, state, writable) = (
            serialized_context.clone(),
            session_state.clone(),
            session_writable.clone(),
        );
        Arc::new(move || {
            let (context, state, writable, event) = (
                context.clone(),
                state.clone(),
                writable.clone(),
                event.clone(),
            );
            Box::pin(async move {
                let durable = read_durable_session(&state)?;
                let container = deserialize_context(context.clone())
                    .await
                    .map_err(SessionError::from)?;
                let container = hydrate_event_context(container, durable.state.as_ref())?;
                let merged =
                    emit_subagent_event(container, &context_session_id(&context), writable, event)
                        .await
                        .map_err(SessionError::message)?;
                Ok(SessionStateTransition {
                    serialized_context: Some(merged),
                    session_state: None,
                })
            })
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

    /// Answers in this serialized owner step: reserves and sends the unreserved share, or zero.
    /// The owner is the claimed handle's. A call the owner funded and then released gets zero;
    /// a call it never funded at the requesting session is unfunded.
    fn answer_allowance_top_up<'a>(
        &'a self,
        session_state: &'a DurableSessionState,
        request: &'a AllowanceTopUpRequestHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async move {
            let session = session_from_durable(session_state)?;
            let (call_id, child) = (request.call_id.as_str(), request.child_session_id.as_str());
            let (owner_id, operation_id) =
                match crate::token_budget::funded_invocation(&session, call_id, child) {
                    None => {
                        self.send_top_up_answer(child, call_id, &TopUpAnswer::Unfunded)
                            .await;
                        return Ok(SessionStateTransition::default());
                    }
                    Some(FundedInvocation::Released { operation_id }) => {
                        let session =
                            crate::token_budget::forget_funded_call(&session, &operation_id);
                        self.send_top_up_answer(child, call_id, &TopUpAnswer::Zero)
                            .await;
                        return Ok(SessionStateTransition {
                            serialized_context: None,
                            session_state: Some(persist_session_state(session_state, &session)?),
                        });
                    }
                    Some(FundedInvocation::Claimed {
                        owner_id,
                        operation_id,
                    }) => (owner_id, operation_id),
                };
            let fanout = self
                .local_allowance_fanout(&session, &owner_id, call_id)
                .await;
            let (session, grant) =
                crate::token_budget::grant_allowance_top_up(&session, &operation_id, fanout);
            let answer = grant.map_or(TopUpAnswer::Zero, TopUpAnswer::Granted);
            self.send_top_up_answer(child, call_id, &answer).await;
            Ok(SessionStateTransition {
                serialized_context: None,
                session_state: Some(persist_session_state(session_state, &session)?),
            })
        })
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
        answer_hook: Option<&AnswerHookRoute>,
        task_id: Option<&str>,
    ) -> SessionResult<SessionStateTransition> {
        let current_owner = if let HookPayload::SubagentInteraction(current) = &payload {
            let mut owners = Self::handles(session_state)
                .into_iter()
                .filter_map(|handle| match handle {
                    AgentHandle::Running {
                        identity,
                        operation,
                        address,
                    } if operation.call_id() == current.call_id
                        && identity.name == current.subagent_name
                        && address.session_id() == current.child_session_id =>
                    {
                        Some(None)
                    }
                    AgentHandle::Claimed {
                        identity,
                        owner_id,
                        call_id: Some(call),
                        address,
                        ..
                    } if call == current.call_id
                        && identity.name == current.subagent_name
                        && address.session_id() == current.child_session_id =>
                    {
                        Some(Some(owner_id))
                    }
                    _ => None,
                });
            let Some(owner) = owners.next() else {
                return Ok(SessionStateTransition::default());
            };
            if owners.next().is_some() {
                return Err(SessionError::message(
                    "Remote interaction has ambiguous native ownership.",
                ));
            }
            owner
        } else {
            None
        };
        let container = deserialize_context(serialized_context.clone())
            .await
            .map_err(SessionError::from)?;
        let durable = read_durable_session(session_state)?;
        let container = hydrate_event_context(container, durable.state.as_ref())?;
        let session_id = context_session_id(serialized_context);
        let writable = self.engine().writable(&session_id, None);
        if let HookPayload::SubagentInteraction(current) = &payload {
            let bindings =
                crate::child_binding::ChildBindingLog::for_parent(self.engine(), &session_id)
                    .map_err(|_| {
                        SessionError::message("Remote interaction binding is unavailable.")
                    })?;
            let Some(binding) = bindings
                .remote_start(&current.child_session_id, &current.call_id)
                .await
                .map_err(|_| {
                    SessionError::message("Remote interaction binding could not be verified.")
                })?
            else {
                return Ok(SessionStateTransition::default());
            };
            if binding.protocol_version != Some(3) || binding.name != current.subagent_name {
                return Ok(SessionStateTransition::default());
            }
            let native = session_from_durable(session_state)?;
            let recorded_task = if let Some(owner) = current_owner.as_deref() {
                adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(
                    native.state.as_ref(),
                    owner,
                )
                .map_err(|error| SessionError::message(error.to_string()))?
            } else {
                None
            };
            let actual_parent_task = recorded_task
                .as_ref()
                .map(|entry| entry.task.task_id.as_str());
            if task_id.is_some_and(|provided| Some(provided) != actual_parent_task) {
                return Ok(SessionStateTransition::default());
            }
            return crate::event_proxy_step::proxy_remote_interaction(
                container,
                session_state,
                writable,
                current,
                &binding,
                answer_hook,
                actual_parent_task,
            )
            .await
            .map_err(SessionError::message);
        }
        proxy_subagent_event(
            container,
            session_state,
            writable,
            &payload,
            answer_hook,
            task_id,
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
                crate::parent_notification::post_turn_callback(self.http(), url, result, session_id)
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
                    let diagnostic = adam_channel::capability_error::format_capability_error(
                        &std::io::Error::other(error),
                        &[token],
                    );
                    tracing::warn!(
                        call_id = %result.call_id,
                        error_id = %diagnostic.error_id,
                        error = %diagnostic.message,
                        error_detail = %diagnostic.detail,
                        "turn caller hook no longer exists"
                    );
                }
                Ok(())
            }
        }
    }

    /// Dispatches one `agent-invoke` request a workflow tool run's `agent()` call addressed to
    /// its owning session (`execution/tools/subagent/task-agent-requests.ts` `applyTaskAgentRequest`
    /// folded with `execution/tools/subagent/invoke-step.ts` `dispatchTaskAgentInvocationStep`).
    ///
    /// The child's reply target is the run's own hook (`reply_to`), not the session's inbox: the
    /// run is the one awaiting it (`invoke-agent.ts` `run_invocation`), and the subagent adapter
    /// forwards the child's HITL and authorization events to that same token, exactly as it does
    /// for any other delegated child.
    #[allow(clippy::too_many_arguments)]
    async fn apply_agent_invoke(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        session_writable: &RunWritable,
        owner_id: &str,
        turn_id: &str,
        sequence: u64,
        task_id: Option<&str>,
        reply_to: &str,
        input: &adam_protocol::InternalAgentInput,
        invocation_id: &str,
        requester: Option<Option<adam_protocol::SessionAuthContext>>,
    ) -> SessionResult<SessionStateTransition> {
        let session = session_from_durable(session_state)?;
        // `dispatchTaskAgentInvocationStep`: a task-owned invocation plans under the context
        // the task captured at creation; the receiving turn's context only carries emission.
        let (planning_context, activity_work_identity) =
            match crate::tools::invoke_step::admit_task_agent_invocation(
                &session,
                task_id,
                serialized_context,
            )
            .map_err(SessionError::message)?
            {
                crate::tools::invoke_step::TaskAgentInvocationAdmission::NotAdmitted => {
                    return Ok(SessionStateTransition::default());
                }
                crate::tools::invoke_step::TaskAgentInvocationAdmission::Admitted {
                    planning_context,
                    activity_work_identity,
                } => (planning_context, activity_work_identity),
            };
        let receiving = hydrate_event_context(
            deserialize_context(serialized_context.clone())
                .await
                .map_err(SessionError::from)?,
            session.state.as_ref(),
        )?;
        let mut container = match planning_context {
            Some(planning_context) => deserialize_context(planning_context)
                .await
                .map_err(SessionError::from)?,
            None => deserialize_context(serialized_context.clone())
                .await
                .map_err(SessionError::from)?,
        };
        if task_id.is_none()
            && let Some(requester) = requester
        {
            // Only execution planning adopts the exact approved call's verified requester.
            // The receiving context above still owns lifecycle emission and subsequent input.
            container.set(&AUTH_KEY, requester);
        }
        let bundle = {
            container
                .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
                .cloned()
        }
        .ok_or_else(|| {
            SessionError::message("The compiled bundle is missing from the run context.")
        })?;

        let retained = input.agent_id.as_ref().and_then(|id| {
            read_agent_handles(session.state.as_ref())
                .into_iter()
                .find(|handle| &handle.identity().id == id)
        });
        let resolved_action = match retained.as_ref() {
            Some(handle) => {
                crate::tools::invoke_preparation::resolve_retained_agent_invocation_action(
                    handle,
                    input,
                    invocation_id,
                )
            }
            None => resolve_agent_invocation_action(&container, input, invocation_id),
        };
        let action = match resolved_action {
            Ok(action) => action,
            Err(message) => {
                let failure = create_local_dispatch_failure(
                    invocation_id,
                    &input.target,
                    crate::agent_handle_errors::AGENT_UNREACHABLE,
                    &message,
                );
                if let Err(error) = self
                    .resume(
                        reply_to,
                        HookPayload::RuntimeActionResult(RuntimeActionResultHookPayload {
                            kind: Default::default(),
                            results: vec![RuntimeActionResult::SubagentResult(
                                SubagentResult::Dispatch(failure),
                            )],
                        }),
                    )
                    .await
                {
                    let diagnostic = adam_channel::capability_error::format_capability_error(
                        &std::io::Error::other(error),
                        &[reply_to],
                    );
                    tracing::warn!(
                        invocation_id = %invocation_id,
                        error_id = %diagnostic.error_id,
                        error = %diagnostic.message,
                        error_detail = %diagnostic.detail,
                        "an unresolvable agent invocation's reply hook no longer exists"
                    );
                }
                return Ok(SessionStateTransition::default());
            }
        };
        let node_id = crate::tool::read_dispatch_action(&action).1.to_string();
        let entry = plan_agent_dispatch(&action, &bundle, &container, None, &session);
        // A local child runs on its share of the unreserved quota, computed in this serialized
        // owner step after every earlier sibling's reservation. A remote child runs under its own
        // deployment's limits.
        let allowance = if entry.is_local() {
            let fanout = self
                .local_allowance_fanout(&session, owner_id, invocation_id)
                .await;
            Some(crate::token_budget::resolve_remaining_session_token_limits(
                &session, fanout,
            ))
        } else {
            None
        };

        let session_id = context_session_id(serialized_context);
        let auth = { container.get(&AUTH_KEY).cloned().flatten() };
        let initiator_auth = { container.get(&INITIATOR_AUTH_KEY).cloned().flatten() };
        let capabilities = { container.get(&CAPABILITIES_KEY).cloned() };
        let channel_metadata = { container.get(&CHANNEL_INSTRUMENTATION_KEY).cloned() };
        let inherited_conversation = { container.get(&CONVERSATION_CONTEXT_KEY).cloned() };
        let conversation_id = { container.get(&CONVERSATION_ID_KEY).cloned() };
        let activity_observer = { container.get(&ACTIVITY_OBSERVER_KEY).cloned() };
        // A generated subagent task's child reports under the task's recorded work identity
        // (from the admission above), bound to the parent's observer sink.
        let task_activity_observer = crate::tools::invoke_step::task_activity_observer(
            activity_observer.as_ref(),
            activity_work_identity.as_ref(),
        );

        let parent = subagent_parent_context(
            invocation_id,
            conversation_id,
            Some(reply_to.to_string()),
            &session_id,
            session.root_session_id.as_deref(),
            turn_id,
            sequence,
            None,
            None,
        );
        let bindings =
            crate::child_binding::ChildBindingLog::for_parent(self.engine(), &session_id).map_err(
                |_| SessionError::message("Private child binding storage is unavailable."),
            )?;
        let opening_for_start = match &entry {
            crate::tools::invoke_preparation::OwnerAgentDispatchPlanEntry::Start {
                target:
                    SubagentStartTarget::Remote {
                        dynamic_remote_agent: Some(_),
                        ..
                    },
            } => Some(
                adam_runtime::dynamic_remote_credentials::capture_dynamic_remote_opening(
                    &container, &node_id,
                )
                .map_err(|_| {
                    SessionError::message(
                        "The dynamic child opening observations could not be captured.",
                    )
                })?,
            ),
            _ => None,
        };
        let bindings_for_start = bindings.clone();
        let bundle_for_start = bundle.clone();
        // `dispatchAgentInvocation` → `startSubagent({ taskId })`: a child started for a
        // background task carries the owning task on its run input and adapter state.
        let task_id_for_start = task_id.map(str::to_string);
        let local_runtime = self.runtime_for(Some(&node_id));
        // Owned rather than `&self`: the `start` closure's future must satisfy `for<'s>` (any
        // caller-chosen `'s`, including `'static`), which a borrow scoped to this call cannot.
        let config_for_start = self.config.clone();
        let callback_base_url = self.config.resolved_callback_base_url();
        let callback_base_url_for_start = callback_base_url.clone();

        let dispatched = dispatch_agent_invocation(DispatchAgentInvocation {
            activity_work_identity,
            bundle: &bundle,
            ctx: &container,
            callback_base_url: callback_base_url.as_deref(),
            entry,
            owner_id,
            reply_to,
            session,
            session_id: &session_id,
            turn_id,
            sequence,
            task_id: task_id.map(str::to_string),
            local_runtime,
            http: self.http(),
            child_bindings: Some(&bindings),
            allowance,
            start: Box::new(move |target, current_session, start_mint| {
                Box::pin(async move {
                    match target {
                        SubagentStartTarget::Local {
                            dynamic_subagent_agent_config,
                            source,
                            ..
                        } => {
                            // The bundle's registry is a snapshot taken when the bundle was
                            // cached; a bundle loaded before the tier booted lacks the adapter,
                            // so fall back to the process-wide registration `install`
                            // performed.
                            let adapter = match subagent_adapter_from_registry(
                                &bundle_for_start.adapter_registry,
                            )
                            .or_else(|| {
                                adam_runtime::compiled_agent_cache::framework_adapters()
                                    .into_iter()
                                    .find(|adapter| {
                                        adapter.kind == crate::adapter_state::SUBAGENT_ADAPTER_KIND
                                    })
                            }) {
                                Some(adapter) => adapter,
                                None => {
                                    return crate::handle_dispatch::DispatchOutcome::Error {
                                        delivery_ambiguous: None,
                                        delivery_permanent: Some(true),
                                        result: create_local_dispatch_failure(
                                            crate::tool::read_dispatch_action(target.action()).0,
                                            crate::tool::dispatch_action_name(target.action()),
                                            crate::agent_handle_errors::SUBAGENT_START_FAILED,
                                            "The subagent adapter is not registered on this bundle.",
                                        ),
                                        session: current_session,
                                    };
                                }
                            };
                            start_local_subagent(StartLocalSubagent {
                                action: target.action(),
                                build: BuildSubagentRunInput {
                                    action: target.action(),
                                    auth,
                                    capabilities,
                                    channel_metadata,
                                    inherited_conversation,
                                    owner_allowance: allowance,
                                    initiator_auth,
                                    graph: Some(&bundle_for_start.graph),
                                    sandbox_session_id: None,
                                    self_agent: source.is_runtime(),
                                    parent: &parent,
                                    // `startSubagent`: `taskActivityObserver ?? activityObserver`.
                                    activity_observer: task_activity_observer.or(activity_observer),
                                    session: &current_session,
                                    source,
                                    task_id: task_id_for_start,
                                    adapter,
                                },
                                current_session: current_session.clone(),
                                dynamic_subagent_agent_config: dynamic_subagent_agent_config
                                    .clone(),
                                runtimes: &config_for_start,
                                source,
                            })
                            .await
                        }
                        SubagentStartTarget::Remote {
                            dynamic_remote_agent,
                            ..
                        } => {
                            start_remote_subagent(StartRemoteSubagent {
                                action: target.action(),
                                auth: auth.as_ref(),
                                registry: bundle_for_start.subagent_registry(),
                                callback_base_url: callback_base_url_for_start.as_deref(),
                                current_session: current_session.clone(),
                                dynamic_remote_agent: dynamic_remote_agent.as_ref(),
                                opening: opening_for_start,
                                bundle: Some(bundle_for_start.clone()),
                                start_operation: Some(start_mint),
                                bindings: Some(bindings_for_start),
                                initiator_auth: initiator_auth.as_ref(),
                                parent: &parent,
                                activity_observer: activity_observer.as_ref(),
                                task_activity_observer: task_activity_observer.as_ref(),
                                session: &current_session,
                                task_id: task_id_for_start,
                                http: config_for_start.http.as_ref(),
                            })
                            .await
                        }
                    }
                })
            }),
        })
        .await;

        match dispatched {
            AgentInvocationDispatchResult::Dispatched { event, session, .. } => {
                let updated_state = persist_session_state(session_state, &session)?;
                let merged_context =
                    emit_subagent_event(receiving, &session_id, session_writable.clone(), event)
                        .await
                        .map_err(SessionError::message)?;
                Ok(SessionStateTransition {
                    serialized_context: Some(merged_context),
                    session_state: Some(updated_state),
                })
            }
            AgentInvocationDispatchResult::Failed { result, session } => {
                let updated_state = persist_session_state(session_state, &session)?;
                self.resume(
                    reply_to,
                    HookPayload::RuntimeActionResult(RuntimeActionResultHookPayload {
                        kind: Default::default(),
                        results: vec![RuntimeActionResult::SubagentResult(
                            SubagentResult::Dispatch(result),
                        )],
                    }),
                )
                .await
                .map_err(SessionError::message)?;
                Ok(SessionStateTransition {
                    serialized_context: None,
                    session_state: Some(updated_state),
                })
            }
            AgentInvocationDispatchResult::NotAdmitted { session } => {
                let updated_state = persist_session_state(session_state, &session)?;
                Ok(SessionStateTransition {
                    serialized_context: None,
                    session_state: Some(updated_state),
                })
            }
        }
    }

    /// The admission divisor for `owner_id`, counting the calls its run already sent that this
    /// owner has not admitted yet: the run's journal against the handles in this session's state.
    /// An unreadable journal counts none, which keeps the parent's held-back share. A parent with
    /// no capped axis has nothing to split, so its run's journal is not read.
    async fn local_allowance_fanout(
        &self,
        session: &HarnessSession,
        owner_id: &str,
        invocation_id: &str,
    ) -> u32 {
        if !crate::token_budget::has_capped_axis(session) {
            return crate::token_budget::local_allowance_fanout(session, owner_id, 0);
        }
        // A background owner is its task; its run is the task's recorded run.
        let run_id = adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(
            session.state.as_ref(),
            owner_id,
        )
        .ok()
        .flatten()
        .map_or_else(|| owner_id.to_string(), |run| run.address.run_id);
        let admitted: Vec<String> = read_agent_handles(session.state.as_ref())
            .into_iter()
            .filter_map(|handle| match handle {
                AgentHandle::Reserved {
                    owner_id: owner,
                    call_id,
                    ..
                }
                | AgentHandle::Claimed {
                    owner_id: owner,
                    call_id,
                    ..
                } if owner == owner_id => call_id,
                _ => None,
            })
            .collect();
        let in_flight = adam_session::allowance_top_up::unadmitted_run_invocations(
            self.engine(),
            &run_id,
            invocation_id,
            &admitted,
        )
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%run_id, %error, "a run's unadmitted agent calls could not be read");
            0
        });
        crate::token_budget::local_allowance_fanout(session, owner_id, in_flight)
    }

    async fn send_top_up_answer(
        &self,
        child_session_id: &str,
        call_id: &str,
        answer: &TopUpAnswer,
    ) {
        let answer = adam_session::allowance_top_up::top_up_answer(call_id, answer);
        // A child that is already gone needs no answer.
        if let Err(error) = adam_session::session_inbox::resume::resume_session_inbox(
            self.engine(),
            &adam_session::session_inbox::resume::SessionAddress::session(child_session_id),
            answer,
        )
        .await
        {
            tracing::warn!(
                child_session_id = %child_session_id,
                %error,
                "a local child's allowance top-up answer could not be delivered"
            );
        }
    }

    /// Applies one `agent-settled` request: releases the handle, emits `subagent.completed` when
    /// the settlement produced one, then acknowledges the run's reply hook so its own
    /// `agent-settled` request unblocks (`applyTaskAgentRequest`'s `agent-settled` arm).
    #[allow(clippy::too_many_arguments)]
    async fn apply_agent_settled(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        session_writable: &RunWritable,
        owner_id: &str,
        task_id: Option<&str>,
        reply_to: &str,
        result: &SubagentChildResult,
    ) -> SessionResult<SessionStateTransition> {
        let session = session_from_durable(session_state)?;
        let delivery = AgentRequestDelivery {
            owner_id: owner_id.to_string(),
            reply_to: reply_to.to_string(),
            request: WorkflowToolAgentRequest::AgentSettled {
                result: result.clone(),
            },
            task_id: task_id.map(str::to_string),
        };
        let applied = apply_task_agent_request(&delivery, &session);
        let AppliedTaskAgentRequest::Settled {
            completion,
            session,
            acknowledge,
            ..
        } = applied
        else {
            // `agent-settled` always produces `Settled`; the `Invoke` arm belongs to the other
            // request kind.
            return Ok(SessionStateTransition::default());
        };
        let updated_state = persist_session_state(session_state, &session)?;
        let session_id = context_session_id(serialized_context);
        let merged_context = match completion {
            Some(event) => {
                let container = hydrate_event_context(
                    deserialize_context(serialized_context.clone())
                        .await
                        .map_err(SessionError::from)?,
                    session.state.as_ref(),
                )?;
                Some(
                    emit_subagent_event(container, &session_id, session_writable.clone(), event)
                        .await
                        .map_err(SessionError::message)?,
                )
            }
            None => None,
        };
        // A hook that no longer exists is not an error: the run may already have moved on.
        if let Err(error) = self
            .engine()
            .resume_hook(
                reply_to,
                serde_json::json!({ "kind": "agent-settled", "callId": acknowledge }),
            )
            .await
        {
            let diagnostic = adam_channel::capability_error::format_capability_error(
                &std::io::Error::other(error),
                &[reply_to],
            );
            tracing::warn!(
                call_id = %acknowledge,
                error_id = %diagnostic.error_id,
                error = %diagnostic.message,
                error_detail = %diagnostic.detail,
                "an agent-settled acknowledgement's reply hook no longer exists"
            );
        }
        Ok(SessionStateTransition {
            serialized_context: merged_context,
            session_state: Some(updated_state),
        })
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
    crate::workflow_delegate::install_background_agent_steerer();
    adam_session::tasks::child::install_task_activity_submitter(Arc::new(
        crate::submit_activity::HttpTaskActivitySubmitter::new(
            runtime.config().engine.clone(),
            runtime.config().http.clone(),
        ),
    ));
    adam_session::tasks::child::notify::install_remote_task_input_delivery(Arc::new(
        HttpRemoteTaskInputDelivery {
            engine: runtime.config().engine.clone(),
            http: runtime.config().http.clone(),
            source: runtime.config().compiled_artifacts_source.clone(),
        },
    ));
    set_installed_subagent_tier_config(runtime.config().clone());
    runtime
}

/// Posts a task run's answers to a remote child's task-input capability URL
/// (`deliverTaskInputResponsesStep`'s remote branch).
struct HttpRemoteTaskInputDelivery {
    engine: Arc<Engine>,
    http: Arc<dyn RemoteHttp>,
    source: adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource,
}

impl adam_session::tasks::child::RemoteTaskInputDelivery for HttpRemoteTaskInputDelivery {
    fn post_input_responses<'a>(
        &'a self,
        url: &'a str,
        input_responses: &'a [adam_protocol::InputResponse],
    ) -> BoxFuture<'a, Result<adam_session::tasks::child::DeliverTaskInputOutcome, String>> {
        Box::pin(async move {
            // eve's `deliverTaskInputResponsesStep` posts with `redirect: "error"`.
            let request = HttpRequest::post(url)
                .refusing_redirects()
                .with_json_body(&serde_json::json!({ "inputResponses": input_responses }))
                .map_err(|error| error.to_string())?;
            let response = self
                .http
                .send(request)
                .await
                .map_err(|error| error.to_string())?;
            if response.status == 404 {
                return Ok(adam_session::tasks::child::DeliverTaskInputOutcome::Unreachable);
            }
            if !response.ok() {
                return Err(format!(
                    "Child task-input delivery failed with HTTP {}.",
                    response.status
                ));
            }
            Ok(adam_session::tasks::child::DeliverTaskInputOutcome::Delivered { receipt: None })
        })
    }
    fn post_input_responses_with_responder<'a>(
        &'a self,
        parent_session_id: &'a str,
        url: &'a str,
        responses: &'a [adam_protocol::InputResponse],
        responder: Option<&'a adam_protocol::ResponderIdentity>,
        child_token: &'a str,
        target: Option<&'a adam_protocol::RemoteWorkflowAnswerTarget>,
    ) -> BoxFuture<'a, Result<adam_session::tasks::child::DeliverTaskInputOutcome, String>> {
        Box::pin(crate::workflow_answer::post_answers(
            crate::workflow_answer::PostRemoteAnswers {
                http: self.http.as_ref(),
                source: &self.source,
                engine: &self.engine,
                parent_session_id,
                url,
                responses,
                responder,
                child_token,
                target,
            },
        ))
    }
}

static INSTALLED_TIER_CONFIG: std::sync::RwLock<Option<SubagentTierConfig>> =
    std::sync::RwLock::new(None);

fn set_installed_subagent_tier_config(config: SubagentTierConfig) {
    *INSTALLED_TIER_CONFIG
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(config);
}

/// The tier configuration installed at boot, for seams registered below this crate.
pub fn installed_subagent_tier_config() -> Option<SubagentTierConfig> {
    INSTALLED_TIER_CONFIG
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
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

#[cfg(test)]
mod redirect_tests {
    use std::sync::Arc;

    use adam_session::tasks::child::RemoteTaskInputDelivery as _;

    use super::HttpRemoteTaskInputDelivery;
    use crate::http::testing::FakeRemoteHttp;
    use crate::http::{HttpResponse, RedirectPolicy, UNEXPECTED_REDIRECT_ERROR};

    /// eve's `deliverTaskInputResponsesStep` posts to the child's response URL with
    /// `redirect: "error"`.
    #[tokio::test]
    async fn task_input_delivery_refuses_redirects() {
        let http = FakeRemoteHttp::responding(|_| {
            Ok(HttpResponse {
                status: 302,
                body: String::new(),
            })
        });
        let engine = adam_workflow::Engine::new(
            Arc::new(adam_workflow::MemoryStore::new()),
            adam_workflow::WorkflowRegistry::new(),
            adam_workflow::EngineConfig::for_deployment("build:test"),
        );
        let delivery = HttpRemoteTaskInputDelivery {
            engine,
            http: Arc::new(http.clone()),
            source: adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::bundled(),
        };
        let error = delivery
            .post_input_responses("https://child.example/eve/v1/task-input/token", &[])
            .await
            .unwrap_err();
        assert_eq!(error, UNEXPECTED_REDIRECT_ERROR);
        assert_eq!(
            http.last_request().map(|request| request.redirect),
            Some(RedirectPolicy::Error)
        );
    }
}

#[cfg(test)]
mod notify_turn_caller_tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc as StdArc, Mutex as StdMutex};

    use adam_harness::types::SettledTurn;
    use adam_protocol::{TurnCaller, TurnReplyTo};
    use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
    use adam_session::child_session_runtime::{
        CallerLifecycle, ChildSessionRuntime, NotifyTurnCallerInput,
    };
    use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};

    use super::SubagentChildRuntime;
    use crate::child_runtime::SubagentTierConfig;

    struct FieldVisitor<'a>(&'a mut BTreeMap<String, String>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    struct CaptureSubscriber {
        events: StdArc<StdMutex<Vec<BTreeMap<String, String>>>>,
    }

    impl tracing::Subscriber for CaptureSubscriber {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut FieldVisitor(&mut fields));
            self.events
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(fields);
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    fn capture_logs() -> (
        tracing::subscriber::DefaultGuard,
        StdArc<StdMutex<Vec<BTreeMap<String, String>>>>,
    ) {
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let guard = tracing::subscriber::set_default(CaptureSubscriber {
            events: StdArc::clone(&events),
        });
        (guard, events)
    }

    fn runtime_over_empty_engine() -> StdArc<SubagentChildRuntime> {
        let engine = Engine::new(
            StdArc::new(MemoryStore::new()),
            WorkflowRegistry::new(),
            EngineConfig::for_deployment("build:test"),
        );
        SubagentChildRuntime::new(SubagentTierConfig::new(
            engine,
            RuntimeCompiledArtifactsSource::Bundled,
        ))
    }

    /// eve: "warns and returns when the caller hook no longer exists"
    /// (`subagents/parent-notification.test.ts`). `notifyTurnCallerStep` swallows a
    /// `HookNotFoundError` from `resumeHook` and warns instead of propagating; adam's
    /// `SubagentChildRuntime::deliver_settled_result` does the same for its `TurnReplyTo::Hook`
    /// branch, driven here through the `ChildSessionRuntime::notify_turn_caller` entry point.
    #[tokio::test]
    async fn warns_and_returns_when_the_caller_hook_no_longer_exists() {
        let (_log_guard, events) = capture_logs();
        let runtime = runtime_over_empty_engine();

        let caller = TurnCaller {
            activity_observer: None,
            call_id: "call-1".to_string(),
            subagent_name: "research".to_string(),
            task_id: None,
            reply_to: TurnReplyTo::Hook {
                token: "missing-token".to_string(),
            },
        };
        let result = runtime
            .notify_turn_caller(NotifyTurnCallerInput {
                caller,
                lifecycle: CallerLifecycle::Parked,
                session_id: "child-session".to_string(),
                settled: SettledTurn {
                    output: serde_json::json!("late answer"),
                    is_error: None,
                    usage: None,
                    notify_caller: None,
                },
            })
            .await;

        assert!(result.is_ok());

        let warning = events
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .find(|fields| {
                fields
                    .get("message")
                    .is_some_and(|message| message == "turn caller hook no longer exists")
            })
            .cloned()
            .expect("warn breadcrumb");
        assert_eq!(warning.get("call_id").map(String::as_str), Some("call-1"));
        assert!(!warning.contains_key("caller_token"));
        assert!(!format!("{warning:?}").contains("missing-token"));
        assert!(warning["error"].contains("[redacted]"));
        assert!(!warning["error_id"].is_empty());
    }
}

#[cfg(test)]
#[path = "receipt_transport_tests.rs"]
mod receipt_transport_tests;
