//! The parent-side boundary to delegated child sessions (`subagents/*` as the session tier sees
//! it). `adam-subagents` installs an implementation; without one, a root session runs end to end
//! and every child-facing step is a no-op.
//!
//! eve reaches its subagent tier directly from `execution/*` (`route-child-delivery.ts`,
//! `cancel-descendant-turns-step.ts`, `terminate-child-sessions-step.ts`,
//! `subagents/parent-notification.ts`, `subagents/event-proxy-step.ts`). adam cannot: the
//! subagent crate sits *above* the session crate, because a child session is started through the
//! same [`adam_channel::Runtime`] this crate implements. The indirection is this trait, installed
//! on the durable context under [`CHILD_SESSION_RUNTIME_KEY`] (a transient key: the
//! implementation is re-installed by the host on every step, never serialized).

use std::sync::Arc;

use adam_context::{ContextContainer, context_key};
use adam_definitions::BoxFuture;
use adam_harness::proxy_input_requests::AnswerHookRoute;
use adam_harness::types::SettledTurn;
use adam_protocol::{
    AllowanceTopUpRequestHookPayload, DeliverHookPayload, JsonObject, RuntimeActionResult,
    SubagentAuthorizationEventHookPayload, SubagentInputRequestHookPayload,
    TaskAgentRequestDelivery, TokenUsage, TurnCaller, WorkflowToolRunRequestMessage,
};
use adam_workflow::RunWritable;

use crate::durable_session_store::DurableSessionState;
use crate::error::SessionResult;

#[doc(hidden)]
pub use crate::child_turn_observation::observe_native_child_turn_result;

/// One state transition produced by a child-facing step.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionStateTransition {
    pub serialized_context: Option<JsonObject>,
    pub session_state: Option<DurableSessionState>,
}

/// Native filter coordinates; data must be revalidated against the completed routing step.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutedPayloadIndices {
    pub payload_index: usize,
    pub response_indices: Vec<Option<usize>>,
}

/// Original native relay descriptor. Source text correlates this owner; it is not a capability.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeRelayRequest {
    pub request: adam_protocol::InputRequest,
    pub route: adam_harness::proxy_input_requests::ProxyInputRequest,
    pub event: adam_harness::pending_input_batches::PendingInputBatchEvent,
}

impl NativeRelayRequest {
    pub fn retained(
        session: &adam_harness::types::HarnessSession,
        id: &str,
    ) -> SessionResult<Self> {
        let route =
            adam_harness::proxy_input_requests::get_proxy_input_requests(session.state.as_ref())
                .get(id)
                .cloned()
                .ok_or_else(|| {
                    crate::error::SessionError::message("The native relay owner is unavailable.")
                })?;
        let event = adam_harness::clear_context::verified_proxy_event_if_recorded(
            session.state.as_ref(),
            id,
        )?
        .ok_or_else(|| {
            crate::error::SessionError::message("The native relay publication is unavailable.")
        })?;
        let request = adam_harness::prompt_selection::retained_proxy_request(session, id, &event)?;
        if route.kind != request.kind
            || (route.request_owner.is_none()
                && !(route.task_id.is_some()
                    && route.kind == adam_protocol::InputRequestKind::Question))
            || route.remote_interaction.is_some()
        {
            return Err(crate::error::SessionError::message(
                "The native relay descriptor does not match its request.",
            ));
        }
        Ok(Self {
            request,
            route,
            event,
        })
    }
}

/// Parent-owned asks decide here; a descendant transport only acknowledges forwarding.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NativeRelayAnswerDisposition {
    Forwarded,
    Answered,
}

/// One successfully forwarded response with its original native inbox provenance.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeRelayedAnswer {
    pub disposition: NativeRelayAnswerDisposition,
    pub request: NativeRelayRequest,
    pub response: adam_protocol::InputResponse,
    pub sources: Vec<crate::session::delivery_receipts::NativeAnswerSource>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NativeRelayRouting {
    pub session_id: String,
    pub parent_turn_id: String,
    /// Zero/one preserves absent versus explicitly-null native context during replay.
    pub inherited_auth: Vec<adam_protocol::JsonValue>,
    pub answers: Vec<NativeRelayedAnswer>,
    pub remaining: Vec<NativeRelayRequest>,
    pub has_parent_work: bool,
    pub cancelled: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NativeRelayResolution {
    pub request: NativeRelayRequest,
    pub outcome: adam_protocol::InputResolutionOutcome,
    pub response: Option<adam_protocol::InputResponse>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NativeRelayAdmission {
    pub session_id: String,
    pub parent_turn_id: String,
    pub requests: Vec<NativeRelayRequest>,
    pub resolutions: Vec<NativeRelayResolution>,
}

#[derive(Clone)]
pub(crate) struct CompletedRelaySource {
    pub step_id: Option<String>,
    pub input: adam_protocol::JsonValue,
    pub output: adam_protocol::JsonValue,
}

/// A Session-owned publication, executed only inside its existing routing step.
/// The writable is retained from the owning cursor, never reconstructed from event data.
#[derive(Clone)]
pub struct SessionEventPublication {
    publish: std::sync::Arc<
        dyn Fn(
                Option<adam_workflow::StepCtx>,
                SessionEventPublicationInput,
            ) -> BoxFuture<'static, SessionResult<SessionEventPublicationResult>>
            + Send
            + Sync,
    >,
    step: Option<adam_workflow::StepCtx>,
    route_indices: Arc<parking_lot::Mutex<Option<Vec<RoutedPayloadIndices>>>>,
    native_state: Option<Arc<DurableSessionState>>,
    inherited_auth: Option<adam_protocol::JsonValue>,
    relay_routing: Arc<parking_lot::Mutex<Option<NativeRelayRouting>>>,
    completed_relay: Arc<parking_lot::Mutex<Option<CompletedRelaySource>>>,
}

/// Explicit native publication supplied by an embedder or standalone transport fixture.
/// Product Session routes retain their cursor's bound writable instead.
pub type SessionEventPublisher = Arc<
    dyn Fn(
            SessionEventPublicationInput,
        ) -> BoxFuture<'static, SessionResult<SessionEventPublicationResult>>
        + Send
        + Sync,
>;

/// Events admitted by a native routing decision, before any answer transport effect.
#[derive(Clone)]
pub struct SessionEventPublicationInput {
    pub serialized_context: JsonObject,
    pub session_state: DurableSessionState,
    pub events: Vec<adam_protocol::StreamEventBody>,
    pub turn_id: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionEventPublicationResult {
    pub transition: SessionStateTransition,
    pub cancelled: bool,
}

impl SessionEventPublication {
    pub(crate) fn new(
        writable: RunWritable,
        state: &DurableSessionState,
        context: &JsonObject,
    ) -> Self {
        let owner_turn_id = state.emission_state.turn_id.clone();
        Self {
            native_state: Some(Arc::new(state.clone())),
            inherited_auth: context.get(adam_context::keys::AUTH_KEY.name()).cloned(),
            relay_routing: Arc::default(),
            completed_relay: Arc::default(),
            publish: Arc::new(move |step, input| {
                let writable = writable.clone();
                let owner_turn_id = owner_turn_id.clone();
                Box::pin(async move {
                    let step = step.ok_or_else(|| {
                        crate::error::SessionError::message(
                            "Session publication requires the owning routing step.",
                        )
                    })?;
                    if input.turn_id != owner_turn_id
                        || input.session_state.emission_state.turn_id != owner_turn_id
                    {
                        return Err(crate::error::SessionError::message(
                            "Publication cannot change its native cursor owner.",
                        ));
                    }
                    let can_cancel = !owner_turn_id.is_empty();
                    if !can_cancel && !input.events.is_empty() {
                        return Err(crate::error::SessionError::message(
                            "An ended turn cannot publish invented consumed-input events.",
                        ));
                    }
                    crate::session::state_cursor::publish_session_events(
                        &step, &writable, input, can_cancel,
                    )
                    .await
                })
            }),
            step: None,
            route_indices: Arc::default(),
        }
    }

    /// Supplies a required callback for a standalone native embedding without authored hooks.
    /// This does not create a Session writable, native receipt, owner, or serialized capability.
    /// Owning Session production callers always use their cursor's publication capability.
    pub fn from_callback(publish: SessionEventPublisher) -> Self {
        Self {
            publish: Arc::new(move |_, input| publish(input)),
            step: None,
            route_indices: Arc::default(),
            native_state: None,
            inherited_auth: None,
            relay_routing: Arc::default(),
            completed_relay: Arc::default(),
        }
    }

    pub(crate) fn bind(&self, step: adam_workflow::StepCtx) -> Self {
        Self {
            publish: self.publish.clone(),
            step: Some(step),
            route_indices: self.route_indices.clone(),
            native_state: self.native_state.clone(),
            inherited_auth: self.inherited_auth.clone(),
            relay_routing: self.relay_routing.clone(),
            completed_relay: self.completed_relay.clone(),
        }
    }

    /// The native capability checks every descriptor against its actual cursor checkpoint.
    /// Standalone callbacks cannot mint a completed Session source.
    pub fn record_relay_answers(
        &self,
        answers: Vec<NativeRelayedAnswer>,
        remaining: Vec<NativeRelayRequest>,
        has_parent_work: bool,
        cancelled: bool,
    ) -> SessionResult<()> {
        let Some(state) = &self.native_state else {
            return Ok(());
        };
        let session = adam_harness::types::HarnessSession {
            session_id: state.session_id.clone(),
            state: state.session_state().cloned(),
            ..Default::default()
        };
        for request in answers
            .iter()
            .map(|answer| &answer.request)
            .chain(remaining.iter())
        {
            if NativeRelayRequest::retained(&session, &request.request.request_id)? != *request {
                return Err(crate::error::SessionError::message(
                    "The relay result changed its native owner.",
                ));
            }
        }
        let mut saved = self.relay_routing.lock();
        if saved.is_some() {
            return Err(crate::error::SessionError::message(
                "The native relay result was recorded twice.",
            ));
        }
        *saved = Some(NativeRelayRouting {
            session_id: state.session_id.clone(),
            parent_turn_id: state.emission_state.turn_id.clone(),
            inherited_auth: self.inherited_auth.clone().into_iter().collect(),
            answers,
            remaining,
            has_parent_work,
            cancelled,
        });
        Ok(())
    }

    pub(crate) fn record_completed_relay_source(&self, source: CompletedRelaySource) {
        *self.completed_relay.lock() = Some(source);
    }
    pub(crate) fn completed_relay_source(&self) -> Option<CompletedRelaySource> {
        self.completed_relay.lock().clone()
    }

    pub(crate) fn relay_routing(&self) -> Option<NativeRelayRouting> {
        self.relay_routing.lock().clone()
    }
    pub(crate) fn restore_relay_routing(&self, routing: NativeRelayRouting) {
        *self.relay_routing.lock() = Some(routing);
    }

    pub fn record_remainder_indices(&self, indices: Vec<RoutedPayloadIndices>) {
        *self.route_indices.lock() = Some(indices);
    }
    pub fn remainder_indices(&self) -> Option<Vec<RoutedPayloadIndices>> {
        self.route_indices.lock().clone()
    }

    /// Publishes through the required native callback. A Session-owned callback rejects unbound use.
    pub async fn publish(
        &self,
        input: SessionEventPublicationInput,
    ) -> SessionResult<SessionEventPublicationResult> {
        (self.publish)(self.step.clone(), input).await
    }
}

/// One owned completion effect, prepared without I/O and invoked by the cursor's durable step.
pub type BackgroundSubagentCompletion =
    Arc<dyn Fn() -> BoxFuture<'static, SessionResult<SessionStateTransition>> + Send + Sync>;

/// What routing a delivery to descendants left for the parent.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum RoutedDelivery {
    /// The delivery cancelled the parent's active turn.
    CancelTurn { transition: SessionStateTransition },
    /// The part of the delivery the parent still has to act on; `None` when fully consumed.
    Remainder {
        transition: SessionStateTransition,
        remainder: Option<DeliverHookPayload>,
    },
}

impl RoutedDelivery {
    /// The identity routing: nothing is addressed to a child.
    pub fn passthrough(delivery: DeliverHookPayload) -> Self {
        RoutedDelivery::Remainder {
            transition: SessionStateTransition::default(),
            remainder: Some(delivery),
        }
    }
    pub fn transition(&self) -> &SessionStateTransition {
        match self {
            RoutedDelivery::CancelTurn { transition } => transition,
            RoutedDelivery::Remainder { transition, .. } => transition,
        }
    }
}

/// Where a settled answer is in the caller's lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallerLifecycle {
    /// The turn settled and the session parked; more turns may follow.
    Parked,
    /// The session itself ended.
    Terminal,
}

/// Input to [`ChildSessionRuntime::notify_turn_caller`].
#[derive(Clone, Debug)]
pub struct NotifyTurnCallerInput {
    pub caller: TurnCaller,
    pub lifecycle: CallerLifecycle,
    pub session_id: String,
    pub settled: SettledTurn,
}

/// The parent-side steps a session needs from the subagent tier.
///
/// Every method has a default that keeps a root session correct: no descendants exist, so
/// routing is the identity, cancellation and termination are no-ops, and there is no caller to
/// notify.
pub trait ChildSessionRuntime: Send + Sync {
    /// Prepares a fresh background remote opening before its native handle is reserved.
    /// Existing reservations must never use this boundary to backfill missing authority.
    fn prepare_background_agent_start<'a>(
        &'a self,
        _context: &'a adam_context::SharedContext,
        _session: &'a adam_harness::types::HarnessSession,
        _owner_id: &'a str,
        identity: &'a crate::tasks::parent::subagent_task_projection::SubagentTaskIdentity,
    ) -> BoxFuture<
        'a,
        SessionResult<crate::tasks::parent::subagent_task_projection::SubagentTaskIdentity>,
    > {
        Box::pin(async move { Ok(identity.clone()) })
    }

    /// Routes a delivery to the descendants it addresses (`route-child-delivery.ts`).
    fn route_deliver_to_children<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        delivery: DeliverHookPayload,
        _receipt_evidence: &'a [crate::session::delivery_receipts::DeliveryReceiptEvidence],
        publication: SessionEventPublication,
    ) -> BoxFuture<'a, SessionResult<RoutedDelivery>> {
        publication.record_remainder_indices(
            delivery
                .payloads
                .iter()
                .enumerate()
                .map(|(payload_index, payload)| RoutedPayloadIndices {
                    payload_index,
                    response_indices: (0..payload.input_responses.as_ref().map_or(0, Vec::len))
                        .map(Some)
                        .collect(),
                })
                .collect(),
        );
        Box::pin(async move { Ok(RoutedDelivery::passthrough(delivery)) })
    }

    /// Cancels every descendant turn owned by this session (`cancel-descendant-turns-step.ts`).
    fn cancel_descendant_turns<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Clear requires error reporting rather than best-effort descendant cancellation.
    /// An older/custom runtime cannot assert success while it still owns native handles.
    fn cancel_descendant_turns_for_clear<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let handles =
                adam_harness::handles::store::get_agent_handle_store(session_state.session_state())
                    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
            if handles.is_some_and(|store| !store.handles.is_empty()) {
                return Err(crate::error::SessionError::message(
                    "This child runtime cannot verify clear cancellation.",
                ));
            }
            Ok(())
        })
    }

    /// Terminates every child session this session owns (`terminate-child-sessions-step.ts`).
    fn terminate_child_sessions<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Resolves the caller recorded on the run context at boot
    /// (`subagents/parent-notification.ts` `resolveInitialTurnCallerStep`).
    fn resolve_initial_turn_caller<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
    ) -> BoxFuture<'a, SessionResult<Option<TurnCaller>>> {
        Box::pin(async { Ok(None) })
    }

    /// Binds the caller of the turn about to run onto the durable context
    /// (`bindTurnCallerContextStep`).
    fn bind_turn_caller_context<'a>(
        &'a self,
        _caller: &'a TurnCaller,
        serialized_context: JsonObject,
    ) -> BoxFuture<'a, SessionResult<JsonObject>> {
        Box::pin(async move { Ok(serialized_context) })
    }

    /// Delivers a settled answer back to a delegating caller (`notifyTurnCallerStep`).
    fn notify_turn_caller<'a>(
        &'a self,
        _input: NotifyTurnCallerInput,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Reports a cancelled turn to a task caller (`notifyCancelledTaskCallerStep`).
    fn notify_cancelled_task_caller<'a>(
        &'a self,
        _caller: Option<TurnCaller>,
        _session_id: &'a str,
        _usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fires the session's own configured callback at the end of a task run
    /// (`subagents/callback-step.ts` `fireSessionCallbackStep`).
    fn fire_session_callback<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _output: adam_protocol::JsonValue,
        _is_error: bool,
        _usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Posts one task child's blocking transition (`input.requested`, `authorization.required`,
    /// `authorization.completed`) to its parent's session callback
    /// (`subagents/callback-step.ts` `fireTaskEventCallbackStep`). Only called for a session
    /// whose callback carries a `taskId`; see
    /// [`crate::task_event_callback::forward_task_event_to_session_callback`].
    fn fire_task_event_callback<'a>(
        &'a self,
        _callback: &'a adam_protocol::SessionCallback,
        _child_continuation_token: &'a str,
        _child_session_id: &'a str,
        _event: &'a adam_protocol::StreamEventBody,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Settles the delegating parent of a locally delegated task-mode child
    /// (`subagents/parent-notification.ts` `notifyDelegatedParentStep`).
    fn notify_delegated_parent<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _output: adam_protocol::JsonValue,
        _is_error: bool,
        _usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Proxies a child's input request onto the parent stream (`subagents/event-proxy-step.ts`).
    ///
    /// `answer_hook` marks a workflow tool body's own `ctx.ask()` request: a bare durable hook
    /// the run created for one answer, not a descendant session's inbox
    /// (`session-workflow-tool-run.ts`: `message.requestCoordinates === undefined ? {answerHook:
    /// {runId: message.from.runId}} : undefined`). Routing stamps it onto the recorded proxy
    /// entries so the eventual answer resumes that hook directly instead of a session inbox.
    fn proxy_subagent_input_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _payload: &'a SubagentInputRequestHookPayload,
        _answer_hook: Option<&'a AnswerHookRoute>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Proxies a child's authorization event onto the parent stream.
    fn proxy_subagent_authorization_event<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _payload: &'a SubagentAuthorizationEventHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Proxies current remote interaction facts after the subagent owner verifies its binding.
    fn proxy_subagent_interaction<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _payload: &'a adam_protocol::SubagentInteractionHookPayload,
        _answer_hook: Option<&'a AnswerHookRoute>,
        _parent_task_id: Option<&'a str>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Answers an owner-funded local child's top-up request (`crate::allowance_top_up`): grants
    /// from the claimed handle for the call when it addresses the requesting session. An
    /// implementation that funds children always answers that session. A session with no
    /// subagent tier funds no child, so the default is a no-op.
    fn answer_allowance_top_up<'a>(
        &'a self,
        _session_state: &'a DurableSessionState,
        _request: &'a AllowanceTopUpRequestHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Applies one `agent-invoke` / `agent-settled` request a workflow tool run addressed to its
    /// owning session (`execution/tools/subagent/task-agent-requests.ts` `applyTaskAgentRequest`,
    /// folded together with the not-admitted branch of
    /// `execution/session-workflow-tool-run.ts` `handleWorkflowToolRunRequest`).
    ///
    /// `admitted` is `true` when the session's own bookkeeping (`findBlockingWorkflowToolRun`)
    /// still shows this run as the blocking run for its call id; the session tier computes that
    /// before calling in, since it owns the session state the check reads. A root session never
    /// sees a message whose request is `agent-invoke` / `agent-settled` (nothing can dispatch an
    /// agent without this trait installed), so the default is a no-op.
    fn apply_workflow_agent_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _session_writable: &'a RunWritable,
        _message: &'a WorkflowToolRunRequestMessage,
        _admitted: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Applies one `agent-invoke` / `agent-settled` request a *background* task run delivered
    /// through the parent's session inbox as a task envelope (`route-child-delivery.ts`
    /// `payload.task.agentRequests` → `applyTaskAgentRequest` with `ownerId = taskId`).
    ///
    /// `turn_id` / `sequence` are the parent turn the task was started from (its recorded
    /// origin); the child's lineage is stamped with them.
    fn apply_task_agent_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _session_writable: &'a RunWritable,
        _delivery: &'a TaskAgentRequestDelivery,
        _turn_id: &'a str,
        _sequence: u64,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Emits one already-recorded task input request on the parent's stream
    /// (`emitRecordedTaskInputRequestStep`). The routes were committed by
    /// [`crate::tasks::parent::hitl_proxy_steps::record_task_input_request`], so the emission
    /// never records them again.
    fn emit_task_input_request<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _request: &'a adam_protocol::TaskInputRequestDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Accepts one authorization event a background task (or an agent it owns) delivered through
    /// the task envelope and re-emits it on the parent's stream
    /// (`acceptTaskAuthorizationEventStep` + `runProxySubagentEventStep`). Authorization is
    /// display-only: the callback completes against the child, so nothing is recorded.
    fn apply_task_authorization_event<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _delivery: &'a adam_protocol::TaskAuthorizationEventDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Cancels every child turn a background task still owns (`TaskExecutorCancel`, supplied to
    /// `cancelTaskOwnedWork`).
    fn cancel_task_owned_work<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _task_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Cancels every child turn a completed or cancelled workflow tool run (or background task)
    /// still claims (`execution/tools/subagent/task-cancel.ts` `cancelAgentInvocationOwnerStep`).
    /// Like eve's step, a failed cancellation is logged, never raised: the owner's outcome is
    /// accepted regardless.
    fn cancel_workflow_agent_owner<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _owner_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Releases any child lease a completed or cancelled workflow tool run still owns
    /// (`execution/tools/subagent/invoke-step.ts` `releaseAgentInvocationOwnerStep`), after
    /// [`ChildSessionRuntime::cancel_workflow_agent_owner`] cancelled its turns.
    fn release_workflow_agent_owner<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _owner_id: &'a str,
        _cancelled: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        Box::pin(async { Ok(SessionStateTransition::default()) })
    }

    /// Prepares a background completion without I/O. The cursor invokes the owned effect inside
    /// its durable step, including for raw runtimes. The subagent tier also hydrates the parent
    /// context and invokes authored hooks; a session-only host retains raw delivery.
    fn prepare_background_subagent_completed(
        &self,
        _serialized_context: &JsonObject,
        _session_state: &DurableSessionState,
        session_writable: &RunWritable,
        event: adam_protocol::StreamEventBody,
    ) -> BackgroundSubagentCompletion {
        let writable = session_writable.clone();
        Arc::new(move || {
            let (writable, event) = (writable.clone(), event.clone());
            Box::pin(async move {
                let stamped = adam_protocol::stamp_message_stream_event(event, None);
                writable
                    .write(adam_protocol::encode_message_stream_event(&stamped))
                    .await?;
                Ok(SessionStateTransition::default())
            })
        })
    }

    /// Task-result publication retains a native live-turn binding for start receipts only.
    /// Raw hosts have no authored hooks; hydrated runtimes preserve the supplied cancellation.
    fn prepare_task_call_result(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        session_writable: &RunWritable,
        event: adam_protocol::StreamEventBody,
        _cancellation: crate::session::event_sink::HookTurnCancellation,
    ) -> BackgroundSubagentCompletion {
        self.prepare_background_subagent_completed(
            serialized_context,
            session_state,
            session_writable,
            event,
        )
    }

    /// Source-bearing closures require an explicit native publication implementation.
    /// An embedder cannot silently turn a scoped request into a source-less closure.
    fn prepare_task_input_request_replaced(
        &self,
        _serialized_context: &JsonObject,
        _session_state: &DurableSessionState,
        _session_writable: &RunWritable,
        _event: adam_protocol::StreamEventBody,
        _input_source: String,
    ) -> BackgroundSubagentCompletion {
        Arc::new(|| {
            Box::pin(async {
                Err(crate::error::SessionError::message(
                    "Source-aware task input publication is unavailable.",
                ))
            })
        })
    }

    /// Dispatches the agent-delegation half of a coordination batch
    /// (`coordination-dispatch-step.ts`). Returns the results that settled synchronously.
    fn dispatch_agent_coordination<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _requests: &'a [adam_protocol::RuntimeActionRequest],
    ) -> BoxFuture<'a, SessionResult<(SessionStateTransition, Vec<RuntimeActionResult>)>> {
        Box::pin(async { Ok((SessionStateTransition::default(), Vec::new())) })
    }

    /// Whether an inbox `subagent-result` belongs to a handle this session is still waiting on
    /// (`subagents/handles/query.ts` `isInboxSubagentResultFromRunningHandle`).
    fn accepts_subagent_result(
        &self,
        _session_state: &DurableSessionState,
        _result: &RuntimeActionResult,
    ) -> bool {
        false
    }

    /// Whether the proxy payload addresses a handle this session is still running.
    fn accepts_proxy_payload(
        &self,
        _session_state: &DurableSessionState,
        _call_id: &str,
        _subagent_name: &str,
        _child_session_id: &str,
    ) -> bool {
        false
    }
}

/// The root-only implementation: every child-facing step is a no-op.
#[derive(Clone, Copy, Debug, Default)]
pub struct RootOnlyChildSessionRuntime;

impl ChildSessionRuntime for RootOnlyChildSessionRuntime {}

context_key!(
    transient
    /// The installed child-session runtime; absent on a deployment without `adam-subagents`.
    pub static CHILD_SESSION_RUNTIME_KEY: Arc<dyn ChildSessionRuntime> =
        "eve.internal.childSessionRuntime"
);

/// Reads the installed child-session runtime, falling back to the root-only implementation.
pub fn child_session_runtime(ctx: &ContextContainer) -> Arc<dyn ChildSessionRuntime> {
    use adam_context::ContextReaderExt;
    ctx.get(&CHILD_SESSION_RUNTIME_KEY)
        .cloned()
        .unwrap_or_else(process_child_session_runtime)
}

/// The process-wide child-session runtime (see [`default_child_session_runtime`]), falling back
/// to the root-only implementation. What [`child_session_runtime`] answers for any container
/// rehydrated from a serialized context, without having to deserialize one.
pub fn process_child_session_runtime() -> Arc<dyn ChildSessionRuntime> {
    default_child_session_runtime().unwrap_or_else(|| Arc::new(RootOnlyChildSessionRuntime))
}

/// The process-wide child-session runtime, used when the durable context carries none.
///
/// [`CHILD_SESSION_RUNTIME_KEY`] is transient: it never survives the JSON round trip a durable
/// step boundary performs, so a session rehydrated inside a worker would otherwise fall back to
/// [`RootOnlyChildSessionRuntime`] and silently stop serving its children. `adam-subagents`
/// registers its implementation here once at boot; the context key still wins when present, which
/// keeps tests able to install a different runtime per container.
static DEFAULT_CHILD_SESSION_RUNTIME: std::sync::RwLock<Option<Arc<dyn ChildSessionRuntime>>> =
    std::sync::RwLock::new(None);

/// Registers the process-wide default child-session runtime. Called once at boot.
pub fn set_default_child_session_runtime(runtime: Arc<dyn ChildSessionRuntime>) {
    *DEFAULT_CHILD_SESSION_RUNTIME
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(runtime);
}

/// Clears the process-wide default (tests).
pub fn clear_default_child_session_runtime() {
    *DEFAULT_CHILD_SESSION_RUNTIME
        .write()
        .unwrap_or_else(|error| error.into_inner()) = None;
}

/// The registered process-wide default, when one exists.
pub fn default_child_session_runtime() -> Option<Arc<dyn ChildSessionRuntime>> {
    DEFAULT_CHILD_SESSION_RUNTIME
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// Installs a child-session runtime on one context container.
pub fn set_child_session_runtime(
    ctx: &mut ContextContainer,
    runtime: Arc<dyn ChildSessionRuntime>,
) {
    ctx.set_virtual_context(&CHILD_SESSION_RUNTIME_KEY, runtime);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_unbound_publication_refuses_before_context_or_stream_effects() {
        let state = crate::durable_session_store::create_durable_session_state(
            &adam_harness::types::HarnessSession {
                session_id: "session-owner".into(),
                ..Default::default()
            },
        );
        let publication = SessionEventPublication::new(
            RunWritable::new(
                Arc::new(adam_workflow::MemoryStore::new()),
                state.session_id.clone(),
                None,
            ),
            &state,
            &JsonObject::new(),
        );
        let error = publication
            .publish(SessionEventPublicationInput {
                serialized_context: JsonObject::new(),
                session_state: state,
                events: vec![adam_protocol::StreamEventBody::SessionCompleted],
                turn_id: "turn_1".into(),
            })
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Session publication requires the owning routing step."
        );
    }

    #[tokio::test]
    async fn the_root_only_runtime_routes_nothing_to_children() {
        let runtime = RootOnlyChildSessionRuntime;
        let delivery = DeliverHookPayload::default();
        let state = crate::durable_session_store::create_durable_session_state(
            &adam_harness::types::HarnessSession::default(),
        );
        let routed = runtime
            .route_deliver_to_children(
                &JsonObject::new(),
                &state,
                delivery.clone(),
                &[],
                SessionEventPublication::new(
                    RunWritable::new(
                        Arc::new(adam_workflow::MemoryStore::new()),
                        state.session_id.clone(),
                        None,
                    ),
                    &state,
                    &JsonObject::new(),
                ),
            )
            .await
            .unwrap();
        assert_eq!(routed, RoutedDelivery::passthrough(delivery));
        assert!(!runtime.accepts_proxy_payload(&state, "c1", "child", "sess_2"));
    }

    #[tokio::test]
    async fn an_installed_runtime_is_read_back_from_the_context() {
        let mut ctx = ContextContainer::new();
        set_child_session_runtime(&mut ctx, Arc::new(RootOnlyChildSessionRuntime));
        let runtime = child_session_runtime(&ctx);
        assert!(
            runtime
                .resolve_initial_turn_caller(&JsonObject::new())
                .await
                .unwrap()
                .is_none()
        );
    }
}
