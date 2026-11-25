//! The child-session runtime as durable steps.
//!
//! eve runs every parent-side child operation as a `"use step"` function
//! (`cancelDescendantTurnsStep`, `terminateChildSessionsStep`, `runProxySubagentEventStep`,
//! `notifyTurnCallerStep`, the steps `applyTaskAgentRequest` / `routeDeliverToChildren` are made
//! of, ...). adam reaches those operations through [`ChildSessionRuntime`], whose methods do store
//! I/O (session-stream writes, hook lookups, `resume_hook`, starting and cancelling child runs).
//! Awaiting that I/O directly in the session's workflow body is unsound: the executor only polls
//! the body while it waits on durable operations, so a body future that already holds a store
//! resource (the SQLite writer permit, a pooled connection) and is then left unpolled deadlocks
//! against the executor's own journal writes. That was the rare nested hook-resume hang in
//! `agent-cancellation/generated-program-child-hitl` (the child's question proxied onto the
//! parent's stream and the `agent-settled` acknowledgement both ran in the body).
//!
//! [`StepChildSessionRuntime`] wraps the installed runtime so each I/O-performing method runs as
//! one journaled step on the executor's step task instead, and a replay returns the recorded
//! outcome rather than repeating the side effect. The session entry installs it once, so every
//! body-level caller goes through a step without knowing about it. Step boundaries follow eve's:
//! where eve splits an operation into several steps the trait splits it too
//! (`fireSessionCallback` + `notifyDelegatedParent`, `cancelAgentInvocationOwner` +
//! `releaseAgentInvocationOwner`), an agent request runs as the step its kind maps to
//! (`dispatchTaskAgentInvocation` / `settleTaskAgentInvocation`), and routing skips the boundary
//! when no descendant is waiting on an answer (`routeDeliverToChildren`'s
//! `hasProxyInputRequests` short-circuit).
//!
//! Errors are carried through the step's recorded output (not as a step failure) so a
//! [`SessionError`] reaches the caller with its variant intact and without the step retrying an
//! operation that previously failed fast.

use std::future::Future;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_harness::proxy_input_requests::AnswerHookRoute;
use adam_protocol::{
    AllowanceTopUpRequestHookPayload, DeliverHookPayload, JsonObject, JsonValue,
    RuntimeActionRequest, RuntimeActionResult, SubagentAuthorizationEventHookPayload,
    SubagentInputRequestHookPayload, TaskAgentRequestDelivery, TaskAuthorizationEventDelivery,
    TaskInputRequestDelivery, TokenUsage, TurnCaller, WorkflowToolAgentRequest,
    WorkflowToolRequest, WorkflowToolRunRequestMessage,
};
use adam_tasks::workflow_tool_runs::WorkflowToolRunAddress;
use adam_workflow::{RunWritable, StepError, WorkflowCtx};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::child_session_runtime::{
    ChildSessionRuntime, NotifyTurnCallerInput, RoutedDelivery, SessionStateTransition,
};
use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};

#[cfg(test)]
#[path = "child_session_steps_held_admission_tests.rs"]
mod held_admission_tests;

#[path = "child_session_steps_native.rs"]
mod native;

/// A [`ChildSessionRuntime`] whose I/O runs inside durable steps of one workflow run.
pub struct StepChildSessionRuntime {
    ctx: WorkflowCtx,
    inner: Arc<dyn ChildSessionRuntime>,
}

impl StepChildSessionRuntime {
    /// Wraps `inner` so its methods run as steps of the run `ctx` belongs to. Only the workflow
    /// body may call the result; a step body must use `inner` directly.
    pub fn new(ctx: WorkflowCtx, inner: Arc<dyn ChildSessionRuntime>) -> Arc<Self> {
        Arc::new(Self { ctx, inner })
    }

    /// Runs `op` against the inner runtime as the step `name`, journaling `input`.
    async fn step<T, F, Fut>(&self, name: &str, input: JsonValue, op: F) -> SessionResult<T>
    where
        T: Serialize + DeserializeOwned,
        F: Fn(Arc<dyn ChildSessionRuntime>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SessionResult<T>> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let op = Arc::new(op);
        let recorded = self
            .ctx
            .step(name, input, move |_step, _input| {
                let inner = Arc::clone(&inner);
                let op = Arc::clone(&op);
                async move {
                    let envelope = match op(inner).await {
                        Ok(value) => serde_json::json!({
                            "ok": serde_json::to_value(value)
                                .map_err(|error| StepError::fatal(error.to_string()))?,
                        }),
                        Err(error) => serde_json::json!({ "error": encode_error(&error) }),
                    };
                    Ok(envelope)
                }
            })
            .await?;
        decode_envelope(recorded)
    }

    /// The same journal operation/envelope, with a native recorder only for actual parent
    /// prompt publication. The inner runtime builds its existing sink inside this scope.
    async fn publication_step<F, Fut>(
        &self,
        name: &str,
        input: JsonValue,
        original: Arc<DurableSessionState>,
        modern: bool,
        op: F,
    ) -> SessionResult<SessionStateTransition>
    where
        F: Fn(Arc<dyn ChildSessionRuntime>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SessionResult<SessionStateTransition>> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let op = Arc::new(op);
        let original_input = input.clone();
        let parent_snapshot = original.clone();
        let recorded = self.ctx.step(name, input, move |step, _input| {
            let (inner, op, original) = (inner.clone(), op.clone(), original.clone());
            async move {
                if modern && step.step_name == "acceptTaskAuthorizationEvent" {
                    let delivery:TaskAuthorizationEventDelivery=serde_json::from_value(_input["delivery"].clone()).map_err(|e|StepError::fatal(e.to_string()))?;
                    if !crate::session::task_interactions::allows_answer(&step,&delivery).await.map_err(|e|StepError::fatal(e.to_string()))? || !crate::session::task_authorizations::allows(&step,&delivery).await.map_err(|e|StepError::fatal(e.to_string()))? {
                        return Ok(serde_json::json!({"ok":SessionStateTransition::default(),"relayAdmission":null,"nativeStepId":step.step_id,"nativeTaskResolutionRefused":true}));
                    }
                }
                let recorder = crate::session::held_request_admission::HeldRequestAdmission::new(original.session_id.clone(), &step);
                let _guard = recorder.guard();
                let result = recorder.scope(op(inner)).await.and_then(|transition| recorder.fold_transition(transition));
                Ok(match result {
                    Ok(value) => {
                        let admission = recorder.relay_admission(&original, &value).map_err(|error| StepError::fatal(error.to_string()))?;
                        serde_json::json!({"ok":serde_json::to_value(value).map_err(|e| StepError::fatal(e.to_string()))?,"relayAdmission":admission,"nativeStepId":step.step_id})
                    },
                    Err(error) => serde_json::json!({"error":encode_error(&error)}),
                })
            }
        }).await?;
        if modern
            && recorded
                .get("relayAdmission")
                .is_some_and(|value| !value.is_null())
        {
            let (input, admission) = crate::session::task_interactions::observe_questions(
                &self.ctx,
                &original_input,
                &recorded,
            )
            .await?;
            crate::session::delivery_settlement::publish_relay_admission(
                &self.ctx, &input, &admission,
            )
            .await?;
        }
        if modern && name == "acceptTaskAuthorizationEvent" && recorded.get("ok").is_some() {
            crate::session::task_interactions::publish_answer(
                &self.ctx,
                &original_input,
                &recorded,
            )
            .await?;
            crate::session::task_authorizations::publish(&self.ctx, &original_input, &recorded)
                .await?;
        }
        if modern && name == "runProxySubagentEvent" && recorded.get("ok").is_some() {
            crate::session::nested_question_answers::publish(
                &self.ctx,
                &parent_snapshot,
                &original_input,
                &recorded,
            )
            .await?;
            crate::session::workflow_authorizations::publish(&self.ctx, &original_input, &recorded)
                .await?;
        }
        decode_envelope(recorded)
    }
}

pub(crate) fn encode_error(error: &SessionError) -> JsonValue {
    match error {
        SessionError::HookConflict {
            token,
            conflicting_run_id,
        } => serde_json::json!({
            "kind": "hook-conflict",
            "token": token,
            "conflictingRunId": conflicting_run_id,
        }),
        SessionError::HookNotFound(token) => {
            serde_json::json!({ "kind": "hook-not-found", "token": token })
        }
        SessionError::TurnCancelled => serde_json::json!({ "kind": "turn-cancelled" }),
        SessionError::UnsupportedCheckpoint => {
            serde_json::json!({ "kind": "unsupported-checkpoint" })
        }
        other => serde_json::json!({ "kind": "message", "message": other.to_string() }),
    }
}

fn decode_error(value: &JsonValue) -> SessionError {
    let text = |key: &str| {
        value
            .get(key)
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string()
    };
    match value.get("kind").and_then(JsonValue::as_str) {
        Some("hook-conflict") => SessionError::HookConflict {
            token: text("token"),
            conflicting_run_id: text("conflictingRunId"),
        },
        Some("hook-not-found") => SessionError::HookNotFound(text("token")),
        Some("turn-cancelled") => SessionError::TurnCancelled,
        Some("unsupported-checkpoint") => SessionError::UnsupportedCheckpoint,
        _ => SessionError::message(text("message")),
    }
}

/// The address of every blocking workflow tool run the cancelled turn waits on. An
/// unreadable session reads as none, as eve's step logs and skips.
fn blocking_workflow_tool_runs_to_cancel(
    session_state: &DurableSessionState,
) -> Vec<WorkflowToolRunAddress> {
    let Ok(session) = crate::durable_session_store::read_durable_session(session_state) else {
        return Vec::new();
    };
    let turn_id =
        adam_harness::coordination::get_pending_coordination_batch(session.state.as_ref())
            .map(|batch| batch.event.turn_id)
            .or_else(|| {
                session_state
                    .emission_state
                    .turn_id
                    .is_empty()
                    .then(|| {
                        adam_tasks::workflow_tool_runs::get_unique_blocking_workflow_turn(
                            session.state.as_ref(),
                        )
                        .ok()
                        .flatten()
                    })
                    .flatten()
            })
            .unwrap_or_else(|| session_state.emission_state.turn_id.clone());
    adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs(
        session.state.as_ref(),
        Some(&turn_id),
    )
    .unwrap_or_default()
    .into_iter()
    .map(|run| run.address)
    .collect()
}

pub(crate) fn decode_envelope<T: DeserializeOwned>(recorded: JsonValue) -> SessionResult<T> {
    if let Some(error) = recorded.get("error") {
        return Err(decode_error(error));
    }
    let value = recorded.get("ok").cloned().unwrap_or(JsonValue::Null);
    Ok(serde_json::from_value(value)?)
}

/// The step an agent request runs as: `applyTaskAgentRequest` dispatches `agent-invoke` through
/// `dispatchTaskAgentInvocationStep` and settles `agent-settled` through
/// `settleTaskAgentInvocationStep` (`execution/tools/subagent/{task-agent-requests,invoke-step}.ts`).
fn agent_request_step_name(request: &WorkflowToolAgentRequest) -> &'static str {
    match request {
        WorkflowToolAgentRequest::AgentInvoke { .. } => "dispatchTaskAgentInvocation",
        WorkflowToolAgentRequest::AgentSettled { .. } => "settleTaskAgentInvocation",
    }
}

fn to_json<T: Serialize>(value: &T) -> JsonValue {
    serde_json::to_value(value).unwrap_or(JsonValue::Null)
}

impl ChildSessionRuntime for StepChildSessionRuntime {
    fn route_deliver_to_children<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        delivery: DeliverHookPayload,
        receipt_evidence: &'a [crate::session::delivery_receipts::DeliveryReceiptEvidence],
        publication: crate::child_session_runtime::SessionEventPublication,
    ) -> BoxFuture<'a, SessionResult<RoutedDelivery>> {
        // `routeDeliverToChildren` short-circuits via `hasProxyInputRequests` so the common
        // no-active-descendant path skips a durable step boundary: nothing in the delivery can be
        // addressed to a child.
        if !session_state.has_proxy_input_requests {
            publication.record_remainder_indices(
                delivery
                    .payloads
                    .iter()
                    .enumerate()
                    .map(|(payload_index, payload)| {
                        crate::child_session_runtime::RoutedPayloadIndices {
                            payload_index,
                            response_indices: (0..payload
                                .input_responses
                                .as_ref()
                                .map_or(0, Vec::len))
                                .map(Some)
                                .collect(),
                        }
                    })
                    .collect(),
            );
            return Box::pin(async move { Ok(RoutedDelivery::passthrough(delivery)) });
        }
        let (context, state) = (serialized_context.clone(), session_state.clone());
        // These data-only sidecars are rebuilt from the actual committed inbox events.
        // Keep the established step name/input projection and invocation order unchanged.
        let receipt_evidence = receipt_evidence.to_vec();
        let input = serde_json::json!({ "delivery": to_json(&delivery) });
        let source_input = input.clone();
        let inner = self.inner.clone();
        let ctx = self.ctx.clone();
        Box::pin(async move {
            let return_publication = publication.clone();
            let output = ctx
                .step("routeProxiedDeliver", input, move |step, _| {
                    let (inner, context, state, delivery, receipt_evidence, publication) = (
                        inner.clone(),
                        context.clone(),
                        state.clone(),
                        delivery.clone(),
                        receipt_evidence.clone(),
                        publication.bind(step.clone()),
                    );
                    let step_id = step.step_id.clone();
                    async move {
                        let index_publication=publication.clone();
                        Ok(
                            match inner
                                .route_deliver_to_children(
                                    &context,
                                    &state,
                                    delivery,
                                    &receipt_evidence,
                                    publication,
                                )
                                .await
                            {
                                Ok(value) => serde_json::json!({"ok": serde_json::to_value(value)
                            .map_err(|error| StepError::fatal(error.to_string()))?,"sourceIndices":index_publication.remainder_indices(),"relayRouting":index_publication.relay_routing(),"nativeStepId":step_id}),
                                Err(error) => serde_json::json!({"error": encode_error(&error)}),
                            },
                        )
                    }
                })
                .await?;
            if let Some(indices) = output
                .get("sourceIndices")
                .filter(|indices| !indices.is_null())
            {
                return_publication
                    .record_remainder_indices(serde_json::from_value(indices.clone())?);
            }
            if let Some(routing) = output.get("relayRouting").filter(|value| !value.is_null()) {
                return_publication.restore_relay_routing(serde_json::from_value(routing.clone())?);
            }
            // The next Session-owned operation verifies this exact native source before publication.
            return_publication.record_completed_relay_source(
                crate::child_session_runtime::CompletedRelaySource {
                    step_id: output
                        .get("nativeStepId")
                        .and_then(JsonValue::as_str)
                        .map(str::to_owned),
                    input: source_input,
                    output: output.clone(),
                },
            );
            decode_envelope(output)
        })
    }

    fn cancel_descendant_turns<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        // `cancelDescendantTurnsStep` also cancels every workflow tool run the cancelled turn is
        // waiting on (`getBlockingWorkflowToolRuns` of the pending batch's turn, else the
        // emission turn), in the same step as the delegated children.
        let runs = blocking_workflow_tool_runs_to_cancel(session_state);
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let recorded = self
                .ctx
                .step(
                    "cancelDescendantTurns",
                    JsonValue::Null,
                    move |step, _input| {
                        let (inner, context, state, runs) = (
                            Arc::clone(&inner),
                            context.clone(),
                            state.clone(),
                            runs.clone(),
                        );
                        async move {
                            let runtime = crate::tools::workflow::cancel::EngineCancelRuntime(
                                step.engine.clone(),
                            );
                            let cancel_runs = futures::future::join_all(runs.iter().map(|run| {
                                crate::tools::workflow::cancel::cancel_workflow_tool_run(
                                    &runtime,
                                    run,
                                    "The turn that called the tool was cancelled.",
                                )
                            }));
                            let (_, result) = futures::join!(
                                cancel_runs,
                                inner.cancel_descendant_turns(&context, &state)
                            );
                            Ok(match result {
                                Ok(()) => serde_json::json!({ "ok": null }),
                                Err(error) => serde_json::json!({ "error": encode_error(&error) }),
                            })
                        }
                    },
                )
                .await?;
            decode_envelope(recorded)
        })
    }

    fn cancel_descendant_turns_for_clear<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let inner = self.inner.clone();
        let failure = Arc::new(std::sync::Mutex::new(None));
        let native_failure = failure.clone();
        Box::pin(async move {
            let recorded = self
                .ctx
                .step(
                    "cancelDescendantTurnsForClear",
                    serde_json::json!({"context":context,"session":state}),
                    move |_, _| {
                        let (inner, context, state, native_failure) = (
                            inner.clone(),
                            context.clone(),
                            state.clone(),
                            native_failure.clone(),
                        );
                        async move {
                            Ok(
                                match inner
                                    .cancel_descendant_turns_for_clear(&context, &state)
                                    .await
                                {
                                    Ok(()) => serde_json::json!({"ok":null}),
                                    Err(error) => {
                                        let encoded = encode_error(&error);
                                        *native_failure
                                            .lock()
                                            .expect("native clear failure mutex") = Some(error);
                                        serde_json::json!({"error":encoded})
                                    }
                                },
                            )
                        }
                    },
                )
                .await?;
            if let Some(error) = failure.lock().expect("native clear failure mutex").take() {
                return Err(error);
            }
            decode_envelope(recorded)
        })
    }

    fn terminate_child_sessions<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        Box::pin(
            self.step("terminateChildSessions", JsonValue::Null, move |inner| {
                let (context, state) = (context.clone(), state.clone());
                async move { inner.terminate_child_sessions(&context, &state).await }
            }),
        )
    }

    fn resolve_initial_turn_caller<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
    ) -> BoxFuture<'a, SessionResult<Option<TurnCaller>>> {
        let context = serialized_context.clone();
        Box::pin(
            self.step("resolveInitialTurnCaller", JsonValue::Null, move |inner| {
                let context = context.clone();
                async move { inner.resolve_initial_turn_caller(&context).await }
            }),
        )
    }

    fn bind_turn_caller_context<'a>(
        &'a self,
        caller: &'a TurnCaller,
        serialized_context: JsonObject,
    ) -> BoxFuture<'a, SessionResult<JsonObject>> {
        let owned_caller = caller.clone();
        let input = serde_json::json!({ "caller": to_json(caller) });
        Box::pin(self.step("bindTurnCallerContext", input, move |inner| {
            let (caller, context) = (owned_caller.clone(), serialized_context.clone());
            async move { inner.bind_turn_caller_context(&caller, context).await }
        }))
    }

    fn notify_turn_caller<'a>(
        &'a self,
        input: NotifyTurnCallerInput,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let journal = serde_json::json!({
            "caller": to_json(&input.caller),
            "sessionId": input.session_id,
        });
        Box::pin(
            self.notification_step("notifyTurnCaller", journal, move |inner| {
                let input = input.clone();
                async move { inner.notify_turn_caller(input).await }
            }),
        )
    }

    fn notify_cancelled_task_caller<'a>(
        &'a self,
        caller: Option<TurnCaller>,
        session_id: &'a str,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let session_id = session_id.to_string();
        let input = serde_json::json!({ "caller": to_json(&caller), "sessionId": session_id });
        Box::pin(
            self.notification_step("notifyCancelledTaskCaller", input, move |inner| {
                let (caller, session_id, usage) =
                    (caller.clone(), session_id.clone(), usage.clone());
                async move {
                    inner
                        .notify_cancelled_task_caller(caller, &session_id, usage)
                        .await
                }
            }),
        )
    }

    fn fire_session_callback<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        output: JsonValue,
        is_error: bool,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let context = serialized_context.clone();
        let input = serde_json::json!({ "output": output, "isError": is_error });
        Box::pin(self.step("fireSessionCallback", input, move |inner| {
            let (context, output, usage) = (context.clone(), output.clone(), usage.clone());
            async move {
                inner
                    .fire_session_callback(&context, output, is_error, usage)
                    .await
            }
        }))
    }

    fn notify_delegated_parent<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        output: JsonValue,
        is_error: bool,
        usage: Option<TokenUsage>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let context = serialized_context.clone();
        let input = serde_json::json!({ "output": output, "isError": is_error });
        Box::pin(self.step("notifyDelegatedParent", input, move |inner| {
            let (context, output, usage) = (context.clone(), output.clone(), usage.clone());
            async move {
                inner
                    .notify_delegated_parent(&context, output, is_error, usage)
                    .await
            }
        }))
    }

    fn proxy_subagent_input_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a SubagentInputRequestHookPayload,
        answer_hook: Option<&'a AnswerHookRoute>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let (payload, answer_hook) = (payload.clone(), answer_hook.cloned());
        let input = serde_json::json!({
            "answerHook": to_json(&answer_hook),
            "hookPayload": to_json(&payload),
        });
        Box::pin(self.publication_step(
            "runProxySubagentEvent",
            input,
            Arc::new(state.clone()),
            crate::session::delivery_publication::enabled(serialized_context),
            move |inner| {
                let (context, state) = (context.clone(), state.clone());
                let (payload, answer_hook) = (payload.clone(), answer_hook.clone());
                async move {
                    inner
                        .proxy_subagent_input_request(
                            &context,
                            &state,
                            &payload,
                            answer_hook.as_ref(),
                        )
                        .await
                }
            },
        ))
    }

    fn proxy_subagent_authorization_event<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a SubagentAuthorizationEventHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (context, state, payload) = (
            serialized_context.clone(),
            session_state.clone(),
            payload.clone(),
        );
        let input = serde_json::json!({ "hookPayload": to_json(&payload) });
        Box::pin(self.publication_step(
            "runProxySubagentEvent",
            input,
            Arc::new(state.clone()),
            crate::session::delivery_publication::enabled(serialized_context),
            move |inner| {
                let (context, state, payload) = (context.clone(), state.clone(), payload.clone());
                async move {
                    inner
                        .proxy_subagent_authorization_event(&context, &state, &payload)
                        .await
                }
            },
        ))
    }

    fn proxy_subagent_interaction<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        payload: &'a adam_protocol::SubagentInteractionHookPayload,
        answer_hook: Option<&'a AnswerHookRoute>,
        parent_task_id: Option<&'a str>,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (context, state, payload, answer_hook) = (
            serialized_context.clone(),
            session_state.clone(),
            payload.clone(),
            answer_hook.cloned(),
        );
        let parent_task_id = parent_task_id.map(str::to_owned);
        let input = serde_json::json!({ "hookPayload": to_json(&payload), "answerHook": to_json(&answer_hook), "parentTaskId": parent_task_id });
        Box::pin(self.publication_step(
            "runProxyRemoteInteraction",
            input,
            Arc::new(state.clone()),
            crate::session::delivery_publication::enabled(serialized_context),
            move |inner| {
                let (context, state, payload, answer_hook) = (
                    context.clone(),
                    state.clone(),
                    payload.clone(),
                    answer_hook.clone(),
                );
                let parent_task_id = parent_task_id.clone();
                async move {
                    inner
                        .proxy_subagent_interaction(
                            &context,
                            &state,
                            &payload,
                            answer_hook.as_ref(),
                            parent_task_id.as_deref(),
                        )
                        .await
                }
            },
        ))
    }

    fn answer_allowance_top_up<'a>(
        &'a self,
        session_state: &'a DurableSessionState,
        request: &'a AllowanceTopUpRequestHookPayload,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (state, request) = (session_state.clone(), request.clone());
        let input = serde_json::json!({ "request": to_json(&request) });
        Box::pin(self.step("answerAllowanceTopUp", input, move |inner| {
            let (state, request) = (state.clone(), request.clone());
            async move { inner.answer_allowance_top_up(&state, &request).await }
        }))
    }

    fn apply_workflow_agent_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        session_writable: &'a RunWritable,
        message: &'a WorkflowToolRunRequestMessage,
        admitted: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let (writable, message) = (session_writable.clone(), message.clone());
        let input = serde_json::json!({ "message": to_json(&message), "admitted": admitted });
        let name = match &message.request {
            WorkflowToolRequest::Agent(request) => agent_request_step_name(request),
            _ => "applyTaskAgentRequest",
        };
        Box::pin(self.workflow_agent_step(name, input, move |inner| {
            let (context, state) = (context.clone(), state.clone());
            let (writable, message) = (writable.clone(), message.clone());
            async move {
                inner
                    .apply_workflow_agent_request(&context, &state, &writable, &message, admitted)
                    .await
            }
        }))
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
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let (writable, delivery) = (session_writable.clone(), delivery.clone());
        let turn_id = turn_id.to_string();
        let input = serde_json::json!({
            "delivery": to_json(&delivery),
            "turnId": turn_id,
            "sequence": sequence,
        });
        let name = agent_request_step_name(&delivery.request);
        Box::pin(self.step(name, input, move |inner| {
            let (context, state) = (context.clone(), state.clone());
            let (writable, delivery, turn_id) =
                (writable.clone(), delivery.clone(), turn_id.clone());
            async move {
                inner
                    .apply_task_agent_request(
                        &context, &state, &writable, &delivery, &turn_id, sequence,
                    )
                    .await
            }
        }))
    }

    fn emit_task_input_request<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        request: &'a TaskInputRequestDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (context, state, request) = (
            serialized_context.clone(),
            session_state.clone(),
            request.clone(),
        );
        let input = serde_json::json!({ "request": to_json(&request) });
        Box::pin(self.publication_step(
            "emitRecordedTaskInputRequest",
            input,
            Arc::new(state.clone()),
            crate::session::delivery_publication::enabled(serialized_context),
            move |inner| {
                let (context, state, request) = (context.clone(), state.clone(), request.clone());
                async move {
                    inner
                        .emit_task_input_request(&context, &state, &request)
                        .await
                }
            },
        ))
    }

    fn apply_task_authorization_event<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        delivery: &'a TaskAuthorizationEventDelivery,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (context, state, delivery) = (
            serialized_context.clone(),
            session_state.clone(),
            delivery.clone(),
        );
        let input = serde_json::json!({ "delivery": to_json(&delivery) });
        Box::pin(self.publication_step(
            "acceptTaskAuthorizationEvent",
            input,
            Arc::new(state.clone()),
            crate::session::delivery_publication::enabled(serialized_context),
            move |inner| {
                let (context, state, delivery) = (context.clone(), state.clone(), delivery.clone());
                async move {
                    inner
                        .apply_task_authorization_event(&context, &state, &delivery)
                        .await
                }
            },
        ))
    }

    fn cancel_task_owned_work<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        task_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let task_id = task_id.to_string();
        let input = serde_json::json!({ "taskId": task_id });
        Box::pin(self.step("cancelTaskOwnedWork", input, move |inner| {
            let (context, state, task_id) = (context.clone(), state.clone(), task_id.clone());
            async move {
                inner
                    .cancel_task_owned_work(&context, &state, &task_id)
                    .await
            }
        }))
    }

    fn cancel_workflow_agent_owner<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        owner_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let owner_id = owner_id.to_string();
        let input = serde_json::json!({ "ownerId": owner_id });
        Box::pin(
            self.step("cancelAgentInvocationOwner", input, move |inner| {
                let (context, state, owner_id) = (context.clone(), state.clone(), owner_id.clone());
                async move {
                    inner
                        .cancel_workflow_agent_owner(&context, &state, &owner_id)
                        .await
                }
            }),
        )
    }

    fn release_workflow_agent_owner<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        owner_id: &'a str,
        cancelled: bool,
    ) -> BoxFuture<'a, SessionResult<SessionStateTransition>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let owner_id = owner_id.to_string();
        let input = serde_json::json!({ "ownerId": owner_id, "cancelled": cancelled });
        Box::pin(
            self.step("releaseAgentInvocationOwner", input, move |inner| {
                let (context, state, owner_id) = (context.clone(), state.clone(), owner_id.clone());
                async move {
                    inner
                        .release_workflow_agent_owner(&context, &state, &owner_id, cancelled)
                        .await
                }
            }),
        )
    }

    fn prepare_background_subagent_completed(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        session_writable: &RunWritable,
        event: adam_protocol::StreamEventBody,
    ) -> crate::child_session_runtime::BackgroundSubagentCompletion {
        // The cursor owns this operation's one durable boundary, even when this wrapper is
        // absent. Preparing it must not register a second journal operation or perform I/O.
        self.inner.prepare_background_subagent_completed(
            serialized_context,
            session_state,
            session_writable,
            event,
        )
    }

    fn prepare_task_call_result(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        session_writable: &RunWritable,
        event: adam_protocol::StreamEventBody,
        cancellation: crate::session::event_sink::HookTurnCancellation,
    ) -> crate::child_session_runtime::BackgroundSubagentCompletion {
        self.inner.prepare_task_call_result(
            serialized_context,
            session_state,
            session_writable,
            event,
            cancellation,
        )
    }

    fn prepare_task_input_request_replaced(
        &self,
        serialized_context: &JsonObject,
        session_state: &DurableSessionState,
        session_writable: &RunWritable,
        event: adam_protocol::StreamEventBody,
        input_source: String,
    ) -> crate::child_session_runtime::BackgroundSubagentCompletion {
        self.inner.prepare_task_input_request_replaced(
            serialized_context,
            session_state,
            session_writable,
            event,
            input_source,
        )
    }

    fn dispatch_agent_coordination<'a>(
        &'a self,
        serialized_context: &'a JsonObject,
        session_state: &'a DurableSessionState,
        requests: &'a [RuntimeActionRequest],
    ) -> BoxFuture<'a, SessionResult<(SessionStateTransition, Vec<RuntimeActionResult>)>> {
        let (context, state) = (serialized_context.clone(), session_state.clone());
        let requests = requests.to_vec();
        let input = serde_json::json!({ "requests": to_json(&requests) });
        Box::pin(self.step("dispatchAgentCoordination", input, move |inner| {
            let (context, state, requests) = (context.clone(), state.clone(), requests.clone());
            async move {
                inner
                    .dispatch_agent_coordination(&context, &state, &requests)
                    .await
            }
        }))
    }

    fn accepts_subagent_result(
        &self,
        session_state: &DurableSessionState,
        result: &RuntimeActionResult,
    ) -> bool {
        self.inner.accepts_subagent_result(session_state, result)
    }

    fn accepts_proxy_payload(
        &self,
        session_state: &DurableSessionState,
        call_id: &str,
        subagent_name: &str,
        child_session_id: &str,
    ) -> bool {
        self.inner
            .accepts_proxy_payload(session_state, call_id, subagent_name, child_session_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(error: SessionError) -> SessionError {
        decode_envelope::<()>(serde_json::json!({ "error": encode_error(&error) }))
            .expect_err("an error envelope decodes to an error")
    }

    #[test]
    fn a_recorded_error_keeps_its_session_error_variant() {
        assert!(matches!(
            round_trip(SessionError::TurnCancelled),
            SessionError::TurnCancelled
        ));
        assert!(matches!(
            round_trip(SessionError::HookNotFound("t".into())),
            SessionError::HookNotFound(token) if token == "t"
        ));
        assert!(matches!(
            round_trip(SessionError::HookConflict {
                token: "t".into(),
                conflicting_run_id: "wrun_1".into(),
            }),
            SessionError::HookConflict { token, conflicting_run_id }
                if token == "t" && conflicting_run_id == "wrun_1"
        ));
        assert!(matches!(
            round_trip(SessionError::UnsupportedCheckpoint),
            SessionError::UnsupportedCheckpoint
        ));
        assert_eq!(
            round_trip(SessionError::message("boom")).to_string(),
            "boom"
        );
    }

    #[test]
    fn a_recorded_value_decodes_to_the_step_output() {
        let transition = SessionStateTransition {
            serialized_context: Some(JsonObject::new()),
            session_state: None,
        };
        let recorded = serde_json::json!({ "ok": serde_json::to_value(&transition).unwrap() });
        let decoded: SessionStateTransition = decode_envelope(recorded).unwrap();
        assert_eq!(decoded, transition);
        let routed = RoutedDelivery::passthrough(DeliverHookPayload::default());
        let recorded = serde_json::json!({ "ok": serde_json::to_value(&routed).unwrap() });
        let decoded: RoutedDelivery = decode_envelope(recorded).unwrap();
        assert_eq!(decoded, routed);
    }

    struct ReopenRouting {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        retained:
            Arc<std::sync::Mutex<Option<crate::child_session_runtime::SessionEventPublication>>>,
        refuse: bool,
    }

    impl ChildSessionRuntime for ReopenRouting {
        fn route_deliver_to_children<'a>(
            &'a self,
            _: &'a JsonObject,
            _: &'a DurableSessionState,
            delivery: DeliverHookPayload,
            _: &'a [crate::session::delivery_receipts::DeliveryReceiptEvidence],
            publication: crate::child_session_runtime::SessionEventPublication,
        ) -> BoxFuture<'a, SessionResult<RoutedDelivery>> {
            Box::pin(async move {
                assert!(
                    !self.refuse,
                    "a completed old route must not execute the upgraded producer"
                );
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                *self.retained.lock().unwrap() = Some(publication);
                Ok(RoutedDelivery::passthrough(delivery))
            })
        }
    }

    fn reopen_registry(
        calls: Arc<std::sync::atomic::AtomicUsize>,
        retained: Arc<
            std::sync::Mutex<Option<crate::child_session_runtime::SessionEventPublication>>,
        >,
        upgraded: bool,
    ) -> adam_workflow::WorkflowRegistry {
        let registry = adam_workflow::WorkflowRegistry::new();
        registry.register_fn("workflow//test//routeUpgrade", move |ctx, _| {
            let (calls, retained) = (calls.clone(), retained.clone());
            Box::pin(async move {
                let mut state = crate::durable_session_store::create_durable_session_state(
                    &adam_harness::types::HarnessSession {
                        session_id: ctx.run_id(),
                        ..Default::default()
                    },
                );
                state.has_proxy_input_requests = true;
                let children = StepChildSessionRuntime::new(
                    ctx.clone(),
                    Arc::new(ReopenRouting {
                        calls,
                        retained,
                        refuse: upgraded,
                    }),
                );
                let routed = children
                    .route_deliver_to_children(
                        &JsonObject::new(),
                        &state,
                        DeliverHookPayload::default(),
                        &[],
                        crate::child_session_runtime::SessionEventPublication::new(
                            ctx.writable(None),
                            &state,
                            &JsonObject::new(),
                        ),
                    )
                    .await
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                assert!(matches!(routed, RoutedDelivery::Remainder { .. }));
                let gate = ctx.create_hook(adam_workflow::HookOptions {
                    token: Some("route-upgrade-gate".into()),
                    ..Default::default()
                });
                gate.get_conflict().await?;
                gate.next().await?;
                Ok(serde_json::json!({"upgradedBody": upgraded}))
            })
        });
        registry
    }

    /// This is a journal/fence control, not a substitute for the actual authored-hook journey.
    #[tokio::test]
    async fn completed_route_adopts_on_fresh_engine_and_retained_publisher_is_fenced() {
        use adam_workflow::{Engine, EngineConfig, ExecutionOutcome, RunStatus, SqliteStore};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("route-upgrade.sqlite");
        let calls = Arc::new(AtomicUsize::new(0));
        let retained = Arc::new(std::sync::Mutex::new(None));
        let config = || EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("route-upgrade")
        };
        let first = Engine::new(
            Arc::new(SqliteStore::open(&path).await.unwrap()),
            reopen_registry(calls.clone(), retained.clone(), false),
            config(),
        );
        let run = first
            .start(
                "workflow//test//routeUpgrade",
                serde_json::json!(null),
                Default::default(),
            )
            .await
            .unwrap();
        let id = run.run_id().to_string();
        assert_eq!(
            first.execute_once(&id).await.unwrap(),
            ExecutionOutcome::Parked { wake_at: None }
        );
        assert_eq!(
            run.status().await.unwrap(),
            RunStatus::Running,
            "history must be genuinely unfinished before producer upgrade"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let old = retained.lock().unwrap().take().unwrap();
        let state = crate::durable_session_store::create_durable_session_state(
            &adam_harness::types::HarnessSession {
                session_id: id.clone(),
                ..Default::default()
            },
        );
        let error = old
            .publish(crate::child_session_runtime::SessionEventPublicationInput {
                serialized_context: JsonObject::new(),
                turn_id: state.emission_state.turn_id.clone(),
                session_state: state,
                events: Vec::new(),
            })
            .await
            .unwrap_err();
        assert!(
            error.is_execution_ownership_lost(),
            "old step must be fenced before context/hook effects: {error}"
        );
        drop(old);
        drop(run);
        drop(first);

        let next = Engine::new(
            Arc::new(SqliteStore::open(&path).await.unwrap()),
            reopen_registry(calls.clone(), retained, true),
            config(),
        );
        next.resume_hook("route-upgrade-gate", serde_json::json!({"continue": true}))
            .await
            .unwrap();
        assert_eq!(
            next.execute_once(&id).await.unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Completed)
        );
        assert_eq!(
            next.get_run(&id).return_value().await.unwrap(),
            serde_json::json!({"upgradedBody": true}),
            "new registered body must adopt old completed route, not retain the old closure"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "no backfill or resend from the completed route"
        );
    }
}
