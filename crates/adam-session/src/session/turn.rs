//! Executing conversational turns inside the owning session workflow
//! (`execution/session/turn.ts`).
//!
//! `SessionExecution` runs `turn_step` in a loop, services the inbox at committed boundaries,
//! coordinates waits on dispatched work, and settles locally. There is no child run and no
//! transport protocol: the turn happens inside the session's own durable run.

use std::collections::BTreeSet;
use std::sync::Arc;

use adam_context::key_names::{CHANNEL_CONTEXT_KEY_NAME, SESSION_CALLBACK_CONTEXT_KEY_NAME};
use adam_definitions::context::CancelToken;
use adam_harness::active_turn_id::active_turn_id;
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{
    JsonValue, RuntimeActionResult, SessionAuthContext, SessionCapabilities, WorkflowToolRunOwner,
};
use adam_tasks::workflow_tool_runs::is_inbox_tool_result_from_recorded_workflow_tool_run;
use adam_workflow::WorkflowCtx;
use parking_lot::Mutex;

use adam_harness::session_limit_enforcement::{
    ALLOWANCE_TOP_UP_STATE_KEY, AllowanceTopUp, AllowanceTopUpPhase, write_allowance_top_up,
};

use crate::allowance_top_up::TopUpAnswer;
use crate::child_session_runtime::{ChildSessionRuntime, RoutedDelivery, SessionStateTransition};
use crate::coordination_dispatch_step::dispatch_coordination;
use crate::durable_session_store::{read_durable_session, replace_durable_session_snapshot};
use crate::error::{SessionError, SessionResult};
use crate::session::admission::{
    AdmissionInput, SessionAdmission, admit_received_session_inbox_payload,
    apply_session_cancellation, cancels_turn,
};
use crate::session::input_queue::{SessionInputQueue, is_steering_delivery};
use crate::session::route_selected_delivery::{RoutedTurnSelection, route_selected_delivery};
use crate::session::state_cursor::SessionStateCursor;
use crate::session::turn_step::{TurnStepDependencies, run_session_step};
use crate::session::turn_step_types::{
    DurableStepAction, DurableStepResult, RuntimeActionResultStepInput, TurnOutcome, TurnStepInput,
    TurnStepJournalInput, TurnStepPayload,
};
use crate::session_inbox::SessionInbox;
use crate::session_inbox::inbox::{InboxSubscription, SessionInboxPayload, payload_kind};
use crate::session_inbox::resume::{SessionAddress, resume_session_inbox};
use crate::session_workflow_tool_run::handle_workflow_tool_run_message;
use crate::tools::workflow::messages::WorkflowToolRunMessage;

/// eve's `NO_INPUT_CAPABILITY_ERROR_MESSAGE`.
const NO_INPUT_CAPABILITY_ERROR_MESSAGE: &str = "This session cannot request human input, so it cannot wait for a tool approval or question. \
     Sessions started without `capabilities.requestInput`, such as schedules, must not use approval-gated tools.";

/// The serialized-context slot of the session title (`SessionTitleKey`).
const SESSION_TITLE_CONTEXT_KEY: &str = "eve.sessionTitle";

/// Stable diagnostic for a turn step that failed before committing its checkpoint.
const TURN_STEP_FAILURE_ID: &str = "session-turn-step-failed";

fn turn_step_failure(
    error: &SessionError,
    step: &adam_workflow::StepCtx,
) -> adam_workflow::StepError {
    if error.is_execution_ownership_lost() {
        return adam_workflow::StepError::OwnershipLost;
    }
    // These names come from native variants, never an untrusted error's message, serialized
    // name, or source chain. Both retry records and the exhausted failure persist this copy.
    let error_name = match error {
        _ if error.is_boundary_hook() => "BoundaryHookError",
        SessionError::TurnCancelled => "TurnCancelledError",
        SessionError::UnsupportedCheckpoint => "UnsupportedCheckpoint",
        SessionError::HookConflict { .. } => "HookConflictError",
        SessionError::HookNotFound(_) => "HookNotFoundError",
        SessionError::Other(inner)
            if matches!(
                inner.downcast_ref::<adam_harness::HarnessError>(),
                Some(adam_harness::HarnessError::Type(_))
            ) =>
        {
            "TypeError"
        }
        _ => "Error",
    };
    tracing::warn!(
        error_name,
        error_id = TURN_STEP_FAILURE_ID,
        run_id = %step.run_id,
        step_id = %step.step_id,
        attempt = step.attempt,
        "turn step attempt failed before durable checkpoint"
    );
    let message = format!("Turn step failed ({error_name}; errorId: {TURN_STEP_FAILURE_ID}).");
    if error.is_boundary_hook() {
        // A native cleanup failure that escaped settlement cannot safely rerun the durable
        // step and its already-started tool effects.
        adam_workflow::StepError::fatal(message)
    } else {
        adam_workflow::StepError::failed(message)
    }
}

/// What an in-flight wait observed.
enum RuntimeEvent {
    RuntimeActionResult(Vec<RuntimeActionResult>),
    Workflow(WorkflowToolRunMessage),
    Cancelled,
}

/// Everything one session's turn executor needs.
pub struct SessionExecution {
    pub capabilities: Option<SessionCapabilities>,
    pub ctx: WorkflowCtx,
    pub inbox: SessionInbox,
    pub mode: adam_protocol::RunMode,
    pub session_id: String,
    pub children: Arc<dyn ChildSessionRuntime>,
    pub deps: TurnStepDependencies,
}

impl SessionExecution {
    /// Runs one turn to its settlement.
    pub async fn run_turn(
        &self,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        payload: Option<TurnStepPayload>,
    ) -> SessionResult<TurnOutcome> {
        let caller_call_id = payload
            .as_ref()
            .and_then(|payload| payload.delivery.as_ref())
            .and_then(|delivery| delivery.caller.as_ref())
            .map(|caller| caller.call_id.clone());
        begin_allowance_invocation(cursor, caller_call_id.as_deref()).await?;
        let contextual_owner = cursor
            .serialized_context()
            .get(adam_context::keys::AUTH_KEY.name())
            .cloned()
            .map(serde_json::from_value::<Option<SessionAuthContext>>)
            .transpose()?;
        let durable = read_durable_session(cursor.session_state())?;
        let holds_principal = !cursor.session_state().emission_state.turn_id.is_empty()
            || super::turn_principal::holds_turn_principal(&adam_harness::types::HarnessSession {
                state: durable.state,
                ..Default::default()
            });
        let owner = if holds_principal {
            contextual_owner
        } else {
            payload
                .as_ref()
                .and_then(|payload| payload.delivery.as_ref())
                .and_then(|delivery| delivery.auth.clone())
                .or(contextual_owner)
        }
        .flatten();
        let turn = ActiveTurn::new(
            &self.inbox,
            cursor,
            caller_call_id,
            owner,
            queue.admitted_keys(),
            payload
                .as_ref()
                .is_some_and(|payload| payload.control.is_some()),
        );
        let outcome = self.run_turn_steps(&turn, cursor, queue, payload).await?;
        // A clear accepted during a runtime wait may have cancelled the waiter before the
        // queue was drained. Admit it before outer cancellation settlement retires routes.
        self.admit_boundary(&turn, cursor, queue).await?;
        Ok(outcome)
    }

    async fn run_turn_steps(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        payload: Option<TurnStepPayload>,
    ) -> SessionResult<TurnOutcome> {
        let mut next_step_input = payload;
        loop {
            let before_step_context = cursor.serialized_context().clone();
            let step_input = cursor.create_step_input(
                next_step_input.clone(),
                Some(turn.abort.clone()),
                Some(turn.steering.lock().clone()),
            );
            let result: DurableStepResult = self.run_turn_step(step_input).await?;

            let pending_call_ids = result.pending_coordination_call_ids().cloned();
            let has_background_tasks = result.has_background_tasks();
            let settled = result.settled().is_some();

            if has_background_tasks {
                let Some(background_state) = result.fields.background_task_state.clone() else {
                    return Err(SessionError::message(
                        "Background tasks were returned without their committed session state.",
                    ));
                };
                cursor
                    .apply(&SessionStateTransition {
                        serialized_context: Some(
                            result
                                .fields
                                .background_task_context
                                .clone()
                                .unwrap_or(before_step_context),
                        ),
                        session_state: Some(background_state),
                    })
                    .await?;
                self.acknowledge_delegated_tasks(
                    result.fields.background_tasks.as_deref().unwrap_or(&[]),
                )
                .await?;
            }

            let aborted = turn.abort.is_cancelled();
            let session_state =
                if matches!(result.action, DurableStepAction::Cancelled) || (!settled && aborted) {
                    result
                        .fields
                        .background_task_state
                        .clone()
                        .unwrap_or_else(|| result.fields.session_state.clone())
                } else {
                    result.fields.session_state.clone()
                };
            cursor
                .apply(&SessionStateTransition {
                    serialized_context: Some(result.fields.serialized_context.clone()),
                    session_state: Some(session_state),
                })
                .await?;
            // A journaled hold carries selectors, not authority. Check the exact live owner and
            // every native publication cut before admitting/forwarding any queued answer.
            if let DurableStepAction::HeldQuestion {
                turn_id,
                request_ids,
                owners,
            } = &result.action
            {
                self.verify_question_hold(
                    turn,
                    cursor.session_state(),
                    turn_id,
                    request_ids,
                    owners,
                )?;
            }
            self.admit_boundary(turn, cursor, queue).await?;
            turn.reset_steering(&self.inbox);

            if matches!(result.action, DurableStepAction::Cancelled) {
                return self.finish_cancelled_turn(cursor).await;
            }
            if !settled
                && turn.abort.is_cancelled()
                && (pending_call_ids.is_none() || has_background_tasks)
            {
                return self.finish_cancelled_turn(cursor).await;
            }

            match &result.action {
                DurableStepAction::Done {
                    output,
                    is_error,
                    usage,
                    usage_delta,
                } => {
                    return Ok(TurnOutcome::Done {
                        output: output.clone().unwrap_or_else(|| "".into()),
                        is_error: *is_error,
                        usage: usage.clone(),
                        usage_delta: usage_delta.clone(),
                    });
                }
                DurableStepAction::HeldQuestion { .. } => {
                    if !self
                        .capabilities
                        .as_ref()
                        .is_some_and(SessionCapabilities::can_request_input)
                        && !has_delegated_caller_context(cursor.serialized_context())
                    {
                        return Err(SessionError::message(NO_INPUT_CAPABILITY_ERROR_MESSAGE));
                    }
                    let Some(input) = self.wait_for_held_question(turn, cursor, queue).await?
                    else {
                        return self.finish_cancelled_turn(cursor).await;
                    };
                    next_step_input = Some(input);
                }
                DurableStepAction::Park { pending, settled } => {
                    if let Some(pending_call_ids) = pending_call_ids {
                        let runtime_results = self
                            .dispatch_and_wait(
                                turn,
                                cursor,
                                queue,
                                &pending_call_ids,
                                &result.fields.workflow_agents,
                            )
                            .await?;
                        let Some(runtime_results) = runtime_results else {
                            return self.finish_cancelled_turn(cursor).await;
                        };
                        // Steering accepted during the wait is appended ahead of the result in
                        // the same step, so the model sees it before the blocking action
                        // resolves.
                        next_step_input = Some(TurnStepPayload {
                            runtime_results: Some(runtime_results),
                            ..self
                                .take_steering(turn, cursor, queue)
                                .await?
                                .unwrap_or_default()
                        });
                        continue;
                    }
                    // eve only refuses a pending input batch: pending authorization always
                    // parks, and a delegated caller (a session callback context, or a subagent
                    // channel) can answer on this session's behalf even without its own
                    // `capabilities.requestInput`.
                    if pending.has_pending_input_batch
                        && !self
                            .capabilities
                            .as_ref()
                            .is_some_and(SessionCapabilities::can_request_input)
                        && !has_delegated_caller_context(cursor.serialized_context())
                    {
                        return Err(SessionError::message(NO_INPUT_CAPABILITY_ERROR_MESSAGE));
                    }
                    return Ok(TurnOutcome::Park {
                        authorization_attempt_ids: pending.authorization_attempt_ids.clone(),
                        cancelled: None,
                        settled: settled.clone(),
                    });
                }
                DurableStepAction::Continue | DurableStepAction::Steered => {
                    if let Some((parent, top_up)) = requested_allowance_top_up(cursor)?
                        && !self
                            .top_up_allowance(turn, cursor, queue, &parent, &top_up)
                            .await?
                    {
                        return self.finish_cancelled_turn(cursor).await;
                    }
                    let steering = self.take_steering(turn, cursor, queue).await?;
                    next_step_input = steering;
                }
                DurableStepAction::Cancelled => unreachable!("handled above"),
            }
        }
    }

    fn verify_question_hold(
        &self,
        turn: &ActiveTurn,
        state: &crate::durable_session_store::DurableSessionState,
        turn_id: &str,
        request_ids: &[String],
        owners: &[String],
    ) -> SessionResult<()> {
        if turn.maintenance || turn.expected_turn_id != turn_id {
            return Err(SessionError::message(
                "Question hold does not belong to this active turn.",
            ));
        }
        let durable = read_durable_session(state)?;
        let session = adam_harness::types::HarnessSession {
            session_id: durable.session_id,
            state: durable.state,
            ..Default::default()
        };
        let live = adam_harness::prompt_selection::question_hold_for_turn(&session, turn_id)?
            .ok_or_else(|| SessionError::message("The held question is no longer live."))?;
        if live.request_ids != request_ids
            || live.owners != owners
            || !super::held_request_admission::question_owners_verified(
                &session,
                owners,
                &self.ctx.run_id(),
            )
        {
            return Err(SessionError::message(
                "Question hold requires the exact native publication owner.",
            ));
        }
        Ok(())
    }

    /// Questions wait inside their actual owner. The existing queue retains foreign/early text
    /// and the existing routing path publishes hooks before any descendant answer transport.
    async fn wait_for_held_question(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
    ) -> SessionResult<Option<TurnStepPayload>> {
        loop {
            if turn.abort.is_cancelled() {
                return Ok(None);
            }
            self.admit_boundary(turn, cursor, queue).await?;
            self.route_admitted_to_children(turn, cursor, queue).await?;
            if turn.abort.is_cancelled() {
                return Ok(None);
            }
            if let Some(input) = self.take_steering(turn, cursor, queue).await? {
                return Ok(Some(input));
            }
            // Unlike a coordination wait, a new local answer itself wakes this loop. Do not
            // wait for a workflow result after admitting a delivery that can answer the hold.
            let event = turn.runtime_events.lock().pop();
            let Some(event) = event else {
                let Some(payload) = self.inbox.next_received().await? else {
                    return Err(SessionError::message(
                        "Session inbox closed before the held question settled.",
                    ));
                };
                self.admit(turn, cursor, queue, &payload).await?;
                continue;
            };
            match event {
                RuntimeEvent::Cancelled => return Ok(None),
                RuntimeEvent::RuntimeActionResult(incoming) => {
                    let accepted = self.accept_runtime_results(cursor.session_state(), incoming);
                    if accepted.is_empty() {
                        continue;
                    }
                    let accepted_at = self.ctx.now().timestamp_millis();
                    return Ok(Some(TurnStepPayload {
                        runtime_results: Some(RuntimeActionResultStepInput {
                            accepted_at_ms_by_call_id: Some(
                                accepted
                                    .iter()
                                    .map(|result| (result.call_id().to_owned(), accepted_at))
                                    .collect(),
                            ),
                            results: accepted,
                        }),
                        ..Default::default()
                    }));
                }
                RuntimeEvent::Workflow(message) => {
                    match self
                        .handle_active_workflow_message(cursor, &message, turn)
                        .await?
                    {
                        crate::session_workflow_tool_run::WorkflowMessageOutcome::None => {}
                        crate::session_workflow_tool_run::WorkflowMessageOutcome::TaskSettled(
                            delivery,
                        ) => {
                            queue.enqueue_delivery(delivery);
                        }
                        crate::session_workflow_tool_run::WorkflowMessageOutcome::ToolResult(
                            result,
                        ) => {
                            return Ok(Some(TurnStepPayload {
                                runtime_results: Some(RuntimeActionResultStepInput {
                                    accepted_at_ms_by_call_id: Some(
                                        std::collections::BTreeMap::from([(
                                            result.call_id().to_owned(),
                                            self.ctx.now().timestamp_millis(),
                                        )]),
                                    ),
                                    results: vec![result],
                                }),
                                ..Default::default()
                            }));
                        }
                    }
                }
            }
        }
    }

    /// Runs one durable turn step.
    ///
    /// The step is journaled: its serializable half (the payload, the serialized context and the
    /// session checkpoint) is the step input, and the durable result is memoized, so a worker
    /// that dies mid-turn replays the committed result instead of re-running the model call. The
    /// abort and steering signals stay process-local and are re-attached on each attempt.
    async fn run_turn_step(&self, input: TurnStepInput) -> SessionResult<DurableStepResult> {
        let journal = TurnStepJournalInput::from(&input);
        let payload = serde_json::to_value(&journal)?;
        let deps = self.deps.clone();
        let abort = input.abort.clone();
        let steering = input.steering.clone();
        let workflow_ctx = self.ctx.clone();
        let session_id = self.session_id.clone();
        let value = self
            .inbox
            .with_pump(self.ctx.step("turnStep", payload, move |step, payload| {
                let deps = deps.clone();
                let abort = abort.clone();
                let steering = steering.clone();
                let workflow_ctx = workflow_ctx.clone();
                let session_id = session_id.clone();
                async move {
                    let deps = TurnStepDependencies {
                        session_writable: step
                            .bind_writable(&deps.session_writable)
                            .map_err(adam_workflow::StepError::from)?,
                        held_request_admission: Some(
                            super::held_request_admission::HeldRequestAdmission::new(
                                session_id, &step,
                            ),
                        ),
                        ..deps
                    };
                    let mut journal: TurnStepJournalInput = serde_json::from_value(payload.clone())
                        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                    let handoff = crate::usage_handoff::UsageHandoff::open(
                        &workflow_ctx,
                        &step,
                        &payload,
                        &journal.session_state.session_id,
                    )
                    .await
                    .map_err(|error| {
                        if error.is_execution_ownership_lost() {
                            adam_workflow::StepError::OwnershipLost
                        } else {
                            adam_workflow::StepError::fatal(
                                "The prior Session usage handoff could not be verified.",
                            )
                        }
                    })?;
                    journal.session_state = handoff.adopt(&journal.session_state)
                        .map_err(|_| adam_workflow::StepError::fatal(
                            "The prior Session usage handoff does not belong to this checkpoint."
                        ))?;
                    let prior_title = journal
                        .serialized_context
                        .get(SESSION_TITLE_CONTEXT_KEY)
                        .cloned();
                    let input = TurnStepInput {
                        abort,
                        steering,
                        input: journal.input,
                        serialized_context: journal.serialized_context,
                        session_state: journal.session_state,
                    };
                    let result = handoff
                        .capture()
                        .scope(async {
                            match &deps.step_runner {
                                Some(runner) => runner(input).await,
                                None => {
                                    Box::pin(run_session_step(&input, &deps, &workflow_ctx)).await
                                }
                            }
                        })
                        .await;
                    if result
                        .as_ref()
                        .err()
                        .is_some_and(|error| error.is_execution_ownership_lost())
                    {
                        return Err(adam_workflow::StepError::OwnershipLost);
                    }
                    if let Err(error) = &result
                        && let Err(handoff_error) = handoff.persist_failure().await
                    {
                        if handoff_error.is_execution_ownership_lost() {
                            return Err(adam_workflow::StepError::OwnershipLost);
                        }
                        tracing::error!(original_error = %error, error = %handoff_error,
                            "Session usage handoff could not be confirmed before retry");
                        return Err(adam_workflow::StepError::fatal(
                            "The failed Session step's usage handoff could not be verified.",
                        ));
                    }
                    let result = result.map_err(|error| turn_step_failure(&error, &step))?;
                    // eve's turn step tags the run with the title it derived for a top-level
                    // session's first message (`setEveAttributes({ "$eve.title": title })`), which
                    // swallows a tag-write failure and only warns once per process rather than
                    // failing the turn.
                    if prior_title.is_none()
                        && let Some(title) = result
                            .fields
                            .serialized_context
                            .get(SESSION_TITLE_CONTEXT_KEY)
                            .and_then(JsonValue::as_str)
                    {
                        let title_attribute = crate::eve_workflow_attributes::TITLE_ATTRIBUTE;
                        if let Err(error) = step
                            .engine()
                            .set_attributes(
                                &step.run_id,
                                vec![adam_workflow::AttributeChange {
                                    key: title_attribute.into(),
                                    value: Some(title.to_string()),
                                }],
                                true,
                            )
                            .await
                        {
                            adam_runtime::attributes::warn_attribute_failure_once(
                                &[title_attribute.to_string()],
                                &error.to_string(),
                            );
                        }
                    }
                    serde_json::to_value(result)
                        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))
                }
            }))
            .await?;
        Ok(serde_json::from_value(value)?)
    }

    /// Asks the parent that funded this child for its one top-up and applies the answer: a grant
    /// raises the ceiling (or, for a resumed invocation, becomes its headroom), zero leaves no
    /// more, and either way the top-up is spent, so the next ceiling fails the child. An
    /// undeliverable request is a zero answer. A resumed invocation the parent does not fund keeps
    /// the ordinary session-limit behavior; at the ceiling of a funded one, an unfunded answer is
    /// zero. `false` when the turn was cancelled while waiting.
    async fn top_up_allowance(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        parent_session_id: &str,
        top_up: &AllowanceTopUp,
    ) -> SessionResult<bool> {
        let call_id = top_up.call_id.as_str();
        let input = serde_json::json!({
            "parentSessionId": parent_session_id,
            "request": crate::allowance_top_up::top_up_request(call_id, &self.session_id),
        });
        let sent = self
            .ctx
            .step("requestAllowanceTopUp", input, |step, input| async move {
                let sent = resume_session_inbox(
                    step.engine(),
                    &SessionAddress::session(input["parentSessionId"].as_str().unwrap_or_default()),
                    input["request"].clone(),
                )
                .await;
                if let Err(error) = &sent {
                    tracing::warn!(%error, "a local child's allowance top-up request was not delivered");
                }
                Ok(JsonValue::Bool(sent.is_ok()))
            })
            .await?;
        let answer = if sent == JsonValue::Bool(true) {
            loop {
                match self.next_runtime_event(turn, cursor, queue).await? {
                    RuntimeEvent::Cancelled => return Ok(false),
                    RuntimeEvent::RuntimeActionResult(results) => {
                        if let Some(answer) =
                            crate::allowance_top_up::read_top_up_answer(&results, call_id)
                        {
                            break answer;
                        }
                    }
                    RuntimeEvent::Workflow(message) => {
                        if let crate::session_workflow_tool_run::WorkflowMessageOutcome::TaskSettled(
                            delivery,
                        ) = self.handle_active_workflow_message(cursor, &message, turn).await?
                        {
                            queue.enqueue_delivery(delivery);
                        }
                    }
                }
            }
        } else {
            TopUpAnswer::Zero
        };
        let mut durable = read_durable_session(cursor.session_state())?;
        let mut session = adam_harness::types::HarnessSession {
            session_id: durable.session_id.clone(),
            state: durable.state.take(),
            limits: durable.limits,
            ..Default::default()
        };
        let phase = match (top_up.phase, answer) {
            // Only a new invocation can be unfunded. At the ceiling of a funded one (its run
            // released the handle), there is nothing more: the child fails like a zero answer.
            (AllowanceTopUpPhase::Funding, TopUpAnswer::Unfunded) => AllowanceTopUpPhase::Unfunded,
            (_, TopUpAnswer::Unfunded) => AllowanceTopUpPhase::Spent,
            (AllowanceTopUpPhase::Funding, answer) => {
                let grant = match answer {
                    TopUpAnswer::Granted(grant) => Some(grant),
                    _ => None,
                };
                session = adam_harness::turn_tag_state::fund_session_runtime_usage_limits(
                    &session,
                    &grant.unwrap_or_default(),
                );
                // A funded resume keeps its one ceiling top-up.
                if grant.is_some() {
                    AllowanceTopUpPhase::Available
                } else {
                    AllowanceTopUpPhase::Spent
                }
            }
            (_, TopUpAnswer::Granted(grant)) => {
                session = adam_harness::turn_tag_state::raise_session_runtime_usage_limits(
                    &session, &grant,
                );
                AllowanceTopUpPhase::Spent
            }
            (_, TopUpAnswer::Zero) => AllowanceTopUpPhase::Spent,
        };
        session = write_allowance_top_up(
            &session,
            &AllowanceTopUp {
                call_id: call_id.to_string(),
                phase,
            },
        );
        durable.state = session.state;
        let next = replace_durable_session_snapshot(cursor.session_state(), &durable);
        cursor
            .apply(&SessionStateTransition {
                serialized_context: None,
                session_state: Some(next),
            })
            .await?;
        Ok(true)
    }

    /// Releases task events only after the parent session index committed
    /// (`acknowledgeDelegatedTasksStep`): every task run started by the step waits for `ready`
    /// on its inbox before it runs its body, so nothing it sends can race this turn's commit.
    async fn acknowledge_delegated_tasks(
        &self,
        tasks: &[adam_harness::types::StartedBackgroundTask],
    ) -> SessionResult<()> {
        crate::tasks::parent::delegate::acknowledge_delegated_tasks_step(&self.ctx, tasks)
            .await
            .map_err(|error| SessionError::message(error.to_string()))
    }

    /// Handles one workflow-tool-run message addressed to this session.
    pub async fn handle_workflow_message(
        &self,
        cursor: &mut SessionStateCursor,
        message: &WorkflowToolRunMessage,
    ) -> SessionResult<crate::session_workflow_tool_run::WorkflowMessageOutcome> {
        handle_workflow_tool_run_message(&self.ctx, cursor, self.children.as_ref(), message).await
    }

    async fn handle_active_workflow_message(
        &self,
        cursor: &mut SessionStateCursor,
        message: &WorkflowToolRunMessage,
        turn: &ActiveTurn,
    ) -> SessionResult<crate::session_workflow_tool_run::WorkflowMessageOutcome> {
        let (outcome, cancelled) =
            crate::session_workflow_tool_run::handle_workflow_tool_run_message_with_owner(
                &self.ctx,
                cursor,
                self.children.as_ref(),
                message,
                (!turn.maintenance).then_some(turn.expected_turn_id.as_str()),
            )
            .await?;
        // Publication has journaled and the cursor has adopted its transition before abort.
        if cancelled {
            turn.abort.cancel();
        }
        Ok(outcome)
    }

    async fn finish_cancelled_turn(
        &self,
        cursor: &mut SessionStateCursor,
    ) -> SessionResult<TurnOutcome> {
        self.children
            .cancel_descendant_turns(cursor.serialized_context(), cursor.session_state())
            .await?;
        Ok(TurnOutcome::Park {
            authorization_attempt_ids: None,
            cancelled: Some(true),
            settled: None,
        })
    }

    fn accept_runtime_results(
        &self,
        snapshot: &crate::durable_session_store::DurableSessionState,
        incoming: Vec<RuntimeActionResult>,
    ) -> Vec<RuntimeActionResult> {
        incoming
            .into_iter()
            .filter(|result| match result {
                RuntimeActionResult::ToolResult(tool_result) => {
                    is_inbox_tool_result_from_recorded_workflow_tool_run(
                        snapshot.session_state(),
                        tool_result,
                    )
                    .unwrap_or(false)
                }
                RuntimeActionResult::SubagentResult(_) => {
                    self.children.accepts_subagent_result(snapshot, result)
                }
                _ => false,
            })
            .collect()
    }

    /// Dispatches the coordination batch and waits for every pending call to report.
    async fn dispatch_and_wait(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        pending_call_ids: &[String],
        workflow_agents: &std::collections::BTreeMap<
            String,
            adam_definitions::tool::WorkflowAgentMetadata,
        >,
    ) -> SessionResult<Option<RuntimeActionResultStepInput>> {
        let owner = WorkflowToolRunOwner {
            inbox: session_inbox_hook_token(&session_command_hook_token(&self.session_id)),
        };
        let dispatched = dispatch_coordination(
            &self.ctx,
            cursor,
            self.children.as_ref(),
            &owner,
            &self.deps,
            workflow_agents,
        )
        .await?;
        let mut results = dispatched;
        let mut accepted_at_ms_by_call_id = std::collections::BTreeMap::new();
        let now_ms = self.ctx.now().timestamp_millis();
        for result in &results {
            accepted_at_ms_by_call_id.insert(result.call_id().to_string(), now_ms);
        }

        loop {
            if let Some(ready) =
                resolve_runtime_action_results_for_call_ids(pending_call_ids, &results)
            {
                return Ok(Some(RuntimeActionResultStepInput {
                    accepted_at_ms_by_call_id: Some(
                        ready
                            .iter()
                            .map(|result| {
                                (
                                    result.call_id().to_string(),
                                    accepted_at_ms_by_call_id
                                        .get(result.call_id())
                                        .copied()
                                        .unwrap_or(now_ms),
                                )
                            })
                            .collect(),
                    ),
                    results: ready,
                }));
            }
            match self.next_runtime_event(turn, cursor, queue).await? {
                RuntimeEvent::Cancelled => return Ok(None),
                RuntimeEvent::RuntimeActionResult(incoming) => {
                    let accepted = self.accept_runtime_results(cursor.session_state(), incoming);
                    let accepted_at = self.ctx.now().timestamp_millis();
                    for result in &accepted {
                        accepted_at_ms_by_call_id.insert(result.call_id().to_string(), accepted_at);
                    }
                    results.extend(accepted);
                }
                RuntimeEvent::Workflow(message) => {
                    match self
                        .handle_active_workflow_message(cursor, &message, turn)
                        .await?
                    {
                        crate::session_workflow_tool_run::WorkflowMessageOutcome::ToolResult(
                            result,
                        ) => {
                            accepted_at_ms_by_call_id.insert(
                                result.call_id().to_string(),
                                self.ctx.now().timestamp_millis(),
                            );
                            results.push(result);
                        }
                        // A background task settling while this turn actively waits on a
                        // different (blocking) call: queue its context for the turn that
                        // follows rather than feeding it into this wait.
                        crate::session_workflow_tool_run::WorkflowMessageOutcome::TaskSettled(
                            delivery,
                        ) => {
                            queue.enqueue_delivery(delivery);
                        }
                        crate::session_workflow_tool_run::WorkflowMessageOutcome::None => {}
                    }
                }
            }
        }
    }

    /// The next runtime result or workflow message, admitting inbox traffic while waiting.
    async fn next_runtime_event(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
    ) -> SessionResult<RuntimeEvent> {
        loop {
            if turn.abort.is_cancelled() {
                return Ok(RuntimeEvent::Cancelled);
            }
            if let Some(event) = turn.runtime_events.lock().pop() {
                return Ok(event);
            }
            let Some(payload) = self.inbox.next_received().await? else {
                return Err(SessionError::message(
                    "Session inbox closed before runtime actions completed.",
                ));
            };
            self.admit(turn, cursor, queue, &payload).await?;
            self.route_admitted_to_children(turn, cursor, queue).await?;
        }
    }

    /// Admits everything the pump accepted while the last step ran.
    async fn admit_boundary(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
    ) -> SessionResult<()> {
        for payload in self.inbox.drain_received()? {
            self.admit(turn, cursor, queue, &payload).await?;
        }
        Ok(())
    }

    async fn admit(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        payload: &crate::session_inbox::ReceivedSessionInboxPayload,
    ) -> SessionResult<()> {
        let owner_run_id = self.ctx.run_id();
        let mut input = AdmissionInput {
            ctx: &self.ctx,
            cursor,
            queue,
            children: self.children.as_ref(),
            owner_run_id: &owner_run_id,
        };
        let admitted = admit_received_session_inbox_payload(payload, &mut input).await?;
        match admitted {
            SessionAdmission::Delivery(admission) => {
                turn.admitted.lock().insert(admission.sequence);
            }
            SessionAdmission::RuntimeActionResult(hook) => {
                turn.runtime_events
                    .lock()
                    .insert(0, RuntimeEvent::RuntimeActionResult(hook.results));
            }
            SessionAdmission::Workflow(message) => {
                turn.runtime_events
                    .lock()
                    .insert(0, RuntimeEvent::Workflow(message));
            }
            SessionAdmission::Cancel(command) => {
                if !(turn.maintenance && payload_kind(payload.payload()) == "clear")
                    && cancels_turn(payload.payload(), &turn.expected_turn_id)
                {
                    apply_session_cancellation(&command, &mut input).await?;
                    turn.abort.cancel();
                }
            }
            SessionAdmission::Consumed => {}
        }
        Ok(())
    }

    /// Steering admitted during this turn, routed to children first and coalesced.
    async fn take_steering(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
    ) -> SessionResult<Option<TurnStepPayload>> {
        queue.bind_current_hold(&adam_harness::types::HarnessSession {
            session_id: cursor.session_state().session_id.clone(),
            state: cursor.session_state().session().state.clone(),
            ..Default::default()
        });
        loop {
            let admitted = turn.admitted.lock().clone();
            let Some(selection) = queue.take_steering(
                &admitted,
                turn.caller_call_id.as_deref(),
                turn.owner.as_ref(),
            )?
            else {
                break;
            };
            {
                let mut guard = turn.admitted.lock();
                for sequence in &selection.sequences {
                    guard.remove(sequence);
                }
            }
            match route_selected_delivery(selection, cursor, self.children.as_ref()).await? {
                RoutedTurnSelection::CancelTurn => {
                    turn.abort.cancel();
                    break;
                }
                RoutedTurnSelection::Consumed => continue,
                RoutedTurnSelection::Turn(selection) => {
                    return Ok(Some(selection.into_step_payload()));
                }
            }
        }
        Ok(None)
    }

    /// During a runtime wait, descendant-bound answers cannot wait for the boundary.
    async fn route_admitted_to_children(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
    ) -> SessionResult<()> {
        let sequences: Vec<u64> = turn.admitted.lock().iter().copied().collect();
        for sequence in sequences {
            if turn.routed_to_children.lock().contains(&sequence) {
                continue;
            }
            let Some(delivery) = queue.delivery(sequence).cloned() else {
                turn.admitted.lock().remove(&sequence);
                continue;
            };
            turn.routed_to_children.lock().insert(sequence);
            // eve's `routeDeliverToChildren` applies the task envelope (agent requests, task
            // input requests, authorization events, terminal views) in the same pass: a
            // background task's `agent-settled` must not wait for this turn's boundary.
            let delivery = crate::session_workflow_tool_run::route_task_envelope(
                cursor,
                self.children.as_ref(),
                delivery,
            )
            .await?;
            if delivery.payloads.is_empty() {
                queue.replace_delivery(sequence, None);
                turn.admitted.lock().remove(&sequence);
                continue;
            }
            let routed = self
                .children
                .route_deliver_to_children(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    delivery,
                    &queue.native_receipts_for_admission(sequence),
                    cursor.event_publication(),
                )
                .await?;
            cursor.apply(routed.transition()).await?;
            match routed {
                RoutedDelivery::CancelTurn { .. } => {
                    queue.replace_delivery(sequence, None);
                    turn.admitted.lock().remove(&sequence);
                    turn.abort.cancel();
                    return Ok(());
                }
                RoutedDelivery::Remainder { remainder, .. } => {
                    let consumed = remainder.is_none();
                    queue.replace_delivery(sequence, remainder);
                    if consumed {
                        turn.admitted.lock().remove(&sequence);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Starts an owner-funded invocation's marker: its one top-up is available.
async fn begin_allowance_invocation(
    cursor: &mut SessionStateCursor,
    caller_call_id: Option<&str>,
) -> SessionResult<()> {
    if crate::allowance_top_up::top_up_parent(cursor.serialized_context()).is_none() {
        return Ok(());
    }
    let mut durable = read_durable_session(cursor.session_state())?;
    let Some(top_up) = crate::allowance_top_up::begin_invocation(
        cursor.serialized_context(),
        durable.state.as_ref(),
        caller_call_id,
    ) else {
        return Ok(());
    };
    durable.state.get_or_insert_default().insert(
        ALLOWANCE_TOP_UP_STATE_KEY.into(),
        serde_json::to_value(top_up)?,
    );
    let next = replace_durable_session_snapshot(cursor.session_state(), &durable);
    cursor
        .apply(&SessionStateTransition {
            serialized_context: None,
            session_state: Some(next),
        })
        .await
}

/// The parent session and marker of a top-up the last step requested.
fn requested_allowance_top_up(
    cursor: &SessionStateCursor,
) -> SessionResult<Option<(String, AllowanceTopUp)>> {
    let Some(parent) = crate::allowance_top_up::top_up_parent(cursor.serialized_context()) else {
        return Ok(None);
    };
    let durable = read_durable_session(cursor.session_state())?;
    let top_up: Option<AllowanceTopUp> = durable
        .state
        .as_ref()
        .and_then(|state| state.get(ALLOWANCE_TOP_UP_STATE_KEY))
        .and_then(|value| serde_json::from_value(value.clone()).ok());
    Ok(top_up
        .filter(|top_up| top_up.phase.is_requested())
        .map(|top_up| (parent.to_string(), top_up)))
}

/// Returns every pending result once all of them have reported
/// (`runtime/actions/results.ts` `resolveRuntimeActionResultsForCallIds`).
pub fn resolve_runtime_action_results_for_call_ids(
    pending_call_ids: &[String],
    results: &[RuntimeActionResult],
) -> Option<Vec<RuntimeActionResult>> {
    let mut ready = Vec::with_capacity(pending_call_ids.len());
    for call_id in pending_call_ids {
        let result = results
            .iter()
            .find(|result| result.call_id() == call_id)?
            .clone();
        ready.push(result);
    }
    Some(ready)
}

/// Admission policy, cancellation and steering for one active turn.
///
/// Deliveries admitted while a model step runs stay in the shared queue until the turn reaches a
/// committed boundary; a runtime-action wait routes them eagerly so a proxied child can receive
/// the answer it is blocked on. The pump signals cancellation and eligible steering immediately:
/// cancellation aborts the turn, while steering only interrupts generation before assistant
/// output or local tool execution.
struct ActiveTurn {
    abort: CancelToken,
    steering: Mutex<CancelToken>,
    admitted: Mutex<BTreeSet<u64>>,
    routed_to_children: Mutex<BTreeSet<u64>>,
    runtime_events: Mutex<Vec<RuntimeEvent>>,
    expected_turn_id: String,
    maintenance: bool,
    caller_call_id: Option<String>,
    owner: Option<SessionAuthContext>,
    has_proxy_input_requests: bool,
    admitted_keys: Arc<Mutex<indexmap::IndexSet<String>>>,
    _interrupts: InboxSubscription,
    _deliveries: Mutex<Option<InboxSubscription>>,
}

impl ActiveTurn {
    fn new(
        inbox: &SessionInbox,
        cursor: &SessionStateCursor,
        caller_call_id: Option<String>,
        owner: Option<SessionAuthContext>,
        admitted_keys: Arc<Mutex<indexmap::IndexSet<String>>>,
        maintenance: bool,
    ) -> Self {
        let abort = CancelToken::new();
        let steering = CancelToken::new();
        let expected_turn_id = active_turn_id(&cursor.session_state().emission_state);
        let interrupt_abort = abort.clone();
        let interrupt_turn_id = expected_turn_id.clone();
        let interrupts = inbox.on_interrupt(Arc::new(move |payload| {
            if !(maintenance && payload_kind(payload) == "clear")
                && cancels_turn_payload(payload, &interrupt_turn_id)
            {
                interrupt_abort.cancel();
            }
        }));
        let turn = ActiveTurn {
            abort,
            steering: Mutex::new(steering.clone()),
            admitted: Mutex::new(BTreeSet::new()),
            routed_to_children: Mutex::new(BTreeSet::new()),
            runtime_events: Mutex::new(Vec::new()),
            expected_turn_id,
            maintenance,
            caller_call_id: caller_call_id.clone(),
            owner,
            has_proxy_input_requests: cursor.session_state().has_proxy_input_requests,
            admitted_keys,
            _interrupts: interrupts,
            _deliveries: Mutex::new(None),
        };
        let subscription = turn.subscribe_deliveries(inbox, steering);
        *turn._deliveries.lock() = Some(subscription);
        turn
    }

    fn subscribe_deliveries(
        &self,
        inbox: &SessionInbox,
        steering: CancelToken,
    ) -> InboxSubscription {
        let caller_call_id = self.caller_call_id.clone();
        let owner = self.owner.clone();
        let has_proxy_input_requests = self.has_proxy_input_requests;
        let admitted_keys = self.admitted_keys.clone();
        inbox.on_delivery(Arc::new(move |payload| {
            if has_proxy_input_requests {
                return;
            }
            let Ok(decoded) = adam_protocol::decode_session_inbox_payload(payload) else {
                return;
            };
            let adam_protocol::DecodedSessionInbox::Deliver(delivery) = decoded else {
                return;
            };
            if delivery
                .idempotency_key
                .as_ref()
                .is_some_and(|key| admitted_keys.lock().contains(key))
            {
                return;
            }
            if is_steering_delivery(&delivery, caller_call_id.as_deref())
                && super::turn_principal::delivery_matches_turn_principal(owner.as_ref(), &delivery)
                && delivery.payloads.iter().any(|payload| {
                    payload.message.is_some()
                        && payload.input_responses.is_none()
                        && payload.task.is_none()
                })
            {
                steering.cancel();
            }
        }))
    }

    /// Re-arms steering after a step consumed the interrupt.
    fn reset_steering(&self, inbox: &SessionInbox) {
        if !self.steering.lock().is_cancelled() {
            return;
        }
        let next = CancelToken::new();
        *self.steering.lock() = next.clone();
        // Admission can yield while new deliveries are pumped; replaying the unread inbox keeps
        // those arrivals attached to the next generation.
        *self._deliveries.lock() = Some(self.subscribe_deliveries(inbox, next));
    }
}

fn cancels_turn_payload(payload: &SessionInboxPayload, expected_turn_id: &str) -> bool {
    match payload_kind(payload) {
        // Expiration is evaluated by the owner after a turn settles; it never interrupts
        // model execution, workflow tasks, or a turn waiting for a person (Eve #5119).
        "session-timeout" => false,
        "reset" => true,
        _ => cancels_turn(payload, expected_turn_id),
    }
}

/// True when a delegating parent (local or remote) receives this session's input requests
/// (eve's `hasDelegatedCallerContext`).
fn has_delegated_caller_context(serialized_context: &adam_protocol::JsonObject) -> bool {
    if serialized_context.contains_key(SESSION_CALLBACK_CONTEXT_KEY_NAME) {
        return true;
    }
    serialized_context
        .get(CHANNEL_CONTEXT_KEY_NAME)
        .and_then(JsonValue::as_object)
        .and_then(|channel| channel.get("kind"))
        .and_then(JsonValue::as_str)
        == Some("subagent")
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{ToolResultActionResult, ToolResultKind};

    fn tool_result(call_id: &str) -> RuntimeActionResult {
        RuntimeActionResult::ToolResult(ToolResultActionResult {
            parent_call_id: None,
            call_id: call_id.into(),
            is_error: None,
            kind: ToolResultKind,
            output: serde_json::json!("ok"),
            tool_name: "t".into(),
        })
    }

    #[test]
    fn a_batch_resolves_only_once_every_call_reported() {
        let pending = vec!["a".to_string(), "b".to_string()];
        assert!(
            resolve_runtime_action_results_for_call_ids(&pending, &[tool_result("a")]).is_none()
        );
        let ready = resolve_runtime_action_results_for_call_ids(
            &pending,
            &[tool_result("b"), tool_result("a")],
        )
        .unwrap();
        // Results come back in the order the batch requested them.
        assert_eq!(ready[0].call_id(), "a");
        assert_eq!(ready[1].call_id(), "b");
    }
}

#[cfg(test)]
#[path = "turn/usage_handoff_tests.rs"]
mod usage_handoff_tests;
