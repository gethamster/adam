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
use serde::{Deserialize, Serialize};

use crate::child_session_runtime::{ChildSessionRuntime, RoutedDelivery, SessionStateTransition};
use crate::coordination_dispatch_step::dispatch_coordination;
use crate::durable_session_store::read_durable_session;
use crate::error::{SessionError, SessionResult};
use crate::session::admission::{
    AdmissionInput, SessionAdmission, admit_received_session_inbox_payload,
    apply_session_cancellation, cancels_turn,
};
use crate::session::input_queue::{SessionInputQueue, is_steering_delivery};
use crate::session::route_selected_delivery::{RoutedTurnSelection, route_selected_delivery};
use crate::session::speaker_order::SpeakerOrder;
use crate::session::state_cursor::SessionStateCursor;
use crate::session::turn_principal::{self, Speakers};
use crate::session::turn_step::{TurnStepDependencies, run_session_step};
use crate::session::turn_step_types::{
    DurableStepAction, DurableStepResult, RuntimeActionResultStepInput, TurnOutcome, TurnStepInput,
    TurnStepJournalInput, TurnStepPayload,
};
use crate::session_inbox::SessionInbox;
use crate::session_inbox::inbox::{InboxSubscription, SessionInboxPayload, payload_kind};
use crate::session_workflow_tool_run::handle_workflow_tool_run_message;
use crate::tools::workflow::messages::WorkflowToolRunMessage;

mod task_wait;
use task_wait::{RuntimeWaitResult, TaskWaits, WaitEvent};

/// eve's `NO_INPUT_CAPABILITY_ERROR_MESSAGE`.
const NO_INPUT_CAPABILITY_ERROR_MESSAGE: &str = "This session cannot request human input, so it cannot wait for a tool approval or question. \
     Sessions started without `capabilities.requestInput`, such as schedules, must not use approval-gated tools.";

/// The serialized-context slot of the session title (`SessionTitleKey`).
const SESSION_TITLE_CONTEXT_KEY: &str = "eve.sessionTitle";

/// Stable diagnostic for a turn step that failed before committing its checkpoint.
const TURN_STEP_FAILURE_ID: &str = "session-turn-step-failed";

/// Marks in history that a held request waited for the message behind a text to be read.
const READ_BEFORE_WITHDRAWAL: &str = "readBeforeHeldRequestWithdrawal";

type CompletedTurnValue = Arc<Mutex<Option<(JsonValue, DurableStepResult)>>>;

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
    if error.is_boundary_hook()
        || (super::delivery_publication::is_publication_failure(error)
            && !super::delivery_publication::is_confirmed_publication_rollback(error))
    {
        // A native cleanup failure that escaped settlement cannot safely rerun the durable
        // step and its already-started tool effects.
        adam_workflow::StepError::fatal(message)
    } else {
        adam_workflow::StepError::failed(message)
    }
}

#[track_caller]
fn retained_result_failure(error: &SessionError) -> adam_workflow::StepError {
    // The saved failure names no cause. The log keeps where it came from, never the error's text,
    // which may repeat private content.
    let line = std::panic::Location::caller().line();
    let refused_at = super::delivery_state::refusal_place(error).unwrap_or_default();
    tracing::warn!(
        line,
        refused_at,
        "a turn step's result could not be retained"
    );
    if error.is_execution_ownership_lost() {
        adam_workflow::StepError::OwnershipLost
    } else if super::delivery_publication::is_confirmed_publication_rollback(error) {
        // The store proved this write did not commit, so nothing became visible. The failed
        // attempt's usage receipt is already persisted; retrying replays nothing it published.
        adam_workflow::StepError::failed("The turn step's publication rolled back before commit.")
    } else {
        // The body may already have completed effects. Neither an unreadable receipt nor a
        // failed append proves that replay is safe.
        adam_workflow::StepError::fatal("The retained turn-step result could not be verified.")
    }
}

// Run this phase after the harness future has returned. Keeping its large result across
// publication and handoff awaits here avoids adding that state beneath harness callbacks.
#[allow(clippy::too_many_arguments)]
fn finish_turn_step_result<'a>(
    step: &'a adam_workflow::StepCtx,
    handoff: &'a crate::usage_handoff::UsageHandoff,
    checkpoint: &'a super::turn_step_checkpoint::TurnStepCheckpoint,
    progress: &'a super::turn_step_progress::ProgressJournal,
    capture: &'a super::turn_step_progress::ProgressCapture,
    publication: Option<&'a super::delivery_publication::DeliveryCapture>,
    prior_title: Option<JsonValue>,
    mut result: SessionResult<DurableStepResult>,
    native_result: bool,
    result_cache: CompletedTurnValue,
) -> futures::future::BoxFuture<'a, Result<JsonValue, adam_workflow::StepError>> {
    Box::pin(async move {
        if result.is_ok()
            && let Some(publication) = publication
            && let Err(error) = publication.finish().await
        {
            result = Err(error);
        }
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
        if result.is_err()
            && let Some(snapshot) = capture.snapshot()
        {
            progress
                .persist(snapshot)
                .await
                .map_err(|error| retained_result_failure(&error))?;
        }
        if result.is_ok()
            && let Err(error) = handoff.persist_known_completion().await
        {
            return Err(if error.is_execution_ownership_lost() {
                adam_workflow::StepError::OwnershipLost
            } else {
                adam_workflow::StepError::fatal(
                    "The completed Session step's usage handoff could not be verified.",
                )
            });
        }
        if let Some(publication) = publication
            && let Err(error) = publication.finish_models(handoff).await
        {
            return Err(retained_result_failure(&error));
        }
        let result = result.map_err(|error| turn_step_failure(&error, step))?;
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
        let value = super::turn_step_codec::encode_result(step, &result, native_result)
            .await
            .map_err(|error| retained_result_failure(&error))?;
        checkpoint
            .save_complete(value.clone())
            .await
            .map_err(|error| retained_result_failure(&error))?;
        *result_cache.lock() = Some((value.clone(), result));
        Ok(value)
    })
}

/// What an in-flight wait observed.
#[derive(Clone, Serialize, Deserialize)]
enum RuntimeEvent {
    RuntimeActionResult(Vec<RuntimeActionResult>),
    Workflow(WorkflowToolRunMessage),
    Cancelled,
    InputRouted,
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
        crate::durable_session_store::validate_legacy_usage_obligations(&read_durable_session(
            cursor.session_state(),
        )?)?;
        if crate::allowance_top_up::top_up_parent(cursor.serialized_context()).is_some() {
            return Err(SessionError::UnsupportedCheckpoint);
        }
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
        let turn = Arc::new(ActiveTurn::new(
            &self.inbox,
            cursor,
            caller_call_id,
            owner,
            queue.admitted_keys(),
            payload
                .as_ref()
                .is_some_and(|payload| payload.control.is_some()),
        ));
        let outcome = self.run_turn_steps(&turn, cursor, queue, payload).await?;
        // A clear accepted during a runtime wait may have cancelled the waiter before the
        // queue was drained. Admit it before outer cancellation settlement retires routes.
        self.admit_boundary(&turn, cursor, queue).await?;
        Ok(outcome)
    }

    pub(crate) async fn resume_turn(
        &self,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        saved: TurnCheckpoint,
        payload: Option<TurnStepPayload>,
    ) -> SessionResult<TurnOutcome> {
        // The saved position does not say in which order its input was chosen, but only an earlier
        // build put another speaker's text there for a turn that runs.
        let running = turn_principal::serialized_turn_principal(cursor.serialized_context())?;
        let payload = payload.map(|payload| TurnStepPayload {
            recorded_together: payload.delivery.as_ref().is_some_and(|delivery| {
                turn_principal::has_another_speakers_text(running.as_ref(), delivery)
            }),
            ..payload
        });
        let turn = Arc::new(ActiveTurn::from_checkpoint(
            &self.inbox,
            cursor,
            queue,
            saved,
        )?);
        let outcome = self.run_turn_steps(&turn, cursor, queue, payload).await?;
        self.admit_boundary(&turn, cursor, queue).await?;
        Ok(outcome)
    }

    async fn run_turn_steps(
        &self,
        turn: &Arc<ActiveTurn>,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        payload: Option<TurnStepPayload>,
    ) -> SessionResult<TurnOutcome> {
        let mut next_step_input = payload;
        loop {
            turn.speaker_order.reset();
            super::continuation::checkpoint_turn(
                &self.ctx,
                cursor,
                queue,
                &self.inbox,
                turn.clone(),
                next_step_input.clone(),
            )
            .await?;
            let before_step_context = cursor.serialized_context().clone();
            let step_input = cursor.create_step_input(
                next_step_input.clone(),
                Some(turn.abort.clone()),
                Some(turn.steering.lock().clone()),
            );
            let (result, completed_source): (DurableStepResult, _) =
                match self.run_turn_step(step_input.clone()).await {
                    Ok(value) => value,
                    Err(error) => {
                        let failed_id = match &error {
                            SessionError::Other(inner) => match inner
                                .downcast_ref::<adam_workflow::WorkflowError>()
                            {
                                Some(adam_workflow::WorkflowError::StepFailed {
                                    step_id,
                                    error,
                                }) if error.code.as_deref() == Some("STEP_RETRIES_EXHAUSTED") => {
                                    Some(step_id.clone())
                                }
                                _ => None,
                            },
                            _ => None,
                        };
                        let Some(failed_id) = failed_id else {
                            return Err(error);
                        };
                        if self.deps.step_runner.is_some()
                            || step_input
                                .input
                                .as_ref()
                                .is_some_and(|input| input.control.is_some())
                        {
                            return Err(error);
                        }
                        super::interrupted_turn::recover(self, step_input, failed_id).await?
                    }
                };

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
                crate::tasks::parent::delegate::publish_committed_task_receipts_with_source(
                    cursor,
                    self.children.as_ref(),
                    super::event_sink::HookTurnCancellation::Active {
                        turn_id: turn.expected_turn_id.clone(),
                        abort: turn.abort.clone(),
                    },
                    result.fields.background_tasks.as_deref().unwrap_or(&[]),
                    Some(&completed_source),
                )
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
            if let DurableStepAction::HeldAuthorization {
                turn_id,
                attempt_ids,
                owners,
            } = &result.action
            {
                let durable = read_durable_session(cursor.session_state())?;
                let session = adam_harness::types::HarnessSession {
                    session_id: durable.session_id,
                    state: durable.state,
                    ..Default::default()
                };
                let live =
                    adam_harness::prompt_selection::authorization_hold_for_turn(&session, turn_id)?
                        .ok_or_else(|| {
                            SessionError::message("The held sign-in is no longer live.")
                        })?;
                if turn.maintenance
                    || turn.expected_turn_id != *turn_id
                    || live.attempt_ids != *attempt_ids
                    || live.owners != *owners
                    || !super::held_request_admission::request_owners_verified(
                        &session,
                        owners,
                        &self.ctx.run_id(),
                    )
                {
                    return Err(SessionError::message(
                        "Sign-in hold requires its exact native publication owner.",
                    ));
                }
            }
            // A journaled hold carries selectors, not authority. Check the exact live owner and
            // every native publication cut before admitting/forwarding any queued answer.
            if let DurableStepAction::HeldQuestion {
                turn_id,
                request_ids,
                owners,
            }
            | DurableStepAction::HeldApproval {
                turn_id,
                request_ids,
                owners,
            } = &result.action
            {
                let kind = if matches!(result.action, DurableStepAction::HeldApproval { .. }) {
                    adam_protocol::InputRequestKind::ToolApproval
                } else {
                    adam_protocol::InputRequestKind::Question
                };
                self.verify_request_hold(
                    turn,
                    cursor.session_state(),
                    turn_id,
                    request_ids,
                    owners,
                    kind,
                )?;
            }
            super::delivery_settlement::settle_completed(
                &self.ctx,
                super::delivery_publication::enabled(cursor.serialized_context()),
                completed_source,
            )
            .await?;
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
                DurableStepAction::HeldQuestion { .. }
                | DurableStepAction::HeldApproval { .. }
                | DurableStepAction::HeldAuthorization { .. } => {
                    if !matches!(result.action, DurableStepAction::HeldAuthorization { .. })
                        && !self
                            .capabilities
                            .as_ref()
                            .is_some_and(SessionCapabilities::can_request_input)
                        && !has_delegated_caller_context(cursor.serialized_context())
                    {
                        return Err(SessionError::message(NO_INPUT_CAPABILITY_ERROR_MESSAGE));
                    }
                    let Some(input) = self.wait_for_held_input(turn, cursor, queue).await? else {
                        return self.finish_cancelled_turn(cursor).await;
                    };
                    next_step_input = Some(input);
                }
                DurableStepAction::Park { pending, settled } => {
                    if let Some(pending_call_ids) = pending_call_ids {
                        // Keep owner coordination state off the already deep session/body
                        // stack; workflow sign-in callbacks resume through this same turn.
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
                        next_step_input = Some(
                            self.input_after_runtime_wait(turn, cursor, queue, runtime_results)
                                .await?,
                        );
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
                    let steering = self.take_steering(turn, cursor, queue).await?;
                    next_step_input = steering;
                }
                DurableStepAction::Cancelled => unreachable!("handled above"),
            }
        }
    }

    fn verify_request_hold(
        &self,
        turn: &ActiveTurn,
        state: &crate::durable_session_store::DurableSessionState,
        turn_id: &str,
        request_ids: &[String],
        owners: &[String],
        kind: adam_protocol::InputRequestKind,
    ) -> SessionResult<()> {
        if turn.maintenance || turn.expected_turn_id != turn_id {
            return Err(SessionError::message(
                "Input hold does not belong to this active turn.",
            ));
        }
        let durable = read_durable_session(state)?;
        let session = adam_harness::types::HarnessSession {
            session_id: durable.session_id,
            state: durable.state,
            ..Default::default()
        };
        let (live_requests, live_owners) = match kind {
            adam_protocol::InputRequestKind::Question => {
                let live =
                    adam_harness::prompt_selection::question_hold_for_turn(&session, turn_id)?
                        .ok_or_else(|| {
                            SessionError::message("The held question is no longer live.")
                        })?;
                (live.request_ids, live.owners)
            }
            adam_protocol::InputRequestKind::ToolApproval => {
                let live =
                    adam_harness::prompt_selection::approval_hold_for_turn(&session, turn_id)?
                        .ok_or_else(|| {
                            SessionError::message("The held approval is no longer live.")
                        })?;
                (live.request_ids, live.owners)
            }
            _ => {
                return Err(SessionError::message(
                    "This request cannot hold the active turn.",
                ));
            }
        };
        if live_requests != request_ids
            || live_owners != owners
            || !super::held_request_admission::request_owners_verified(
                &session,
                owners,
                &self.ctx.run_id(),
            )
        {
            return Err(SessionError::message(
                "Input hold requires the exact native publication owner.",
            ));
        }
        Ok(())
    }

    /// Human input waits inside its actual owner. The existing queue retains foreign/early text
    /// and the existing routing path publishes hooks before any descendant answer transport.
    fn wait_for_held_input<'a>(
        &'a self,
        turn: &'a ActiveTurn,
        cursor: &'a mut SessionStateCursor,
        queue: &'a mut SessionInputQueue,
    ) -> futures::future::BoxFuture<'a, SessionResult<Option<TurnStepPayload>>> {
        // Admission/routing are large futures. Keep them outside the enclosing turn's
        // stack frame, including unoptimized development builds with ordinary thread stacks.
        Box::pin(async move {
            loop {
                if turn.abort.is_cancelled() {
                    return Ok(None);
                }
                Box::pin(self.admit_boundary(turn, cursor, queue)).await?;
                Box::pin(self.route_admitted_to_children(turn, cursor, queue)).await?;
                if turn.abort.is_cancelled() {
                    return Ok(None);
                }
                queue.bind_current_hold(&adam_harness::types::HarnessSession {
                    session_id: cursor.session_state().session_id.clone(),
                    state: cursor.session_state().session().state.clone(),
                    ..Default::default()
                });
                if let Some(payloads) = queue.take_bound_authorizations() {
                    return Ok(Some(TurnStepPayload::delivery(
                        adam_protocol::DeliverHookPayload {
                            payloads,
                            ..Default::default()
                        },
                    )));
                }
                // Text without an answer withdraws the request this turn waits for. A message
                // stored right behind it may be the answer, and the inbox is reading it now:
                // how fast it is read must not decide whether the answer counts. Histories from
                // before this wait took the text at once and are replayed that way.
                let only_text = queue.has_only_text(&turn.admitted.lock());
                if only_text
                    && self.inbox.is_classifying()
                    && let Some(mark) = self.ctx.order_mark(READ_BEFORE_WITHDRAWAL)
                {
                    self.inbox.with_pump(mark).await?;
                    let Some(payload) = self.inbox.next_received().await? else {
                        return Err(SessionError::message(
                            "Session inbox closed before the held request settled.",
                        ));
                    };
                    Box::pin(self.admit(turn, cursor, queue, &payload)).await?;
                    continue;
                }
                if let Some(input) = Box::pin(self.take_steering(turn, cursor, queue)).await? {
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
                    Box::pin(self.admit(turn, cursor, queue, &payload)).await?;
                    continue;
                };
                match event {
                    RuntimeEvent::Cancelled => return Ok(None),
                    RuntimeEvent::InputRouted => {}
                    RuntimeEvent::RuntimeActionResult(incoming) => {
                        let accepted =
                            self.accept_runtime_results(cursor.session_state(), incoming);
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
                        match Box::pin(self.handle_active_workflow_message(cursor, &message, turn)).await?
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
        })
    }

    /// Runs one durable turn step.
    ///
    /// The step is journaled: its serializable half (the payload, the serialized context and the
    /// session checkpoint) is the step input, and the durable result is memoized, so a worker
    /// that dies mid-turn replays the committed result instead of re-running the model call. The
    /// abort and steering signals stay process-local and are re-attached on each attempt.
    fn run_turn_step(
        &self,
        input: TurnStepInput,
    ) -> futures::future::BoxFuture<
        '_,
        SessionResult<(
            DurableStepResult,
            adam_workflow::store::SessionCompletedSource,
        )>,
    > {
        Box::pin(async move {
            let journal = TurnStepJournalInput::from(&input);
            let payload = super::turn_step_codec::encode_input(&self.ctx, &input)?;
            let deps = self.deps.clone();
            let abort = input.abort.clone();
            let steering = input.steering.clone();
            let workflow_ctx = self.ctx.clone();
            let session_id = self.session_id.clone();
            let source_input = payload.clone();
            let expected_input = payload.clone();
            let result_cache: CompletedTurnValue = Arc::new(Mutex::new(None));
            let step_result_cache = result_cache.clone();
            let pending_step = self.ctx.step("turnStep", payload, move |step, payload| {
                let deps = deps.clone();
                let abort = abort.clone();
                let steering = steering.clone();
                let workflow_ctx = workflow_ctx.clone();
                let session_id = session_id.clone();
                let mut journal = journal.clone();
                let expected_input = expected_input.clone();
                let result_cache = step_result_cache.clone();
                async move {
                    let deps = TurnStepDependencies {
                        tool_channel_engine: Some(step.engine().clone()),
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
                    if payload != expected_input {
                        return Err(adam_workflow::StepError::fatal("The saved turn input changed before execution."));
                    }
                    let checkpoint =
                        super::turn_step_checkpoint::TurnStepCheckpoint::open(&step, &payload)
                            .await
                            .map_err(|error| retained_result_failure(&error))?;
                    if let Some(value) = checkpoint
                        .load_complete()
                        .await
                        .map_err(|error| turn_step_failure(&error, &step))?
                    {
                        return Ok(value);
                    }
                    let handoff_result = crate::usage_handoff::UsageHandoff::open(
                        &workflow_ctx,
                        &step,
                        &payload,
                        &journal.session_state.session_id,
                    )
                    .await;
                    if handoff_result.as_ref().is_err_and(|error| error.is_effect_outcome_unknown()) {
                        checkpoint.interrupt_prior_evaluations().await
                            .map_err(|error| retained_result_failure(&error))?;
                    }
                    let handoff = handoff_result.map_err(|error| {
                        if error.is_execution_ownership_lost() {
                            adam_workflow::StepError::OwnershipLost
                        } else if matches!(error, SessionError::EffectOutcomeUnknown) {
                            adam_workflow::StepError::FatalStructured(Box::new(
                                adam_workflow::StructuredError::new(error.to_string())
                                    .with_code("SESSION_EFFECT_OUTCOME_UNKNOWN")
                                    .with_name("SESSION_EFFECT_OUTCOME_UNKNOWN")
                            ))
                        } else {
                            adam_workflow::StepError::fatal(
                                "The prior Session usage handoff could not be verified.",
                            )
                        }
                    })?;
                    checkpoint.begin_evaluation().await
                        .map_err(|error| retained_result_failure(&error))?;
                    let held_answers =
                        adam_harness::approval_delivery_coordinator::held_answer_carriers(
                            journal.session_state.session_state(),
                        );
                    let publication = super::delivery_publication::DeliveryCapture::prepare(
                        &step,
                        &payload,
                        journal
                            .input
                            .as_ref()
                            .map(|input| input.delivery_origins.as_slice())
                            .unwrap_or_default(),
                        // Built-in execution selects consumption after its actual adapter pass.
                        // A custom native runner retains its existing pre-run input contract.
                        deps.step_runner.is_some() && !journal
                            .input
                            .as_ref()
                            .is_some_and(|input| input.control.is_some()),
                        &held_answers,
                    )
                    .await
                    .map_err(super::delivery_publication::step_error)?;
                    let progress = super::turn_step_progress::ProgressJournal::open(&step, &payload)
                        .await.map_err(|error| retained_result_failure(&error))?;
                    let resumed = progress.resume().await.map_err(|error| retained_result_failure(&error))?;
                    let capture = super::turn_step_progress::ProgressCapture::default();
                    let original_session =
                        read_durable_session(&journal.session_state).map_err(|_| {
                            adam_workflow::StepError::fatal(
                                "The original Session usage checkpoint is invalid.",
                            )
                        })?;
                    let approved_window =
                        adam_harness::turn_tag_state::approved_session_usage_window(
                            original_session.state.as_ref(),
                        )
                        .map_err(|_| {
                            adam_workflow::StepError::fatal(
                                "The original Session usage window is invalid.",
                            )
                        })?;
                    // open verified the immutable native payload; bind its baseline BEFORE failed
                    // attempts are adopted. This hint grants nothing until owned Continue resolves.
                    let handoff = handoff.with_usage_window(approved_window);
                    if let Some(resumed) = resumed {
                        super::interrupted_turn::ensure_no_published_outcome(
                            &deps.session_writable, &resumed,
                        ).await.map_err(|error| retained_result_failure(&error))?;
                        journal.session_state = resumed.fields.session_state;
                        journal.serialized_context = resumed.fields.serialized_context;
                        // The private applied projection already retained the adapted/staged
                        // input and paid usage. Never invoke delivery or credit those twice.
                        journal.input = None;
                    } else {
                        journal.session_state = handoff.adopt(&journal.session_state).map_err(|_| {
                            adam_workflow::StepError::fatal("The prior Session usage handoff does not belong to this checkpoint.")
                        })?;
                    }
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
                    let usage_capture = match &publication {
                        Some(publication) => handoff
                            .capture()
                            .clone()
                            .with_delivery_decision_sink(std::sync::Arc::new(publication.clone())),
                        None => handoff.capture().clone(),
                    };
                    let run = async {
                        match &deps.step_runner {
                            Some(runner) => runner(input).await,
                            None => Box::pin(run_session_step(&input, &deps, &workflow_ctx)).await,
                        }
                    };
                    let result = capture.scope(usage_capture.scope(run)).await;
                    finish_turn_step_result(
                        &step,
                        &handoff,
                        &checkpoint,
                        &progress,
                        &capture,
                        publication.as_ref(),
                        prior_title,
                        result,
                        super::turn_step_codec::has_native_input(&payload),
                        result_cache,
                    )
                    .await
                }
            });
            let source_step_id = pending_step.step_id().to_owned();
            let value = self.inbox.with_pump(pending_step).await?;
            let source = adam_workflow::store::SessionCompletedSource {
                proof: None,
                step_id: source_step_id,
                input: source_input,
                output: value.clone(),
            };
            let warm = result_cache
                .lock()
                .take()
                .filter(|(wire, _)| wire == &value);
            let result = if let Some((_, result)) = warm {
                result
            } else if self.ctx.supports_session_continuations() {
                self.ctx
                    .read_session_state(move |store, run_id| async move {
                        super::turn_step_codec::decode_result(store.as_ref(), &run_id, value)
                            .await
                            .map_err(|error| adam_workflow::WorldError::Storage(error.to_string()))
                    })
                    .await?
            } else {
                serde_json::from_value(value)?
            };
            Ok((result, source))
        })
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

    // Complete runtime result/input joining in its own polling frame. Task input routing can
    // carry a large future and must not inflate every existing held workflow's turn frame.
    fn input_after_runtime_wait<'a>(
        &'a self,
        turn: &'a ActiveTurn,
        cursor: &'a mut SessionStateCursor,
        queue: &'a mut SessionInputQueue,
        runtime: RuntimeWaitResult,
    ) -> futures::future::BoxFuture<'a, SessionResult<TurnStepPayload>> {
        Box::pin(async move {
            let input = if runtime.waited_for_tasks {
                match self
                    .take_task_wait_input(turn, cursor, queue, &runtime.task_deliveries)
                    .await?
                {
                    Some(input) => input,
                    None => self
                        .take_steering(turn, cursor, queue)
                        .await?
                        .unwrap_or_default(),
                }
            } else {
                self.take_steering(turn, cursor, queue)
                    .await?
                    .unwrap_or_default()
            };
            Ok(TurnStepPayload {
                runtime_results: Some(runtime.results),
                ..input
            })
        })
    }

    /// Dispatches the coordination batch and waits for every pending call to report.
    fn dispatch_and_wait<'a>(
        &'a self,
        turn: &'a ActiveTurn,
        cursor: &'a mut SessionStateCursor,
        queue: &'a mut SessionInputQueue,
        pending_call_ids: &'a [String],
        workflow_agents: &'a std::collections::BTreeMap<
            String,
            adam_definitions::tool::WorkflowAgentMetadata,
        >,
    ) -> futures::future::BoxFuture<'a, SessionResult<Option<RuntimeWaitResult>>> {
        // Construct the coordination future in this separate frame, then poll only its heap
        // allocation beneath the session loop. Boxing at an async call site still reserves
        // the large construction temporary in that caller's unoptimized poll frame.
        Box::pin(async move {
            let owner = WorkflowToolRunOwner {
                inbox: session_inbox_hook_token(&session_command_hook_token(&self.session_id)),
            };
            let (mut task_waits, mut wait_errors) = TaskWaits::start(&self.ctx, cursor).await?;
            let waited_for_tasks = task_waits.requested;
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
            results.append(&mut wait_errors);
            let mut accepted_at_ms_by_call_id = std::collections::BTreeMap::new();
            let now_ms = self.ctx.now().timestamp_millis();
            for result in &results {
                accepted_at_ms_by_call_id.insert(result.call_id().to_string(), now_ms);
            }

            let mut interrupted_runs = BTreeSet::new();
            loop {
                if waited_for_tasks {
                    task_waits.capture_deliveries(queue);
                    self.route_admitted_to_children(turn, cursor, queue).await?;
                    let interrupted = Box::pin(self.has_steering(turn, cursor, queue)).await?;
                    let ready = task_waits.resolve_ready(&self.ctx, cursor, queue, interrupted)?;
                    for result in &ready {
                        accepted_at_ms_by_call_id.insert(
                            result.call_id().to_string(),
                            self.ctx.now().timestamp_millis(),
                        );
                    }
                    results.extend(ready);
                }
                if let Some(ready) =
                    resolve_runtime_action_results_for_call_ids(pending_call_ids, &results)
                {
                    return Ok(Some(RuntimeWaitResult {
                        waited_for_tasks,
                        task_deliveries: task_waits.eligible_deliveries(cursor, queue)?,
                        results: RuntimeActionResultStepInput {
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
                        },
                    }));
                }
                // Human answers route first. Only the remaining owner's model message can
                // interrupt unfinished execute calls; session-owned Tasks are never selected.
                if !waited_for_tasks {
                    self.route_admitted_to_children(turn, cursor, queue).await?;
                }
                if Box::pin(self.has_steering(turn, cursor, queue)).await? {
                    let runs = adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs(
                        cursor.session_state().session_state(),
                        Some(&turn.expected_turn_id),
                    )
                    .map_err(|error| SessionError::message(error.to_string()))?;
                    for run in runs {
                        if pending_call_ids.contains(&run.call_id)
                            && !results.iter().any(|result| result.call_id() == run.call_id)
                            && interrupted_runs.insert(run.address.run_id.clone())
                        {
                            // Do not wait for cancellation settlement: an open ask needs this
                            // same owner to process its withdrawal and acknowledge it first.
                            crate::tools::workflow::interrupt::interrupt_workflow_tool_run(
                                &self.ctx,
                                &run.address,
                            )
                            .await?;
                        }
                    }
                }
                let event = if waited_for_tasks {
                    Box::pin(self.next_task_wait_event(turn, cursor, queue, &mut task_waits))
                        .await?
                } else {
                    // Preserve the existing workflow/child wait's polling depth. The task timer
                    // scheduler is needed only by actual native task_wait calls.
                    WaitEvent::Runtime(self.next_runtime_event(turn, cursor, queue).await?)
                };
                match event {
                    WaitEvent::Timeout(id) => {
                        task_waits.timed_out(&id)?;
                        continue;
                    }
                    WaitEvent::Runtime(RuntimeEvent::Cancelled) => return Ok(None),
                    WaitEvent::Runtime(RuntimeEvent::InputRouted) => {}
                    WaitEvent::Runtime(RuntimeEvent::RuntimeActionResult(incoming)) => {
                        let accepted =
                            self.accept_runtime_results(cursor.session_state(), incoming);
                        let accepted_at = self.ctx.now().timestamp_millis();
                        for result in &accepted {
                            accepted_at_ms_by_call_id
                                .insert(result.call_id().to_string(), accepted_at);
                        }
                        results.extend(accepted);
                    }
                    WaitEvent::Runtime(RuntimeEvent::Workflow(message)) => {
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
        })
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
            if turn.runtime_events.lock().is_empty() {
                return Ok(RuntimeEvent::InputRouted);
            }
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
                if let Some(receipt) = payload.receipt() {
                    super::delivery_publication::settle_cancel_command(
                        input.ctx,
                        super::delivery_publication::enabled(input.cursor.serialized_context()),
                        &receipt.receipt_id,
                        cancels_turn(payload.payload(), &turn.expected_turn_id),
                    )
                    .await?;
                }
            }
            SessionAdmission::Consumed => {}
        }
        Ok(())
    }

    /// Whether text that may join this turn waits, so that running tools make way for it.
    async fn has_steering(
        &self,
        turn: &ActiveTurn,
        cursor: &SessionStateCursor,
        queue: &SessionInputQueue,
    ) -> SessionResult<bool> {
        let owner = turn.principal(cursor)?;
        let waits = |speakers| {
            queue.has_steering_message(
                &turn.admitted.lock(),
                turn.caller_call_id.as_deref(),
                owner.as_ref(),
                speakers,
            )
        };
        if waits(Speakers::Apart) {
            return Ok(true);
        }
        Ok(waits(Speakers::Together)
            && turn.speaker_order.choose(&self.ctx, &self.inbox).await? == Speakers::Together)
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
            let owner = turn.principal(cursor)?;
            let caller = turn.caller_call_id.as_deref();
            let speakers = if queue.steering_depends_on_speakers(&admitted, caller, owner.as_ref())
            {
                turn.speaker_order.choose(&self.ctx, &self.inbox).await?
            } else {
                Speakers::Apart
            };
            let Some(selection) =
                queue.take_steering_with(&admitted, caller, owner.as_ref(), speakers)?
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
            let publication = cursor.event_publication();
            let routed = self
                .children
                .route_deliver_to_children(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    delivery,
                    &queue.native_receipts_for_admission(sequence),
                    publication.clone(),
                )
                .await?;
            cursor.apply(routed.transition()).await?;
            if let Some(source) = publication.completed_relay_source() {
                cursor.publish_completed_relay_answers(source).await?;
            }
            match routed {
                RoutedDelivery::CancelTurn { .. } => {
                    queue.replace_delivery(sequence, None);
                    turn.admitted.lock().remove(&sequence);
                    turn.abort.cancel();
                    return Ok(());
                }
                RoutedDelivery::Remainder { remainder, .. } => {
                    let consumed = remainder.is_none();
                    queue.replace_delivery_with_indices(
                        sequence,
                        remainder,
                        publication.remainder_indices().as_deref(),
                    )?;
                    if consumed {
                        turn.admitted.lock().remove(&sequence);
                    }
                }
            }
        }
        Ok(())
    }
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
pub(crate) struct ActiveTurn {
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
    speaker_order: SpeakerOrder,
    _interrupts: InboxSubscription,
    _deliveries: Mutex<Option<InboxSubscription>>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TurnCheckpoint {
    aborted: bool,
    steering_cancelled: bool,
    admitted: BTreeSet<u64>,
    routed_to_children: BTreeSet<u64>,
    runtime_events: Vec<RuntimeEvent>,
    expected_turn_id: String,
    maintenance: bool,
    caller_call_id: Option<String>,
    owner: Option<SessionAuthContext>,
    has_proxy_input_requests: bool,
}

impl ActiveTurn {
    pub(crate) fn checkpoint(&self) -> TurnCheckpoint {
        TurnCheckpoint {
            aborted: self.abort.is_cancelled(),
            steering_cancelled: self.steering.lock().is_cancelled(),
            admitted: self.admitted.lock().clone(),
            routed_to_children: self.routed_to_children.lock().clone(),
            runtime_events: self.runtime_events.lock().clone(),
            expected_turn_id: self.expected_turn_id.clone(),
            maintenance: self.maintenance,
            caller_call_id: self.caller_call_id.clone(),
            owner: self.owner.clone(),
            has_proxy_input_requests: self.has_proxy_input_requests,
        }
    }

    fn from_checkpoint(
        inbox: &SessionInbox,
        cursor: &SessionStateCursor,
        queue: &SessionInputQueue,
        saved: TurnCheckpoint,
    ) -> SessionResult<Self> {
        if saved.expected_turn_id != active_turn_id(&cursor.session_state().emission_state)
            || saved.has_proxy_input_requests != cursor.session_state().has_proxy_input_requests
        {
            return Err(SessionError::message(
                "The saved active turn does not match this conversation.",
            ));
        }
        let turn = Self::new(
            inbox,
            cursor,
            saved.caller_call_id,
            saved.owner,
            queue.admitted_keys(),
            saved.maintenance,
        );
        if saved.aborted {
            turn.abort.cancel();
        }
        if saved.steering_cancelled {
            turn.steering.lock().cancel();
        }
        *turn.admitted.lock() = saved.admitted;
        *turn.routed_to_children.lock() = saved.routed_to_children;
        *turn.runtime_events.lock() = saved.runtime_events;
        Ok(turn)
    }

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
            speaker_order: SpeakerOrder::default(),
            _interrupts: interrupts,
            _deliveries: Mutex::new(None),
        };
        let subscription = turn.subscribe_deliveries(inbox, steering);
        *turn._deliveries.lock() = Some(subscription);
        turn
    }

    /// Whose messages may join this turn. After an earlier build took another speaker's text into
    /// it, the turn has that speaker's rights, and only their messages may join it from then on.
    fn principal(&self, cursor: &SessionStateCursor) -> SessionResult<Option<SessionAuthContext>> {
        let running = turn_principal::serialized_turn_principal(cursor.serialized_context())?;
        Ok(
            if turn_principal::differs_only_by_speaker(self.owner.as_ref(), running.as_ref()) {
                running
            } else {
                self.owner.clone()
            },
        )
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
pub(crate) fn has_delegated_caller_context(serialized_context: &adam_protocol::JsonObject) -> bool {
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
