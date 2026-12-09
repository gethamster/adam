//! The session loop (`execution/session/program.ts`).
//!
//! The owner runs turns inline: it waits on its inbox for the next actionable input, runs a turn,
//! settles the caller, and waits again. Every state transition goes through the cursor so the
//! hook set stays claimed, and the loop's only exits are a terminal `done`, an expiry, or a
//! failure.

use std::sync::Arc;

use adam_protocol::{RunMode, TurnCaller};
use adam_workflow::{RunWritable, WorkflowCtx};

use crate::child_session_runtime::{
    CallerLifecycle, ChildSessionRuntime, NotifyTurnCallerInput, SessionStateTransition,
};
use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};
use crate::session::entry_input::WorkflowEntryResult;
use crate::session::finalization::{
    SessionFinalizationContext, SessionTerminalOutcome, finalize_session,
    finalize_session_on_cursor, safe_outer_workflow_error, terminal_error_payload,
    terminate_child_sessions_step,
};
use crate::session::input_queue::{SessionControl, SessionInputQueue};
use crate::session::next_input::{NextTurnInstruction, NextTurnOptions, next_turn_delivery};
use crate::session::state_cursor::SessionStateCursor;
use crate::session::timeout_control::SessionTimeoutControl;
use crate::session::turn::SessionExecution;
use crate::session::turn_step::TurnStepDependencies;
use crate::session::turn_step_types::{TurnOutcome, TurnStepControl, TurnStepPayload};
use crate::session_inbox::SessionInbox;

/// One prepared owner, ready to run its session.
pub struct SessionBoot {
    pub caller: Option<TurnCaller>,
    pub capabilities: Option<adam_protocol::SessionCapabilities>,
    pub initial_input: Option<adam_protocol::DeliverHookPayload>,
    /// Parks on the inbox before any session-scoped lifecycle work.
    pub await_first_message: bool,
    pub mode: RunMode,
    pub serialized_context: adam_protocol::JsonObject,
    pub session_id: String,
    pub session_state: DurableSessionState,
    pub session_timeout_deadline: Option<chrono::DateTime<chrono::Utc>>,
    pub session_writable: RunWritable,
    pub children: Arc<dyn ChildSessionRuntime>,
    pub deps: TurnStepDependencies,
}

/// Mutable facts the crash path needs that do not live in the state cursor.
struct SessionProgress {
    /// Delegated caller whose awaited reply is still unsettled.
    caller: Option<TurnCaller>,
    terminal_emitted: bool,
    /// Last dispatched turn; a crash between turns is attributed to it.
    turn_id: Option<String>,
    timeout: Option<SessionTimeoutControl>,
}

/// Runs one prepared owner against its session's existing stream.
pub async fn run_prepared_session(
    ctx: &WorkflowCtx,
    boot: SessionBoot,
    inbox: SessionInbox,
) -> SessionResult<WorkflowEntryResult> {
    let mut cursor = SessionStateCursor::new(
        inbox.clone(),
        boot.session_writable.clone(),
        boot.serialized_context.clone(),
        boot.session_state.clone(),
    );
    let mut progress = SessionProgress {
        caller: boot.caller.clone(),
        terminal_emitted: false,
        turn_id: None,
        timeout: boot
            .session_timeout_deadline
            .map(|deadline| SessionTimeoutControl::idle(ctx.clone(), deadline, &boot.session_id)),
    };
    if ctx.supports_session_continuations() {
        cursor.enable_continuation();
    }
    if let Some(saved) = ctx.session_resume::<super::continuation::PreparedSession>() {
        let program = &saved.continuation.program;
        progress.caller = program.caller.clone();
        progress.turn_id = program.turn_id.clone();
        progress.timeout = program
            .timeout
            .clone()
            .map(|value| SessionTimeoutControl::from_checkpoint(ctx.clone(), value))
            .transpose()?;
        if let Some(scope) = cursor.continuation() {
            scope.update(program.clone());
        }
    }
    let children = boot.children.clone();
    // eve starts a reader per claimed hook that runs until disposal; running the whole loop
    // under the pump gives every step (not only `turnStep`) the same accept-on-arrival timing
    // for interrupts, steering observers and cross-address order.
    let loop_outcome = inbox
        .with_pump(run_session_loop(
            ctx,
            &boot,
            &mut cursor,
            &mut progress,
            &inbox,
        ))
        .await;
    inbox.dispose();

    match loop_outcome {
        Ok(outcome) => {
            let children_terminated =
                match terminate_child_sessions_step(ctx, &mut cursor, children.as_ref()).await {
                    Ok(()) => true,
                    Err(_) => {
                        tracing::error!("failed to terminate children of an ending session");
                        false
                    }
                };
            let final_context = cursor.serialized_context().clone();
            let final_state = cursor.session_state().clone();
            let result = finalize_session_on_cursor(
                &outcome,
                SessionFinalizationContext {
                    ctx,
                    caller: progress.caller.clone(),
                    serialized_context: &final_context,
                    session_state: Some(&final_state),
                    mode: boot.mode,
                    session_writable: &boot.session_writable,
                    children: children.as_ref(),
                    children_terminated,
                },
                &mut cursor,
            )
            .await;
            release_run_caches(ctx, result.is_ok());
            let result = result?;
            progress.terminal_emitted = true;
            Ok(result)
        }
        Err(error) => {
            if !progress.terminal_emitted {
                let payload = crate::workflow_errors::normalize_serializable_session_error(&error);
                let children_terminated = match terminate_child_sessions_step(
                    ctx,
                    &mut cursor,
                    children.as_ref(),
                )
                .await
                {
                    Ok(()) => true,
                    Err(error) => {
                        tracing::error!(%error, "failed to terminate the children of a failed session");
                        false
                    }
                };
                let final_context = cursor.serialized_context().clone();
                let final_state = cursor.session_state().clone();
                let finalized = finalize_session_on_cursor(
                    &SessionTerminalOutcome::Failed {
                        error: payload,
                        turn_id: progress.turn_id.clone(),
                    },
                    SessionFinalizationContext {
                        ctx,
                        caller: progress.caller.clone(),
                        serialized_context: &final_context,
                        session_state: Some(&final_state),
                        mode: boot.mode,
                        session_writable: &boot.session_writable,
                        children: children.as_ref(),
                        children_terminated,
                    },
                    &mut cursor,
                )
                .await;
                release_run_caches(ctx, finalized.is_ok());
                if error.is_effect_outcome_unknown() {
                    // An incomplete legacy terminal projection must not replace the actual
                    // unknown-effect diagnosis or turn it into permission to replay the request.
                    if let Err(finalization_error) = finalized {
                        tracing::error!(%finalization_error, "interrupted Session notification remains unresolved");
                    }
                    return Err(error);
                }
                finalized?;
            } else {
                // The terminal state is already out: the run ended, whatever failed after it.
                release_run_caches(ctx, true);
            }
            Err(safe_outer_workflow_error())
        }
    }
}

/// The terminal path for a boot that failed before the session loop could run.
pub async fn fail_session(
    ctx: &WorkflowCtx,
    serialized_context: &adam_protocol::JsonObject,
    session_state: Option<&DurableSessionState>,
    session_writable: &RunWritable,
    mode: RunMode,
    children: &dyn ChildSessionRuntime,
    error: String,
) -> SessionError {
    let caller = children
        .resolve_initial_turn_caller(serialized_context)
        .await
        .ok()
        .flatten();
    let outcome = SessionTerminalOutcome::Failed {
        error: terminal_error_payload(&error),
        turn_id: None,
    };
    let finalized = finalize_session(
        &outcome,
        SessionFinalizationContext {
            ctx,
            caller,
            serialized_context,
            session_state,
            mode,
            session_writable,
            children,
            children_terminated: false,
        },
    )
    .await;
    release_run_caches(ctx, finalized.is_ok());
    if let Err(error) = finalized {
        tracing::error!(%error, "failed to finalize a session that could not boot");
    }
    safe_outer_workflow_error()
}

async fn run_session_loop(
    ctx: &WorkflowCtx,
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    progress: &mut SessionProgress,
    inbox: &SessionInbox,
) -> SessionResult<SessionTerminalOutcome> {
    let resumed = ctx.session_resume::<super::continuation::PreparedSession>();
    let mut queue = resumed
        .as_ref()
        .map_or_else(SessionInputQueue::new, |saved| {
            SessionInputQueue::from_checkpoint(saved.continuation.queue.clone())
        });
    let execution = SessionExecution {
        capabilities: boot.capabilities,
        ctx: ctx.clone(),
        inbox: inbox.clone(),
        mode: boot.mode,
        session_id: boot.session_id.clone(),
        children: boot.children.clone(),
        deps: boot.deps.clone(),
    };
    if let Some(timeout) = progress.timeout.as_mut() {
        timeout.start().await?;
    }
    let mut turn_index = resumed
        .as_ref()
        .map_or(0, |saved| saved.continuation.program.turn_index);

    // Keep the active loop's large future out of its pump and workflow-entry carriers.
    let outcome = Box::pin(run_loop_body(
        ctx,
        boot,
        cursor,
        progress,
        inbox,
        &execution,
        &mut queue,
        &mut turn_index,
    ))
    .await;
    if let Some(timeout) = progress.timeout.as_mut() {
        timeout.dispose().await?;
    }
    outcome
}

/// Releases the session's verified journal prefix and the store's caches for this run, once its
/// finalization settled. `ended` says the session reached its terminal state: only then is the
/// run marked ended, so nothing keeps its prefix again. A run whose finalization failed may be
/// retried or resumed; it rebuilds once and keeps its prefix again.
fn release_run_caches(ctx: &WorkflowCtx, ended: bool) {
    let run_id = ctx.run_id();
    if ended {
        super::delivery_state::cache::end(&run_id);
    } else {
        super::delivery_state::cache::forget(&run_id);
    }
    ctx.release_run_caches();
}

#[allow(clippy::too_many_arguments)]
async fn run_loop_body(
    _ctx: &WorkflowCtx,
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    progress: &mut SessionProgress,
    inbox: &SessionInbox,
    execution: &SessionExecution,
    queue: &mut SessionInputQueue,
    turn_index: &mut u64,
) -> SessionResult<SessionTerminalOutcome> {
    let publication_enabled = super::delivery_publication::enabled(&boot.serialized_context);
    let resumed = _ctx.session_resume::<super::continuation::PreparedSession>();
    if resumed.is_none() && !boot.await_first_message {
        super::delivery_publication::admit(_ctx, publication_enabled, None, false).await?;
    }
    let initial_origins = if resumed.is_none() {
        super::delivery_publication::initial_origins(_ctx, publication_enabled).await?
    } else {
        Vec::new()
    };
    let mut action = if let Some(saved) = resumed {
        let outcome = execution
            .resume_turn(
                cursor,
                queue,
                saved.continuation.turn.clone(),
                saved.continuation.payload.clone(),
            )
            .await?;
        finish_turn(
            boot,
            cursor,
            progress,
            saved.continuation.program.opening_turn_id.clone(),
            outcome,
        )
        .await?
    } else if boot.await_first_message {
        match await_prewarmed_action(boot, cursor, progress, inbox, execution, queue, turn_index)
            .await?
        {
            None => return Ok(SessionTerminalOutcome::Expired),
            Some(action) => action,
        }
    } else {
        if let Some(key) = boot
            .initial_input
            .as_ref()
            .and_then(|delivery| delivery.idempotency_key.as_deref())
        {
            queue.remember_key(key);
        }
        let payload = boot.initial_input.clone().map(|delivery| TurnStepPayload {
            delivery: Some(delivery),
            delivery_origins: initial_origins,
            ..Default::default()
        });
        run_turn(
            boot, cursor, progress, execution, queue, turn_index, payload,
        )
        .await?
    };

    loop {
        if let TurnOutcome::Done { .. } = &action {
            return Ok(SessionTerminalOutcome::Done(action));
        }
        if action.is_cancelled() {
            let settled =
                settle_cancelled_turn_and_apply(&execution.ctx, boot, cursor, None).await?;
            let held =
                super::held_caller::HeldCaller::read(cursor.session_state().session_state())?
                    .is_some();
            // Reset ends the session. Keep its caller for terminal settlement instead of
            // publishing an ordinary cancelled-turn reply and letting the parent end first.
            if !queue.has_queued_reset() {
                let reported_held = progress.caller.is_some() && held;
                let settled = if reported_held {
                    Some(cursor.unreported_session_usage())
                } else {
                    settled
                };
                let caller = progress.caller.take();
                clear_held_caller(cursor).await?;
                execution
                    .children
                    .notify_cancelled_task_caller(caller, &boot.session_id, settled)
                    .await?;
                if reported_held {
                    cursor.take_session_usage_delta();
                }
            }
        } else if let TurnOutcome::Park {
            settled: Some(settled),
            ..
        } = &action
            && settled.notify_caller != Some(false)
            && let Some(caller) = progress.caller.take()
        {
            clear_held_caller(cursor).await?;
            execution
                .children
                .notify_turn_caller(NotifyTurnCallerInput {
                    caller,
                    lifecycle: CallerLifecycle::Parked,
                    session_id: boot.session_id.clone(),
                    settled: settled.clone(),
                })
                .await?;
        }

        // An open authorization challenge must not wedge the session: ordinary deliveries keep
        // starting normal turns while the challenge waits for its callback. The pending challenge
        // survives intervening turns because every park re-derives the attempt ids from state.
        let expected_attempt_ids = match &action {
            TurnOutcome::Park {
                authorization_attempt_ids: Some(ids),
                ..
            } => ids.iter().cloned().collect(),
            _ => Default::default(),
        };
        let next = next_parked_activity(
            boot,
            cursor,
            queue,
            execution,
            inbox,
            expected_attempt_ids,
            &mut progress.timeout,
        )
        .await?;
        match next {
            NextTurnInstruction::AuthorizationResume { payloads } => {
                action = run_turn(
                    boot,
                    cursor,
                    progress,
                    execution,
                    queue,
                    turn_index,
                    Some(TurnStepPayload::delivery(
                        adam_protocol::DeliverHookPayload {
                            payloads,
                            ..Default::default()
                        },
                    )),
                )
                .await?;
            }
            NextTurnInstruction::Control(SessionControl::Expired)
            | NextTurnInstruction::Control(SessionControl::Reset)
            | NextTurnInstruction::Closed => {
                return Ok(SessionTerminalOutcome::Expired);
            }
            NextTurnInstruction::Control(SessionControl::Clear) => {
                // Work may have committed while the interrupted step unwound, or while clear
                // waited behind maintenance. Reconcile the current native owners once more.
                crate::tasks::parent::hitl_proxy_steps::withdraw_clear_interactions(
                    &execution.ctx,
                    cursor,
                )
                .await?;
                crate::cancel_indexed_session_tasks_step::cancel_session_work_for_clear(
                    &execution.ctx,
                    cursor,
                    execution.children.as_ref(),
                )
                .await?;
                queue.discard_cleared_task_notifications(cursor.session_state().session_state())?;
                let control_origins = queue.take_control_origins(SessionControl::Clear);
                action = run_turn(
                    boot,
                    cursor,
                    progress,
                    execution,
                    queue,
                    turn_index,
                    Some(TurnStepPayload {
                        control: Some(TurnStepControl::Clear),
                        delivery_origins: control_origins,
                        ..Default::default()
                    }),
                )
                .await?;
            }
            NextTurnInstruction::Control(SessionControl::Compact) => {
                let control_origins = queue.take_control_origins(SessionControl::Compact);
                action = run_turn(
                    boot,
                    cursor,
                    progress,
                    execution,
                    queue,
                    turn_index,
                    Some(TurnStepPayload {
                        control: Some(TurnStepControl::Compact),
                        delivery_origins: control_origins,
                        ..Default::default()
                    }),
                )
                .await?;
            }
            NextTurnInstruction::CancelTurn {
                held_signin_turn_id,
            } => {
                execution
                    .children
                    .cancel_descendant_turns(cursor.serialized_context(), cursor.session_state())
                    .await?;
                let usage = settle_cancelled_turn_and_apply(
                    &execution.ctx,
                    boot,
                    cursor,
                    held_signin_turn_id.as_deref(),
                )
                .await?;
                if super::held_caller::HeldCaller::read(cursor.session_state().session_state())?
                    .is_some()
                    && !queue.has_queued_reset()
                {
                    let reported_held = progress.caller.is_some();
                    let usage = if reported_held {
                        Some(cursor.unreported_session_usage())
                    } else {
                        usage
                    };
                    let caller = progress.caller.take();
                    clear_held_caller(cursor).await?;
                    execution
                        .children
                        .notify_cancelled_task_caller(caller, &boot.session_id, usage)
                        .await?;
                    if reported_held {
                        cursor.take_session_usage_delta();
                    }
                }
                if let Some(timeout) = progress.timeout.as_mut() {
                    timeout.record_activity();
                }
                // Re-enter with `settled` cleared: the parked answer was already delivered to its
                // caller before this wait.
                action = TurnOutcome::Park {
                    authorization_attempt_ids: match &action {
                        _ if held_signin_turn_id.is_some() => {
                            adam_harness::authorization::get_pending_authorization(
                                cursor.session_state().session_state(),
                            )
                            .map(|pending| {
                                pending
                                    .challenges
                                    .into_iter()
                                    .filter_map(|challenge| challenge.attempt_id)
                                    .collect()
                            })
                        }
                        TurnOutcome::Park {
                            authorization_attempt_ids,
                            ..
                        } => authorization_attempt_ids.clone(),
                        _ => None,
                    },
                    cancelled: None,
                    settled: None,
                };
            }
            NextTurnInstruction::Turn(selection) => {
                if let Some(caller) = &selection.delivery.caller {
                    if let Some(held) = super::held_caller::HeldCaller::read(
                        cursor.session_state().session_state(),
                    )? && held.caller != *caller
                    {
                        return Err(SessionError::message(
                            "A different caller bypassed held reply admission.",
                        ));
                    }
                    progress.caller = Some(caller.clone());
                }
                action = run_turn(
                    boot,
                    cursor,
                    progress,
                    execution,
                    queue,
                    turn_index,
                    Some(selection.into_step_payload()),
                )
                .await?;
            }
            NextTurnInstruction::Workflow(message) => {
                if let crate::session_workflow_tool_run::WorkflowMessageOutcome::TaskSettled(
                    delivery,
                ) = execution.handle_workflow_message(cursor, &message).await?
                {
                    queue.enqueue_delivery(delivery);
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn next_parked_activity(
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    queue: &mut SessionInputQueue,
    execution: &SessionExecution,
    inbox: &SessionInbox,
    expected_attempt_ids: std::collections::BTreeSet<String>,
    timeout: &mut Option<SessionTimeoutControl>,
) -> SessionResult<NextTurnInstruction> {
    let owner_run_id = execution.ctx.run_id();
    loop {
        let next = next_turn_delivery(
            &execution.ctx,
            inbox,
            cursor,
            queue,
            execution.children.as_ref(),
            &owner_run_id,
            &NextTurnOptions {
                defer_deliveries: boot.mode == RunMode::Task && !expected_attempt_ids.is_empty(),
                expected_attempt_ids: expected_attempt_ids.clone(),
            },
        )
        .await?;
        if matches!(next, NextTurnInstruction::Control(SessionControl::Expired))
            && let Some(timeout) = timeout.as_mut()
        {
            // The Rust executor delivers one journal event per body poll. Await a durable
            // boundary so deliveries committed behind this timer are pumped before deciding
            // to terminate the owner. This occurs once per elapsed timer, never per turn.
            execution
                .ctx
                .step(
                    "sessionIdleBoundary",
                    adam_protocol::JsonValue::Null,
                    |_, _| async { Ok(adam_protocol::JsonValue::Null) },
                )
                .await?;
            let session = cursor.session_state().session();
            let pending_input = adam_harness::pending_input_batches::has_pending_input_batch(
                session.state.as_ref(),
            );
            let pending_authorization =
                adam_harness::authorization::get_pending_authorization(session.state.as_ref())
                    .is_some();
            let queued_activity =
                match super::held_caller::HeldCaller::read(session.state.as_ref())? {
                    Some(held) => queue.has_activity_for_held_caller(
                        &held,
                        &held.owned_deliveries(session.state.as_ref())?,
                    ),
                    None => queue.pending_count() > 0,
                };
            // A delivery admitted behind the timer, or an open human-input turn, is activity.
            if queued_activity
                || inbox.has_pending()?
                || pending_input
                || pending_authorization
                || cursor.session_state().has_proxy_input_requests
            {
                timeout.record_activity();
            }
            if !timeout.handle_timer_elapsed().await? {
                continue;
            }
        }
        match next {
            NextTurnInstruction::Workflow(message) => {
                if let crate::session_workflow_tool_run::WorkflowMessageOutcome::TaskSettled(
                    delivery,
                ) = execution.handle_workflow_message(cursor, &message).await?
                {
                    queue.enqueue_delivery(delivery);
                }
            }
            other => return Ok(other),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn await_prewarmed_action(
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    progress: &mut SessionProgress,
    inbox: &SessionInbox,
    execution: &SessionExecution,
    queue: &mut SessionInputQueue,
    turn_index: &mut u64,
) -> SessionResult<Option<TurnOutcome>> {
    loop {
        let next = next_parked_activity(
            boot,
            cursor,
            queue,
            execution,
            inbox,
            Default::default(),
            &mut progress.timeout,
        )
        .await?;
        match next {
            NextTurnInstruction::Control(SessionControl::Expired)
            | NextTurnInstruction::Control(SessionControl::Reset)
            | NextTurnInstruction::Closed => return Ok(None),
            NextTurnInstruction::Turn(selection) => {
                if let Some(caller) = &selection.delivery.caller {
                    progress.caller = Some(caller.clone());
                }
                return Ok(Some(
                    run_turn(
                        boot,
                        cursor,
                        progress,
                        execution,
                        queue,
                        turn_index,
                        Some(selection.into_step_payload()),
                    )
                    .await?,
                ));
            }
            _ => continue,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_turn<'a>(
    boot: &'a SessionBoot,
    cursor: &'a mut SessionStateCursor,
    progress: &'a mut SessionProgress,
    execution: &'a SessionExecution,
    queue: &'a mut SessionInputQueue,
    turn_index: &'a mut u64,
    payload: Option<TurnStepPayload>,
) -> futures::future::BoxFuture<'a, SessionResult<TurnOutcome>> {
    Box::pin(async move {
        let opening_turn_id =
            adam_harness::active_turn_id::active_turn_id(&cursor.session_state().emission_state);
        if let Some(mut held) =
            super::held_caller::HeldCaller::read(cursor.session_state().session_state())?
        {
            if progress.caller.as_ref() != Some(&held.caller) {
                return Err(SessionError::message(
                    "Held delegated caller does not match the session owner.",
                ));
            }
            if payload
                .as_ref()
                .is_some_and(|payload| payload.control.is_none())
            {
                held.contributing_turn_ids.insert(opening_turn_id.clone());
                write_held_caller(cursor, &held).await?;
            }
        }
        queue.set_caller_task(
            progress
                .caller
                .as_ref()
                .and_then(|caller| caller.task_id.clone()),
        );
        if let Some(caller) = progress.caller.clone() {
            if let Some(task_id) = &caller.task_id {
                queue.remember_task(task_id);
            }
            let serialized_context = execution
                .children
                .bind_turn_caller_context(&caller, cursor.serialized_context().clone())
                .await?;
            cursor
                .apply(&SessionStateTransition {
                    serialized_context: Some(serialized_context),
                    session_state: None,
                })
                .await?;
        }
        progress.turn_id = Some(format!("turn_{turn_index}"));
        *turn_index += 1;
        if let Some(scope) = cursor.continuation() {
            scope.update(super::continuation::ProgramCheckpoint {
                caller: progress.caller.clone(),
                turn_id: progress.turn_id.clone(),
                timeout: progress
                    .timeout
                    .as_ref()
                    .map(SessionTimeoutControl::checkpoint),
                turn_index: *turn_index,
                opening_turn_id: opening_turn_id.clone(),
            });
        }
        let outcome = execution.run_turn(cursor, queue, payload).await?;
        finish_turn(boot, cursor, progress, opening_turn_id, outcome).await
    })
}

async fn finish_turn(
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    progress: &mut SessionProgress,
    opening_turn_id: String,
    mut outcome: TurnOutcome,
) -> SessionResult<TurnOutcome> {
    if boot.mode == RunMode::Conversation
        && progress.caller.is_none()
        && let TurnOutcome::Park {
            settled: Some(settled),
            ..
        } = &mut outcome
        && settled.notify_caller == Some(false)
    {
        // An ordinary root conversation has no unanswered delegated owner to retain usage for.
        settled.usage = Some(cursor.take_session_usage_delta());
        settled.notify_caller = Some(true);
    }
    if let TurnOutcome::Park {
        settled: Some(settled),
        ..
    } = &outcome
        && settled.notify_caller == Some(false)
        && let Some(caller) = progress.caller.clone()
        && super::held_caller::HeldCaller::read(cursor.session_state().session_state())?.is_none()
    {
        write_held_caller(
            cursor,
            &super::held_caller::HeldCaller::new(caller, opening_turn_id),
        )
        .await?;
    }
    if let Some(timeout) = progress.timeout.as_mut() {
        timeout.record_activity();
    }
    Ok(outcome)
}

async fn write_held_caller(
    cursor: &mut SessionStateCursor,
    held: &super::held_caller::HeldCaller,
) -> SessionResult<()> {
    let mut state = cursor.session_state().clone();
    state.snapshot.session.state = Some(held.write(state.session_state())?);
    cursor
        .apply(&SessionStateTransition {
            serialized_context: None,
            session_state: Some(state),
        })
        .await
}

async fn clear_held_caller(cursor: &mut SessionStateCursor) -> SessionResult<()> {
    if super::held_caller::HeldCaller::read(cursor.session_state().session_state())?.is_some() {
        let mut state = cursor.session_state().clone();
        state.snapshot.session.state = super::held_caller::clear(state.session_state());
        cursor
            .apply(&SessionStateTransition {
                serialized_context: None,
                session_state: Some(state),
            })
            .await?;
    }
    Ok(())
}

async fn settle_cancelled_turn_and_apply(
    ctx: &WorkflowCtx,
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    held_signin_turn_id: Option<&str>,
) -> SessionResult<Option<adam_protocol::TokenUsage>> {
    let settled = crate::settle_cancelled_turn_step::settle_cancelled_turn_for_owner_step(
        ctx,
        cursor.serialized_context(),
        cursor.session_state(),
        &boot.session_writable,
        held_signin_turn_id,
    )
    .await?;
    cursor.apply(&settled.transition).await?;
    Ok(settled.usage)
}
