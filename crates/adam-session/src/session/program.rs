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
    safe_outer_workflow_error, terminal_error_payload,
};
use crate::session::input_queue::{SessionControl, SessionInputQueue};
use crate::session::next_input::{NextTurnInstruction, NextTurnOptions, next_turn_delivery};
use crate::session::state_cursor::SessionStateCursor;
use crate::session::timeout_control::SessionTimeoutControl;
use crate::session::turn::SessionExecution;
use crate::session::turn_step::TurnStepDependencies;
use crate::session::turn_step_types::{TurnOutcome, TurnStepControl, TurnStepPayload};
use crate::session_inbox::SessionInbox;
use crate::settle_cancelled_turn_step::settle_cancelled_turn;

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
    };
    let children = boot.children.clone();
    let loop_outcome = run_session_loop(ctx, &boot, &mut cursor, &mut progress, &inbox).await;
    inbox.dispose();

    match loop_outcome {
        Ok(outcome) => {
            let result = finalize_session(
                &outcome,
                SessionFinalizationContext {
                    ctx,
                    caller: progress.caller.clone(),
                    serialized_context: cursor.serialized_context(),
                    session_state: Some(cursor.session_state()),
                    mode: boot.mode,
                    session_writable: &boot.session_writable,
                    children: children.as_ref(),
                },
            )
            .await?;
            progress.terminal_emitted = true;
            Ok(result)
        }
        Err(error) => {
            if !progress.terminal_emitted {
                let payload = terminal_error_payload(&error);
                finalize_session(
                    &SessionTerminalOutcome::Failed {
                        error: payload,
                        turn_id: progress.turn_id.clone(),
                    },
                    SessionFinalizationContext {
                        ctx,
                        caller: progress.caller.clone(),
                        serialized_context: cursor.serialized_context(),
                        session_state: Some(cursor.session_state()),
                        mode: boot.mode,
                        session_writable: &boot.session_writable,
                        children: children.as_ref(),
                    },
                )
                .await?;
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
    if let Err(error) = finalize_session(
        &outcome,
        SessionFinalizationContext {
            ctx,
            caller,
            serialized_context,
            session_state,
            mode,
            session_writable,
            children,
        },
    )
    .await
    {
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
    let mut queue = SessionInputQueue::new();
    let execution = SessionExecution {
        capabilities: boot.capabilities,
        ctx: ctx.clone(),
        inbox: inbox.clone(),
        mode: boot.mode,
        session_id: boot.session_id.clone(),
        children: boot.children.clone(),
        deps: boot.deps.clone(),
    };
    let mut timeout = boot
        .session_timeout_deadline
        .map(|deadline| SessionTimeoutControl::new(ctx.clone(), deadline, &boot.session_id));
    if let Some(timeout) = timeout.as_mut() {
        timeout.start().await?;
    }
    let mut turn_index: u64 = 0;

    let outcome = run_loop_body(
        ctx,
        boot,
        cursor,
        progress,
        inbox,
        &execution,
        &mut queue,
        &mut turn_index,
    )
    .await;
    if let Some(timeout) = timeout.as_mut() {
        timeout.dispose().await?;
    }
    outcome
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
    let mut action = if boot.await_first_message {
        match await_prewarmed_action(boot, cursor, progress, inbox, execution, queue, turn_index)
            .await?
        {
            None => return Ok(SessionTerminalOutcome::Expired),
            Some(action) => action,
        }
    } else {
        let payload = boot.initial_input.clone().map(TurnStepPayload::delivery);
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
            let settled = settle_cancelled_turn_and_apply(boot, cursor).await?;
            let caller = progress.caller.take();
            execution
                .children
                .notify_cancelled_task_caller(caller, &boot.session_id, settled)
                .await?;
        } else if let TurnOutcome::Park {
            settled: Some(settled),
            ..
        } = &action
            && let Some(caller) = progress.caller.take()
        {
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
        let next =
            next_parked_activity(boot, cursor, queue, execution, inbox, expected_attempt_ids)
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
                action = run_turn(
                    boot,
                    cursor,
                    progress,
                    execution,
                    queue,
                    turn_index,
                    Some(TurnStepPayload::control(TurnStepControl::Clear)),
                )
                .await?;
            }
            NextTurnInstruction::Control(SessionControl::Compact) => {
                action = run_turn(
                    boot,
                    cursor,
                    progress,
                    execution,
                    queue,
                    turn_index,
                    Some(TurnStepPayload::control(TurnStepControl::Compact)),
                )
                .await?;
            }
            NextTurnInstruction::CancelTurn => {
                execution
                    .children
                    .cancel_descendant_turns(cursor.serialized_context(), cursor.session_state())
                    .await?;
                settle_cancelled_turn_and_apply(boot, cursor).await?;
                // Re-enter with `settled` cleared: the parked answer was already delivered to its
                // caller before this wait.
                action = TurnOutcome::Park {
                    authorization_attempt_ids: match &action {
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
                    progress.caller = Some(caller.clone());
                }
                action = run_turn(
                    boot,
                    cursor,
                    progress,
                    execution,
                    queue,
                    turn_index,
                    Some(TurnStepPayload::delivery(selection.delivery)),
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

async fn next_parked_activity(
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    queue: &mut SessionInputQueue,
    execution: &SessionExecution,
    inbox: &SessionInbox,
    expected_attempt_ids: std::collections::BTreeSet<String>,
) -> SessionResult<NextTurnInstruction> {
    let owner_run_id = execution.ctx.run_id();
    loop {
        let next = next_turn_delivery(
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
        let next =
            next_parked_activity(boot, cursor, queue, execution, inbox, Default::default()).await?;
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
                        Some(TurnStepPayload::delivery(selection.delivery)),
                    )
                    .await?,
                ));
            }
            _ => continue,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_turn(
    _boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
    progress: &mut SessionProgress,
    execution: &SessionExecution,
    queue: &mut SessionInputQueue,
    turn_index: &mut u64,
    payload: Option<TurnStepPayload>,
) -> SessionResult<TurnOutcome> {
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
    execution.run_turn(cursor, queue, payload).await
}

async fn settle_cancelled_turn_and_apply(
    boot: &SessionBoot,
    cursor: &mut SessionStateCursor,
) -> SessionResult<Option<adam_protocol::TokenUsage>> {
    // `settleCancelledTurnStep`: the settlement writes the session stream, so it runs as a step
    // rather than in the body (see `crate::child_session_steps` for why the body never awaits
    // store I/O).
    let writable = boot.session_writable.clone();
    let recorded = cursor
        .workflow_ctx()
        .step(
            "settleCancelledTurn",
            serde_json::json!({
                "serializedContext": cursor.serialized_context(),
                "sessionState": cursor.session_state(),
            }),
            move |_step, input| {
                let writable = writable.clone();
                async move {
                    let fatal = |error: String| adam_workflow::StepError::fatal(error);
                    let serialized_context: adam_protocol::JsonObject =
                        serde_json::from_value(input["serializedContext"].clone())
                            .map_err(|error| fatal(error.to_string()))?;
                    let session_state: DurableSessionState =
                        serde_json::from_value(input["sessionState"].clone())
                            .map_err(|error| fatal(error.to_string()))?;
                    let settled =
                        settle_cancelled_turn(&serialized_context, &session_state, &writable)
                            .await
                            .map_err(|error| adam_workflow::StepError::failed(error.to_string()))?;
                    Ok(serde_json::json!({
                        "transition": serde_json::to_value(&settled.transition)
                            .map_err(|error| fatal(error.to_string()))?,
                        "usage": serde_json::to_value(&settled.usage)
                            .map_err(|error| fatal(error.to_string()))?,
                    }))
                }
            },
        )
        .await?;
    let transition: crate::child_session_runtime::SessionStateTransition =
        serde_json::from_value(recorded["transition"].clone())?;
    let usage: Option<adam_protocol::TokenUsage> =
        serde_json::from_value(recorded["usage"].clone())?;
    cursor.apply(&transition).await?;
    Ok(usage)
}
