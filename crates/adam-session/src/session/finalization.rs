//! Ending one session (`execution/session/finalization.ts`).
//!
//! Terminates descendants, emits the terminal protocol event when the turn has not already done
//! so, then settles whoever is waiting on this session: the task callback and delegated parent in
//! task mode, or the parked caller in conversation mode.

use adam_protocol::{JsonValue, RunMode, SessionTurn, TokenUsage, TurnCaller};

use crate::child_session_runtime::{CallerLifecycle, ChildSessionRuntime, NotifyTurnCallerInput};
use crate::durable_session_store::DurableSessionState;
use crate::error::SessionResult;
use crate::session::entry_input::WorkflowEntryResult;
use crate::session::state_cursor::SessionStateCursor;
use crate::session::turn_step_types::TurnOutcome;
use crate::terminal_session_event::{
    emit_terminal_session_completion_for_turn, emit_terminal_session_failure_for_turn,
};
use crate::workflow_errors::normalize_serializable_error;

/// The three ways a session ends. `Done` already emitted its terminal event inside the turn.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionTerminalOutcome {
    Done(TurnOutcome),
    Expired,
    Failed {
        error: JsonValue,
        turn_id: Option<String>,
    },
}

/// Everything finalization needs from the owner.
#[derive(Clone)]
pub struct SessionFinalizationContext<'a> {
    pub ctx: &'a adam_workflow::WorkflowCtx,
    pub caller: Option<TurnCaller>,
    pub serialized_context: &'a adam_protocol::JsonObject,
    pub session_state: Option<&'a DurableSessionState>,
    pub mode: RunMode,
    pub session_writable: &'a adam_workflow::RunWritable,
    pub children: &'a dyn ChildSessionRuntime,
    /// The owner already ran [`terminate_child_sessions_step`] on its cursor; otherwise
    /// finalization terminates the children of `session_state` itself.
    pub children_terminated: bool,
}

/// eve's `terminateChildSessionsStep`: records the cancellation of every task indexed on the
/// session first (each failure is logged and the rest continue), then terminates the children the
/// session holds handles to.
pub async fn terminate_child_sessions_step(
    ctx: &adam_workflow::WorkflowCtx,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
) -> SessionResult<()> {
    crate::cancel_indexed_session_tasks_step::cancel_all_indexed_session_tasks(
        ctx, cursor, children,
    )
    .await?;
    children
        .terminate_child_sessions(cursor.serialized_context(), cursor.session_state())
        .await
}

struct Settled {
    is_error: bool,
    output: JsonValue,
    session_usage: Option<TokenUsage>,
    turn_usage: Option<TokenUsage>,
}

/// Runs the terminal path of one session.
pub async fn finalize_session(
    outcome: &SessionTerminalOutcome,
    context: SessionFinalizationContext<'_>,
) -> SessionResult<WorkflowEntryResult> {
    finalize_session_with_checkpoint(outcome, context, None).await
}

pub(crate) async fn finalize_session_on_cursor(
    outcome: &SessionTerminalOutcome,
    context: SessionFinalizationContext<'_>,
    cursor: &mut SessionStateCursor,
) -> SessionResult<WorkflowEntryResult> {
    finalize_session_with_checkpoint(outcome, context, Some(cursor)).await
}

async fn finalize_session_with_checkpoint(
    outcome: &SessionTerminalOutcome,
    context: SessionFinalizationContext<'_>,
    cursor: Option<&mut SessionStateCursor>,
) -> SessionResult<WorkflowEntryResult> {
    // Preserve every existing notification's positional operation ID on replay. Cleanup is
    // appended even when a notification fails, and never replaces its result/error precedence.
    let result = finalize_session_inner(outcome, context.clone()).await;
    let reason = match outcome {
        SessionTerminalOutcome::Done(_) => {
            adam_definitions::sandbox::SandboxTerminalReason::Completed
        }
        SessionTerminalOutcome::Expired => {
            adam_definitions::sandbox::SandboxTerminalReason::Expired
        }
        SessionTerminalOutcome::Failed { .. } => {
            adam_definitions::sandbox::SandboxTerminalReason::Failed
        }
    };
    if super::end_sandbox_step::end_sandbox_step(
        context.ctx,
        context.serialized_context,
        context.session_state,
        reason,
        cursor,
    )
    .await
    .is_err()
    {
        tracing::error!(
            session_id = context
                .session_state
                .map(|state| state.session_id.as_str())
                .unwrap_or_default(),
            ?reason,
            "terminal sandbox cleanup remains unresolved"
        );
    }
    if let Ok(entry) = &result {
        super::delivery_settlement::stage_terminal_ready(
            context.ctx,
            super::delivery_publication::enabled(context.serialized_context),
            &serde_json::to_value(entry)?,
        )
        .await?;
    }
    result
}

async fn finalize_session_inner(
    outcome: &SessionTerminalOutcome,
    context: SessionFinalizationContext<'_>,
) -> SessionResult<WorkflowEntryResult> {
    if !context.children_terminated
        && let Some(session_state) = context.session_state
        && context
            .children
            .terminate_child_sessions(context.serialized_context, session_state)
            .await
            .is_err()
    {
        tracing::error!("failed to terminate children during session finalization");
    }
    match outcome {
        SessionTerminalOutcome::Expired => {
            emit_terminal_session_completion_for_turn(
                context.ctx,
                context.serialized_context,
                context.session_writable,
                last_session_turn(context.session_state).as_ref(),
            )
            .await?;
        }
        SessionTerminalOutcome::Failed { error, turn_id } => {
            // A kill in the first model call precedes the next cursor checkpoint. Its
            // committed emission sequence still identifies the admitted turn.
            let interrupted_turn = context.session_state.map(|state| SessionTurn {
                id: turn_id.clone().unwrap_or_else(|| {
                    adam_harness::active_turn_id::active_turn_id(&state.emission_state)
                }),
                sequence: state.emission_state.sequence,
            });
            emit_terminal_session_failure_for_turn(
                context.ctx,
                context.serialized_context,
                context.session_writable,
                error,
                turn_id.as_deref(),
                interrupted_turn.as_ref(),
            )
            .await?;
        }
        SessionTerminalOutcome::Done(_) => {}
    }

    let settled = settled_result_for_context(outcome, &context);
    if context.mode == RunMode::Task {
        context
            .children
            .fire_session_callback(
                context.serialized_context,
                settled.output.clone(),
                settled.is_error,
                settled.session_usage.clone(),
            )
            .await?;
        context
            .children
            .notify_delegated_parent(
                context.serialized_context,
                settled.output.clone(),
                settled.is_error,
                settled.session_usage.clone(),
            )
            .await?;
    } else if let Some(caller) = context.caller.clone() {
        let session_id = context
            .session_state
            .map(|state| state.session_id.clone())
            .or_else(|| {
                context
                    .serialized_context
                    .get("eve.sessionId")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default();
        context
            .children
            .notify_turn_caller(NotifyTurnCallerInput {
                caller,
                lifecycle: CallerLifecycle::Terminal,
                session_id,
                settled: adam_harness::types::SettledTurn {
                    output: settled.output.clone(),
                    is_error: settled.is_error.then_some(true),
                    usage: settled.turn_usage.clone(),
                    notify_caller: None,
                },
            })
            .await?;
    }

    Ok(match outcome {
        SessionTerminalOutcome::Done(TurnOutcome::Done {
            output,
            is_error,
            usage,
            usage_delta,
        }) => WorkflowEntryResult {
            is_error: *is_error,
            output: output.clone(),
            usage: usage.clone(),
            usage_delta: usage_delta.clone(),
        },
        _ => WorkflowEntryResult {
            is_error: settled.is_error.then_some(true),
            output: settled.output,
            usage: settled.session_usage,
            usage_delta: settled.turn_usage,
        },
    })
}

/// The open turn or the last completed turn; the epilogue advances the sequence.
fn last_session_turn(state: Option<&DurableSessionState>) -> Option<SessionTurn> {
    let emission = &state?.emission_state;
    if !emission.turn_id.is_empty() {
        return Some(SessionTurn {
            id: emission.turn_id.clone(),
            sequence: emission.sequence,
        });
    }
    emission
        .sequence
        .checked_sub(1)
        .map(|sequence| SessionTurn {
            id: format!("turn_{sequence}"),
            sequence,
        })
}

fn settled_result_for_context(
    outcome: &SessionTerminalOutcome,
    context: &SessionFinalizationContext<'_>,
) -> Settled {
    let mut settled = settled_result(outcome);
    if context.caller.is_none() || matches!(outcome, SessionTerminalOutcome::Done(_)) {
        return settled;
    }
    if matches!(outcome, SessionTerminalOutcome::Expired) {
        settled.is_error = true;
        settled.output =
            JsonValue::String("The session ended before the delegated task completed.".into());
    }
    if let Some(state) = context.session_state {
        // Usage projection needs only the checkpointed state, never a hydrated agent/provider.
        let session = adam_harness::types::HarnessSession {
            state: state.session_state().cloned(),
            ..Default::default()
        };
        settled.session_usage =
            adam_harness::turn_tag_state::get_turn_usage_state(session.state.as_ref())
                .map(|usage| adam_harness::turn_tag_state::to_usage(&usage.session));
        settled.turn_usage =
            Some(adam_harness::turn_tag_state::take_session_usage_delta(&session).0);
    }
    settled
}

fn settled_result(outcome: &SessionTerminalOutcome) -> Settled {
    match outcome {
        SessionTerminalOutcome::Done(TurnOutcome::Done {
            output,
            is_error,
            usage,
            usage_delta,
        }) => Settled {
            is_error: *is_error == Some(true),
            output: output.clone(),
            session_usage: usage.clone(),
            turn_usage: usage_delta.clone(),
        },
        SessionTerminalOutcome::Done(TurnOutcome::Park { settled, .. }) => Settled {
            is_error: settled.as_ref().and_then(|s| s.is_error) == Some(true),
            output: settled
                .as_ref()
                .map(|s| s.output.clone())
                .unwrap_or_else(|| JsonValue::String(String::new())),
            session_usage: None,
            turn_usage: settled.as_ref().and_then(|s| s.usage.clone()),
        },
        SessionTerminalOutcome::Expired => Settled {
            is_error: false,
            output: JsonValue::String(String::new()),
            session_usage: None,
            turn_usage: None,
        },
        SessionTerminalOutcome::Failed { error, .. } => Settled {
            is_error: true,
            output: error.clone(),
            session_usage: None,
            turn_usage: None,
        },
    }
}

/// The outer failure the run itself reports; internals stay in the terminal event.
pub fn safe_outer_workflow_error() -> crate::error::SessionError {
    crate::error::SessionError::message(
        "Agent workflow failed. Inspect the private session trace for details.",
    )
}

/// Normalizes any error for the terminal event payload.
pub fn terminal_error_payload(error: &dyn std::fmt::Display) -> JsonValue {
    normalize_serializable_error(error)
}
