//! Cancels every task indexed on a session (`execution/cancel-indexed-session-tasks-step.ts`).
//!
//! `session.cancel({ tasks: true })` reaches this through
//! `apply_session_cancellation`. Each indexed background task goes
//! through the same `cancelOwnedTask` the `task_cancel` control uses (a terminal task keeps its
//! recorded view; a live one is sent a cancel command, its owned child work is stopped, and its
//! cancelled view is queued onto this session's inbox), and the produced views are then recorded
//! directly: session finalization closes the inbox before cancelling, so it cannot rely on the
//! queued notifications to record outcomes.
//!
//! All 3 eve cases are ported in `adam-session/tests/cancel_indexed_session_tasks_step.rs`:
//! "cancels every indexed task sequentially with the hydrated parent session", "leaves a task
//! working when cancellation fails", "does not require runtime context when no tasks are
//! indexed".

use adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs;
use adam_workflow::WorkflowCtx;

use crate::child_session_runtime::ChildSessionRuntime;
use crate::error::SessionResult;
use crate::session::state_cursor::SessionStateCursor;
use crate::tasks::parent::dispatch::{ChildRuntimeTaskCancel, cancel_owned_task};
use crate::tasks::parent::hitl_proxy_steps::record_terminal_task_views;

/// `cancelAllIndexedSessionTasksStep`: cancels every indexed task and records the outcomes on
/// the cursor. A task that fails to cancel is logged and skipped, as in eve.
pub async fn cancel_all_indexed_session_tasks(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
) -> SessionResult<()> {
    let session_id = cursor.session_state().session().session_id.clone();
    let entries = {
        let state = cursor.session_state().session().state.clone();
        match get_background_workflow_tool_runs(state.as_ref()) {
            Ok(entries) => entries,
            Err(error) => {
                tracing::error!(parent_session_id = %session_id, %error, "failed to read the task index");
                return Ok(());
            }
        }
    };
    if entries.is_empty() {
        return Ok(());
    }

    let cancel = ChildRuntimeTaskCancel { children };
    let mut views = Vec::with_capacity(entries.len());
    for entry in &entries {
        match cancel_owned_task(ctx, Some(&mut *cursor), Some(&cancel), entry).await {
            Ok(view) => views.push(view),
            Err(error) => tracing::error!(
                parent_session_id = %session_id,
                task_id = %entry.task.task_id,
                %error,
                "failed to cancel indexed task"
            ),
        }
    }
    record_terminal_task_views(cursor, children, &views).await?;
    Ok(())
}

/// Clear is stricter than ordinary best-effort task cancellation. Any failed lookup, signal,
/// cleanup, or state write leaves history intact and prevents the clear maintenance turn.
pub async fn cancel_session_work_for_clear(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
) -> SessionResult<()> {
    use crate::error::SessionError;
    use adam_tasks::workflow_tool_runs::{
        discard_task_results_for_clear, get_blocking_workflow_tool_runs,
    };
    let entries = get_background_workflow_tool_runs(cursor.session_state().session_state())
        .map_err(|error| SessionError::message(error.to_string()))?;
    // Verify child quiescence while task-owned leases and routes still identify them.
    children
        .cancel_descendant_turns_for_clear(cursor.serialized_context(), cursor.session_state())
        .await?;
    let cancel = ChildRuntimeTaskCancel { children };
    let mut views = Vec::with_capacity(entries.len());
    for entry in &entries {
        views.push(cancel_owned_task(ctx, Some(&mut *cursor), Some(&cancel), entry).await?);
    }
    record_terminal_task_views(cursor, children, &views).await?;
    children
        .cancel_descendant_turns_for_clear(cursor.serialized_context(), cursor.session_state())
        .await?;
    let blocking = get_blocking_workflow_tool_runs(cursor.session_state().session_state(), None)
        .map_err(|error| SessionError::message(error.to_string()))?;
    for entry in blocking {
        let cooperative = ctx
            .step(
                "signalClearWorkflowCancellation",
                serde_json::json!({"hook":entry.address.hook_token}),
                |step, input| async move {
                    let token = input["hook"].as_str().ok_or_else(|| {
                        adam_workflow::StepError::fatal("Missing owned cancellation hook.")
                    })?;
                    let payload = serde_json::to_value(
                        adam_protocol::WorkflowToolRunControlMessage::Cancel {
                            reason: "The context was cleared.".into(),
                        },
                    )
                    .expect("native cancel");
                    match step.engine().resume_hook(token, payload).await {
                        Ok(_) => Ok(adam_protocol::JsonValue::Bool(true)),
                        Err(error) if error.is_inactive_target() => {
                            Ok(adam_protocol::JsonValue::Bool(false))
                        }
                        Err(error) => Err(adam_workflow::StepError::failed(error.to_string())),
                    }
                },
            )
            .await?;
        crate::tools::workflow::cancel::settle_workflow_tool_run_cancellation(
            ctx,
            &entry.address.run_id,
            "The context was cleared.",
            cooperative.as_bool() == Some(true),
        )
        .await?;
    }
    let session = cursor.session_state().session().clone();
    let state = discard_task_results_for_clear(session.state.as_ref())
        .map_err(|error| SessionError::message(error.to_string()))?;
    let next = crate::durable_session_store::replace_durable_session_snapshot(
        cursor.session_state(),
        &crate::durable_session_store::DurableSession { state, ..session },
    );
    cursor
        .apply(&crate::child_session_runtime::SessionStateTransition {
            serialized_context: None,
            session_state: Some(next),
        })
        .await
}
