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
