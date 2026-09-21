//! Cancelling task-owned work and waiting for the invocation cleanup boundary
//! (`execution/tasks/parent/task-cancel.ts`).

use adam_definitions::BoxFuture;
use adam_protocol::JsonObject;
use adam_tasks::workflow_tool_runs::BackgroundWorkflowToolRun;
use adam_workflow::WorkflowCtx;

use crate::durable_session_store::DurableSessionState;
use crate::error::SessionResult;
use crate::tools::workflow::cancel::settle_workflow_tool_run_cancellation;

/// What one task-owned cancellation sees (`TaskExecutorCancelContext`).
pub struct TaskExecutorCancelContext<'a> {
    pub entry: &'a BackgroundWorkflowToolRun,
    pub serialized_context: Option<&'a JsonObject>,
    pub session_state: Option<&'a DurableSessionState>,
}

/// The executor-owned half of a task cancellation (`TaskExecutorCancel`): stopping the child
/// turns the task still owns. `adam-subagents` supplies it; a root-only deployment has none.
pub trait TaskExecutorCancel: Send + Sync {
    fn cancel_owned_work<'a>(
        &'a self,
        input: TaskExecutorCancelContext<'a>,
    ) -> BoxFuture<'a, SessionResult<()>>;
}

/// Cancels task-owned work and waits for the invocation cleanup boundary
/// (`cancelTaskOwnedWork`).
pub async fn cancel_task_owned_work(
    ctx: &WorkflowCtx,
    cancel_owned_work: Option<&dyn TaskExecutorCancel>,
    input: TaskExecutorCancelContext<'_>,
) -> SessionResult<()> {
    let run_id = input.entry.address.run_id.clone();
    let task_id = input.entry.task.task_id.clone();
    if let Some(cancel) = cancel_owned_work {
        cancel.cancel_owned_work(input).await?;
    }
    if run_id.is_empty() {
        return Ok(());
    }
    settle_workflow_tool_run_cancellation(
        ctx,
        &run_id,
        &format!("Task {task_id} was cancelled."),
        true,
    )
    .await
}
