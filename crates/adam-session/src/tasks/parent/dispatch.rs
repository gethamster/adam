//! The task-control executor the owner runs for the framework `task_cancel` tool
//! (`execution/tasks/parent/dispatch.ts`).

use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{TaskView, ToolCallActionRequest, ToolResultActionResult};
use adam_tasks::workflow_tool_runs::{BackgroundWorkflowToolRun, read_workflow_task_view};
use adam_tools::tools::task_cancel::{TASK_CANCEL_TOOL_NAME, TASK_TOOL_NAMES};
use adam_workflow::WorkflowCtx;

use crate::error::{SessionError, SessionResult};
use crate::session::state_cursor::SessionStateCursor;
use crate::session_workflow_tool_run::record_task_view_on_cursor;
use crate::tasks::child::notify::{TaskParentNotification, notify_task_parent};
use crate::tasks::parent::control_shared::{
    TaskEntryLookup, create_task_control_error, create_task_views_result,
    create_unknown_tasks_error, lookup_task_entries, read_task_ids,
};
use crate::tasks::parent::run_parent::send_task_command;
use crate::tasks::parent::task_cancel::{
    TaskExecutorCancel, TaskExecutorCancelContext, cancel_task_owned_work,
};

/// The [`TaskExecutorCancel`] backed by the installed child-session runtime: cancelling a task's
/// owned work means cancelling every child turn it still claims.
pub struct ChildRuntimeTaskCancel<'a> {
    /// The owner's workflow context; the cancellation runs as a journaled step on it.
    pub ctx: &'a WorkflowCtx,
    pub children: &'a crate::child_session_runtime::SharedChildSessionRuntime,
}

impl TaskExecutorCancel for ChildRuntimeTaskCancel<'_> {
    fn cancel_owned_work<'a>(
        &'a self,
        input: TaskExecutorCancelContext<'a>,
    ) -> adam_definitions::BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            let (Some(serialized), Some(state)) = (input.serialized_context, input.session_state)
            else {
                return Ok(());
            };
            crate::session::child_steps::cancel_task_owned_work(
                self.ctx,
                self.children,
                serialized,
                state,
                &input.entry.task.task_id,
            )
            .await
        })
    }
}

/// Delivers one terminal task view onto the owning session's own inbox
/// (`notifyTaskParent({ token: sessionCommandHookToken(sessionId), view })`), through the same
/// shared, journaled delivery every other task-outcome notification uses
/// (`execution/tasks/child/notify.ts`'s `notifyTaskParent`), rather than reimplementing the send
/// by hand against a raw hook.
async fn notify_task_parent_view(
    ctx: &WorkflowCtx,
    session_id: &str,
    view: &TaskView,
) -> SessionResult<()> {
    let token = session_command_hook_token(session_id);
    let notification = TaskParentNotification::View {
        view: view.clone(),
        update: None,
    };
    let notification_value = serde_json::to_value(&notification)?;
    let payload = serde_json::json!({ "token": token, "notification": notification_value });
    ctx.step("notifyTaskParent", payload, |step, input| async move {
        let token = input
            .get("token")
            .and_then(adam_protocol::JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let notification: TaskParentNotification = input
            .get("notification")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error: serde_json::Error| adam_workflow::StepError::fatal(error.to_string()))?
            .ok_or_else(|| {
                adam_workflow::StepError::fatal(
                    "notifyTaskParent step is missing its notification payload".to_string(),
                )
            })?;
        notify_task_parent(step.engine(), &token, notification)
            .await
            .map_err(|error| adam_workflow::StepError::failed(error.to_string()))?;
        Ok(adam_protocol::JsonValue::Null)
    })
    .await?;
    Ok(())
}

/// Whether one model tool call is a framework task control (`isTaskControlAction`).
pub fn is_task_control_action(action: &ToolCallActionRequest) -> bool {
    TASK_TOOL_NAMES.contains(&action.tool_name.as_str())
}

/// Executes one task-control action against the owning session (`executeTaskControlAction`).
///
/// The cursor is advanced with every recorded view, so the caller sees the same session the
/// control produced.
pub async fn execute_task_control_action(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    cancel_owned_work: Option<&dyn TaskExecutorCancel>,
    action: &ToolCallActionRequest,
) -> SessionResult<ToolResultActionResult> {
    let task_ids = read_task_ids(&action.input).unwrap_or_default();
    if task_ids.is_empty() {
        return Ok(create_task_control_error(
            action,
            "Provide a non-empty `taskIds` array.",
        ));
    }
    let entries = {
        let state = cursor.session_state().session().state.clone();
        match lookup_task_entries(state.as_ref(), &task_ids)? {
            TaskEntryLookup::Unknown(unknown) => {
                return Ok(create_unknown_tasks_error(action, &unknown));
            }
            TaskEntryLookup::Found(entries) => entries,
        }
    };
    if action.tool_name != TASK_CANCEL_TOOL_NAME {
        return Ok(create_task_control_error(
            action,
            format!("Unsupported task control \"{}\".", action.tool_name),
        ));
    }

    let mut views: Vec<TaskView> = Vec::new();
    for entry in &entries {
        let view = cancel_owned_task(ctx, Some(&mut *cursor), cancel_owned_work, entry).await?;
        // `session = { ...session, state: recordWorkflowTaskView(session.state, view) }`: every
        // produced view (the previously recorded terminal view, or a freshly cancelled one) is
        // written back before the next entry (or a later call) looks the task up again, so a
        // repeat `task_cancel` sees it without waiting on a round trip through the parent's own
        // session inbox.
        record_task_view_on_cursor(cursor, &view).await?;
        views.push(view);
    }
    create_task_views_result(action, &views)
}

/// Cancels task-owned work and records the outcome in the parent session (`cancelOwnedTask`).
///
/// `cursor` is eve's optional `session`: without one, the owned work is still cancelled and
/// settled, but no parent notification is queued (and the executor-owned cancellation sees no
/// serialized context or session state).
pub async fn cancel_owned_task(
    ctx: &WorkflowCtx,
    cursor: Option<&mut SessionStateCursor>,
    cancel_owned_work: Option<&dyn TaskExecutorCancel>,
    entry: &BackgroundWorkflowToolRun,
) -> SessionResult<TaskView> {
    let previous = read_workflow_task_view(&entry.task)
        .map_err(|error| SessionError::message(error.to_string()))?;
    if let Some(previous) = &previous
        && previous.status() != adam_protocol::TaskStatus::Cancelled
    {
        return Ok(previous.clone());
    }
    let view = previous.unwrap_or(TaskView {
        task_id: entry.task.task_id.clone(),
        metadata: entry.task.metadata.clone(),
        usage: None,
        state: adam_protocol::TaskViewState::Cancelled,
    });
    send_task_command(
        ctx,
        &entry.address.hook_token,
        &adam_protocol::TaskCommand::Cancel { usage: None },
        None,
    )
    .await
    .map_err(|error| SessionError::message(error.to_string()))?;
    // The task inbox may be closed after an earlier cancellation committed but failed to stop
    // its child. Retrying must still finish that cancellation.
    cancel_task_owned_work(
        ctx,
        cancel_owned_work,
        TaskExecutorCancelContext {
            entry,
            serialized_context: cursor
                .as_deref()
                .map(SessionStateCursor::serialized_context),
            session_state: cursor.as_deref().map(SessionStateCursor::session_state),
        },
    )
    .await?;
    if let Some(cursor) = cursor {
        // Queue settlement even when the child cannot report: the parent records this control
        // result before routing queued notifications; late outcomes lose
        // (`notifyTaskParent({ view })` onto the parent's own session inbox).
        notify_task_parent_view(ctx, &cursor.session_state().session().session_id, &view).await?;
    }
    Ok(view)
}
