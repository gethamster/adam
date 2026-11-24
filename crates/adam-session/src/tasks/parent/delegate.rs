//! Session-owned invocation identity, admission acknowledgement, and dispatch rejection
//! (`execution/tasks/parent/delegate.ts`).
//!
//! The parent commits its session index before releasing the workflow body.

use adam_context::keys::{
    SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY, TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
};
use adam_context::{ContextContainer, ContextReaderExt};
use adam_harness::types::{HarnessSession, StartedBackgroundTask};
use adam_protocol::{JsonValue, SessionAuth, TaskCommand, TaskMetadata};
use adam_tasks::task_id::{
    DeriveTaskIdInput, DeriveTaskInboxTokenInput, derive_task_id, derive_task_inbox_token,
};
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin,
};
use adam_workflow::{WorkflowCtx, WorkflowError};

use crate::tasks::parent::run_parent::{
    DELEGATED_TASK_COMMAND_RETRY, send_task_command, send_task_command_to_owner,
};

/// The dispatch identity a task carries into every child it later starts
/// (`createTaskAgentDispatchContext`): the session's auth plus the dynamic-subagent selections
/// in force when the task was dispatched.
pub fn create_task_agent_dispatch_context(
    ctx: &ContextContainer,
    auth: SessionAuth,
) -> TaskAgentDispatchContext {
    TaskAgentDispatchContext {
        auth,
        dynamic_evaluation_state:
            adam_runtime::lifecycles::resolve_context::capture_dynamic_evaluation_state(ctx),
        session_dynamic_subagent_selections: ctx
            .get(&SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY)
            .and_then(|value| serde_json::to_value(value).ok())
            .and_then(|value| value.as_object().cloned()),
        turn_dynamic_subagent_selections: ctx
            .get(&TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY)
            .and_then(|value| serde_json::to_value(value).ok())
            .and_then(|value| value.as_object().cloned()),
    }
}

/// Everything [`prepare_background_task`] needs.
pub struct PrepareBackgroundTaskInput<'a> {
    pub call_id: &'a str,
    pub dispatch_context: TaskAgentDispatchContext,
    pub metadata: TaskMetadata,
    pub parent_session_id: &'a str,
    pub parent_step_index: Option<u64>,
    pub parent_turn_id: &'a str,
    pub session: &'a HarnessSession,
}

/// Derives the replay-stable task identity before its owning run is started
/// (`prepareBackgroundTask`). The address carries the inbox token only; the run id is filled in
/// once the owning run has claimed it.
pub fn prepare_background_task(input: PrepareBackgroundTaskInput<'_>) -> BackgroundWorkflowToolRun {
    let task_id = derive_task_id(DeriveTaskIdInput {
        call_id: input.call_id,
        parent_session_id: input.parent_session_id,
        parent_turn_id: input.parent_turn_id,
    });
    let hook_token = derive_task_inbox_token(DeriveTaskInboxTokenInput {
        parent_continuation_token: &input.session.continuation_token,
        task_id: &task_id,
    });
    BackgroundWorkflowToolRun {
        call_id: input.call_id.to_string(),
        tool_name: input.metadata.name.clone(),
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id: input.parent_turn_id.to_string(),
            step_index: input.parent_step_index.unwrap_or(0),
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            hook_token,
            run_id: String::new(),
        },
        task: WorkflowTaskPayload::new(task_id, input.metadata, input.dispatch_context),
        extra: adam_protocol::JsonObject::new(),
    }
}

/// Publishes retained receipt data without acquiring native task-introduction authority.
pub async fn publish_committed_task_receipts(
    cursor: &mut crate::session::state_cursor::SessionStateCursor,
    children: &dyn crate::child_session_runtime::ChildSessionRuntime,
    cancellation: crate::session::event_sink::HookTurnCancellation,
    tasks: &[StartedBackgroundTask],
) -> crate::error::SessionResult<()> {
    publish_committed_task_receipts_with_source(cursor, children, cancellation, tasks, None).await
}

/// Publishes only receipts retained by the exact invocation now present in the committed index.
/// Old completed step results omit the receipt and are never backfilled from their output JSON.
pub(crate) async fn publish_committed_task_receipts_with_source(
    cursor: &mut crate::session::state_cursor::SessionStateCursor,
    children: &dyn crate::child_session_runtime::ChildSessionRuntime,
    cancellation: crate::session::event_sink::HookTurnCancellation,
    tasks: &[StartedBackgroundTask],
    source: Option<&adam_workflow::store::SessionCompletedSource>,
) -> crate::error::SessionResult<()> {
    for task in tasks {
        let Some(receipt) = &task.receipt else {
            continue;
        };
        let entry = adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(
            cursor.session_state().session_state(),
            &task.task_id,
        )
        .map_err(|error| crate::error::SessionError::message(error.to_string()))?
        .ok_or_else(|| {
            crate::error::SessionError::message("Committed task receipt has no invocation.")
        })?;
        let session = cursor.session_state().session();
        if entry.address.run_id != task.task_run_id
            || entry.address.hook_token != task.task_inbox_token
            || if task.reference {
                !entry.task.references.contains(receipt)
            } else {
                entry.task.receipt.as_ref() != Some(receipt)
            }
            || !receipt.task.as_ref().is_some_and(|owner| {
                owner.matches_result(receipt)
                    && owner.kind == entry.task.metadata.kind
                    && owner.session_id == session.session_id
                    && owner.task_id == entry.task.task_id
                    && owner.owner_turn_id == entry.origin.turn_id
                    && owner.owner_call_id == entry.call_id
                    && owner.phase == adam_protocol::TaskCallPhase::Receipt
            })
        {
            return Err(crate::error::SessionError::message(
                "Committed task receipt differs from its invocation.",
            ));
        }
        if !task.reference
            && let Some(source) = source
        {
            crate::session::delivery_publication::task_publication::publish_started(
                cursor, source, &entry,
            )
            .await?;
        }
        cursor
            .publish_task_result(children, receipt.clone(), cancellation.clone())
            .await?;
        if let Some(view) = adam_tasks::workflow_tool_runs::read_workflow_task_view(&entry.task)
            .map_err(|error| crate::error::SessionError::message(error.to_string()))?
        {
            crate::session_workflow_tool_run::publish_task_call_outcome(
                cursor, children, &entry, &view, receipt,
            )
            .await?;
        }
    }
    Ok(())
}

/// Releases task events only after the parent session index committed
/// (`acknowledgeDelegatedTasksStep`): every task run started by the step waits for `ready` on its
/// inbox before it runs its body, so nothing it sends can race this turn's commit.
pub async fn acknowledge_delegated_tasks_step(
    ctx: &WorkflowCtx,
    tasks: &[StartedBackgroundTask],
) -> Result<(), WorkflowError> {
    for task in tasks {
        if task.reference {
            continue;
        }
        let owner = send_task_command_to_owner(
            ctx,
            &task.task_inbox_token,
            &TaskCommand::Ready,
            Some(DELEGATED_TASK_COMMAND_RETRY),
        )
        .await?;
        if owner.is_delivered() {
            continue;
        }
        // The run may simply have finished already; only a still-running run that refuses the
        // handshake is an error.
        let status = read_run_status(ctx, &task.task_run_id).await?;
        if matches!(status.as_deref(), Some("completed") | Some("cancelled")) {
            continue;
        }
        return Err(WorkflowError::failed(format!(
            "Task run \"{}\" did not accept its readiness command.",
            task.task_id
        )));
    }
    Ok(())
}

/// Silently terminates a task whose child dispatch failed before parent indexing
/// (`rejectDelegatedDispatch`).
pub async fn reject_delegated_dispatch(
    ctx: &WorkflowCtx,
    task: &BackgroundWorkflowToolRun,
    error: JsonValue,
) -> Result<(), WorkflowError> {
    send_task_command(
        ctx,
        &task.address.hook_token,
        &TaskCommand::RejectDispatch { data: error },
        Some(DELEGATED_TASK_COMMAND_RETRY),
    )
    .await?;
    Ok(())
}

/// One run's terminal status, as a journaled read (`getRun(runId).status`).
async fn read_run_status(ctx: &WorkflowCtx, run_id: &str) -> Result<Option<String>, WorkflowError> {
    let payload = serde_json::json!({ "runId": run_id });
    let value = ctx
        .step("readTaskRunStatus", payload, |step, input| async move {
            let run_id = input
                .get("runId")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string();
            Ok(match step.engine().get_run(&run_id).status().await {
                Ok(status) => JsonValue::String(status.as_str().to_string()),
                Err(_) => JsonValue::Null,
            })
        })
        .await?;
    Ok(value.as_str().map(str::to_string))
}
