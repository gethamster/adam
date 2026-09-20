//! Dispatching one coordination batch (`execution/coordination-dispatch-step.ts`,
//! `execution/coordination-dispatch-shared.ts`).
//!
//! When a harness step parks with a pending coordination batch, the session owner performs the
//! work the harness deferred: it starts a durable run for every workflow task and asks the child
//! session runtime to dispatch every agent delegation. Results that settle immediately are
//! returned; the rest arrive through the session inbox.

use adam_harness::coordination::get_pending_coordination_batch;
use adam_protocol::{
    RuntimeActionRequest, RuntimeActionResult, ToolResultActionResult, WorkflowToolRunOwner,
};
use adam_workflow::WorkflowCtx;

use crate::child_session_runtime::ChildSessionRuntime;
use crate::error::SessionResult;
use crate::session::state_cursor::SessionStateCursor;
use crate::session::turn_step::TurnStepDependencies;
use crate::tools::workflow::start::{StartWorkflowTaskInput, start_workflow_task};

/// Performs the deferred work of one coordination batch.
pub async fn dispatch_coordination(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    owner: &WorkflowToolRunOwner,
    _deps: &TurnStepDependencies,
) -> SessionResult<Vec<RuntimeActionResult>> {
    let Some(batch) = get_pending_coordination_batch(cursor.session_state().session_state()) else {
        return Ok(Vec::new());
    };
    let mut results: Vec<RuntimeActionResult> = Vec::new();

    // Framework task controls the harness deferred to the owner (`task_cancel`).
    let runtime_actions: Vec<RuntimeActionRequest> = batch
        .runtime_actions
        .iter()
        .cloned()
        .map(RuntimeActionRequest::from)
        .collect();
    if !runtime_actions.is_empty() {
        let (transition, dispatched) = children
            .dispatch_agent_coordination(
                cursor.serialized_context(),
                cursor.session_state(),
                &runtime_actions,
            )
            .await?;
        cursor.apply(&transition).await?;
        results.extend(dispatched);
    }

    // Authored workflow tools and subagent workflow tasks.
    for task in &batch.tasks {
        match start_workflow_task(
            ctx,
            cursor,
            StartWorkflowTaskInput {
                owner: owner.clone(),
                task: task.clone(),
                event: batch.event.clone(),
            },
        )
        .await
        {
            Ok(None) => {}
            Ok(Some(result)) => results.push(RuntimeActionResult::ToolResult(result)),
            Err(error) => results.push(RuntimeActionResult::ToolResult(ToolResultActionResult {
                call_id: task.call_id.clone(),
                is_error: Some(true),
                kind: Default::default(),
                output: crate::workflow_errors::normalize_serializable_error(&error),
                tool_name: task.tool_name.clone(),
            })),
        }
    }
    Ok(results)
}
