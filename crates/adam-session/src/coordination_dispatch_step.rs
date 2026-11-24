//! Dispatching one coordination batch (`execution/coordination-dispatch-step.ts`,
//! `execution/coordination-dispatch-shared.ts`).
//!
//! When a harness step parks with a pending coordination batch, the session owner performs the
//! work the harness deferred: it starts a durable run for every workflow task and asks the child
//! session runtime to dispatch every agent delegation. Results that settle immediately are
//! returned; the rest arrive through the session inbox.

use adam_harness::coordination::{PENDING_COORDINATION_BATCH_KEY, get_pending_coordination_batch};
use adam_protocol::{
    RuntimeActionRequest, RuntimeActionResult, ToolResultActionResult, WorkflowToolRunOwner,
};
use adam_workflow::WorkflowCtx;

use crate::child_session_runtime::ChildSessionRuntime;
use crate::durable_session_store::{read_durable_session, replace_durable_session_snapshot};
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
    workflow_agents: &std::collections::BTreeMap<
        String,
        adam_definitions::tool::WorkflowAgentMetadata,
    >,
) -> SessionResult<Vec<RuntimeActionResult>> {
    reject_unsupported_coordination_requests(cursor.session_state())?;
    let Some(mut batch) = get_pending_coordination_batch(cursor.session_state().session_state())
    else {
        return Ok(Vec::new());
    };
    if batch.runtime_actions.is_empty() && batch.tasks.is_empty() {
        return Ok(Vec::new());
    }
    // `prepareCoordinationDispatch`: a batch parked before its turn minted an id borrows the
    // active turn's id, and the repaired batch is persisted before anything is dispatched.
    if batch.event.turn_id.is_empty() {
        batch.event.turn_id =
            adam_harness::active_turn_id::active_turn_id(&cursor.session_state().emission_state);
        let mut durable = read_durable_session(cursor.session_state())?;
        let mut state = durable.state.clone().unwrap_or_default();
        state.insert(
            PENDING_COORDINATION_BATCH_KEY.to_string(),
            serde_json::to_value(&batch)?,
        );
        durable.state = Some(state);
        let session_state = replace_durable_session_snapshot(cursor.session_state(), &durable);
        cursor
            .apply(&crate::child_session_runtime::SessionStateTransition {
                serialized_context: None,
                session_state: Some(session_state),
            })
            .await?;
    }
    let mut results: Vec<RuntimeActionResult> = Vec::new();
    // Refuse and release every invalid request before starting any admitted sibling.
    let mut admitted = Vec::new();
    for task in &batch.tasks {
        if task.has_valid_admission() {
            admitted.push(task);
        } else {
            let refused = crate::tools::workflow::start::refuse_unadmitted_workflow_task(
                cursor,
                task,
                &batch.event,
            )
            .await?;
            results.push(RuntimeActionResult::ToolResult(refused));
        }
    }

    // Framework task controls the harness deferred to the owner (`task_cancel`).
    let runtime_actions: Vec<RuntimeActionRequest> = batch
        .runtime_actions
        .iter()
        .filter(|action| action.tool_name != adam_tools::tools::task_wait::TASK_WAIT_TOOL_NAME)
        .cloned()
        .map(RuntimeActionRequest::from)
        .collect();
    if !runtime_actions.is_empty() {
        let cancel = crate::tasks::parent::dispatch::ChildRuntimeTaskCancel { children };
        for action in &batch.runtime_actions {
            // Waits belong to the active owner loop, where input and durable timers meet.
            if action.tool_name == adam_tools::tools::task_wait::TASK_WAIT_TOOL_NAME {
                continue;
            }
            if !crate::tasks::parent::dispatch::is_task_control_action(action) {
                results.push(RuntimeActionResult::ToolResult(
                    crate::tasks::parent::control_shared::create_task_control_error(
                        action,
                        format!("Unsupported task control \"{}\".", action.tool_name),
                    ),
                ));
                continue;
            }
            let result = crate::tasks::parent::dispatch::execute_task_control_action(
                ctx,
                cursor,
                Some(&cancel),
                action,
            )
            .await?;
            results.push(RuntimeActionResult::ToolResult(result));
        }
        // Anything the subagent tier still wants to do with these actions (nothing today; the
        // default implementation is a no-op) runs after the controls settled.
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
    for task in admitted {
        match start_workflow_task(
            ctx,
            cursor,
            StartWorkflowTaskInput {
                owner: owner.clone(),
                task: task.clone(),
                event: batch.event.clone(),
                agents: workflow_agents.clone(),
                requester: adam_harness::approval_tool_bindings::approved_call_requester(
                    cursor.session_state().session_state(),
                    &cursor.session_state().session().history,
                    &task.call_id,
                )
                .map_err(|error| crate::error::SessionError::message(error.to_string()))?,
            },
        )
        .await
        {
            Ok(None) => {}
            Ok(Some(result)) => results.push(RuntimeActionResult::ToolResult(result)),
            Err(error) if error.is_boundary_hook() || error.is_execution_ownership_lost() => {
                return Err(error);
            }
            Err(error) => results.push(RuntimeActionResult::ToolResult(ToolResultActionResult {
                parent_call_id: None,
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

/// eve's `planDispatch` rejects any request that is neither a task control nor a workflow task
/// (`Unsupported coordination request "<kind>".`) before anything is dispatched. adam's typed
/// batch cannot hold such a request, so without this check the batch would silently read as
/// absent and the turn would wait on calls nobody dispatches.
fn reject_unsupported_coordination_requests(
    session_state: &crate::durable_session_store::DurableSessionState,
) -> SessionResult<()> {
    let Some(requests) = session_state
        .session_state()
        .and_then(|state| state.get(PENDING_COORDINATION_BATCH_KEY))
        .and_then(|batch| batch.get("runtimeActions"))
        .and_then(adam_protocol::JsonValue::as_array)
    else {
        return Ok(());
    };
    for request in requests {
        let kind = request
            .get("kind")
            .and_then(adam_protocol::JsonValue::as_str);
        if !matches!(kind, None | Some("tool-call")) {
            return Err(crate::error::SessionError::message(format!(
                "Unsupported coordination request \"{}\".",
                kind.unwrap_or("undefined")
            )));
        }
    }
    Ok(())
}
