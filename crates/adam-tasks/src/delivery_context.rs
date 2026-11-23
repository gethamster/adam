//! `tasks/delivery-context.ts`.

use adam_protocol::{
    DeliverHookPayload, JsonObject, JsonValue, StepInput, TaskDeliveryPolicy, TaskViewState,
    UserMessageKind,
};

use crate::cohorts::get_task_cohort_id;
use crate::error::TaskResult;
use crate::workflow_tool_runs::{
    BackgroundWorkflowToolRun, get_background_workflow_tool_runs, read_workflow_task_view,
    task_results_discarded,
};

pub const TASK_DELIVERY_CONTEXT_LABEL: &str = "[Task state]";

pub const TASK_DELIVERY_INITIATING_INSTRUCTION: &str = "Background task reporting: launch acknowledgement\nThe latest [Task state] message is runtime-authored and lists background tasks accepted so far from the current turn. They continue independently after this turn.\n\nContinue carrying out the user's request, including starting any remaining background work. When no further tool calls are needed in this turn, send one brief user-facing acknowledgement that the background work has started. Do not report results that are not available yet. Usually end the turn after the acknowledgement; use task_wait sparingly if withholding a reply until a useful result is necessary. Results arrive automatically without waiting.";

pub const TASK_DELIVERY_SETTLED_INSTRUCTION: &str = "Background task reporting\nFor this background-task update, the accompanying [Task state] message is runtime-authored and lists the settled tasks in this cohort and their available terminal outputs. Report their useful results together in one user-facing response without repeating results already reported. Do not reply with <eve-empty-delivery/>.";

/// The `auto` task-delivery policy's guidance for every background-task wake
/// (`TASK_DELIVERY_AUTO_INSTRUCTION`): report what is useful now, otherwise stay silent.
pub const TASK_DELIVERY_AUTO_INSTRUCTION: &str = "Background task reporting\nFor this background-task update, the accompanying [Task state] message is runtime-authored and lists the whole cohort, including pending tasks and every available terminal output. A received result has not necessarily been reported to the user. Report new results only when they are useful independently of unfinished work. When that work settles, combine its results with any previously withheld results. If there is nothing new and useful to report, reply with exactly <eve-empty-delivery/>. Do not repeat results already reported or send an acknowledgement just to say you are waiting.";

/// The framework message kind stamped on task-produced step input.
pub const BACKGROUND_TASK_FRAMEWORK_MESSAGE_KIND: &str = "execution.background_task";

/// Returns task delivery provenance when a child task wakes its parent.
///
/// Recognizes a `deliver` payload carrying a string `taskDeliveryId`, independently of the rest of
/// its shape; the decoded payload is returned alongside that id.
pub fn get_background_task_delivery(input: &JsonValue) -> Option<(DeliverHookPayload, String)> {
    let object = input.as_object()?;
    if object.get("kind").and_then(JsonValue::as_str) != Some("deliver") {
        return None;
    }
    let task_delivery_id = object.get("taskDeliveryId")?.as_str()?.to_string();
    let payload: DeliverHookPayload = serde_json::from_value(input.clone()).ok()?;
    Some((payload, task_delivery_id))
}

/// Returns the task delivery id when a decoded deliver payload is task-owned.
pub fn background_task_delivery_id(payload: &DeliverHookPayload) -> Option<&str> {
    payload.task_delivery_id.as_deref()
}

/// Marks a task-produced user message before the harness coalesces delivery results
/// (`markBackgroundTaskStepInput`): a step input carrying a message is stamped with the
/// `execution.background_task` framework kind; one without a message is returned unchanged.
pub fn mark_background_task_step_input(input: StepInput) -> StepInput {
    if input.message.is_none() {
        return input;
    }
    StepInput {
        framework_message_kind: Some(UserMessageKind::ExecutionBackgroundTask),
        ..input
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CohortPhase {
    Pending,
    Settled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskDeliveryContext {
    pub context: String,
    pub phase: CohortPhase,
    pub root_turn_id: String,
}

/// Projects the report group without changing the delivered task's activity root.
///
/// Under the `auto` policy a pending cohort also carries the outputs its members have already
/// produced, so the model can report them now or combine them later.
pub fn resolve_task_delivery_context(
    state: Option<&JsonObject>,
    task_delivery_id: &str,
    task_delivery_policy: TaskDeliveryPolicy,
) -> TaskResult<Option<TaskDeliveryContext>> {
    let entries = get_background_workflow_tool_runs(state)?
        .into_iter()
        .filter_map(|entry| match task_results_discarded(&entry.task) {
            Ok(false) => Some(Ok(entry)),
            Ok(true) => None,
            Err(error) => Some(Err(error)),
        })
        .collect::<TaskResult<Vec<_>>>()?;
    let Some(delivered) = entries
        .iter()
        .find(|entry| task_delivery_id.starts_with(&format!("{}:", entry.task.task_id)))
    else {
        return Ok(None);
    };
    let cohort: Vec<&BackgroundWorkflowToolRun> = entries
        .iter()
        .filter(|entry| get_task_cohort_id(&entry.task) == get_task_cohort_id(&delivered.task))
        .collect();
    let (context, phase) =
        project_task_cohort(&cohort, task_delivery_policy == TaskDeliveryPolicy::Auto)?;
    Ok(Some(TaskDeliveryContext {
        context,
        phase,
        root_turn_id: delivered.origin.turn_id.clone(),
    }))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitiatingTaskContext {
    pub context: String,
}

/// Returns model context for durable tasks launched by the active parent turn.
pub fn resolve_initiating_task_context(
    state: Option<&JsonObject>,
    turn_id: &str,
) -> TaskResult<Option<InitiatingTaskContext>> {
    let entries = get_background_workflow_tool_runs(state)?
        .into_iter()
        .filter_map(|entry| match task_results_discarded(&entry.task) {
            Ok(false) => Some(Ok(entry)),
            Ok(true) => None,
            Err(error) => Some(Err(error)),
        })
        .collect::<TaskResult<Vec<_>>>()?;
    let cohort: Vec<&BackgroundWorkflowToolRun> = entries
        .iter()
        .filter(|entry| entry.origin.turn_id == turn_id)
        .collect();
    if !cohort.iter().any(|entry| entry.task.outcome.is_none()) {
        return Ok(None);
    }
    let (context, _) = project_task_cohort(&cohort, false)?;
    Ok(Some(InitiatingTaskContext { context }))
}

fn project_task_cohort(
    cohort: &[&BackgroundWorkflowToolRun],
    include_partial_outputs: bool,
) -> TaskResult<(String, CohortPhase)> {
    let settled = cohort.iter().all(|entry| entry.task.outcome.is_some());
    let mut tasks = Vec::with_capacity(cohort.len());
    for entry in cohort {
        let view = read_workflow_task_view(&entry.task)?;
        let mut task = JsonObject::new();
        task.insert(
            "name".into(),
            JsonValue::String(entry.task.metadata.name.clone()),
        );
        if (settled || include_partial_outputs)
            && let Some(view) = &view
        {
            let output = match &view.state {
                TaskViewState::Completed { last_output } => {
                    Some(serde_json::to_value(last_output).expect("serializes"))
                }
                TaskViewState::Failed { last_output } => {
                    Some(serde_json::to_value(last_output).expect("serializes"))
                }
                _ => None,
            };
            if let Some(output) = output {
                task.insert("output".into(), output);
            }
        }
        let status = view
            .as_ref()
            .map(|view| serde_json::to_value(view.status()).expect("serializes"))
            .unwrap_or_else(|| JsonValue::String("pending".into()));
        task.insert("status".into(), status);
        task.insert(
            "taskId".into(),
            JsonValue::String(entry.task.task_id.clone()),
        );
        tasks.push(JsonValue::Object(task));
    }
    let mut payload = JsonObject::new();
    payload.insert("tasks".into(), JsonValue::Array(tasks));
    let context = format!(
        "{TASK_DELIVERY_CONTEXT_LABEL}\n{}",
        serde_json::to_string(&JsonValue::Object(payload)).expect("serializes")
    );
    Ok((
        context,
        if settled {
            CohortPhase::Settled
        } else {
            CohortPhase::Pending
        },
    ))
}
