//! `tasks/session-task-cohorts.ts`.

use std::collections::{BTreeMap, BTreeSet};

use adam_protocol::JsonObject;

use crate::error::TaskResult;
use crate::workflow_tool_runs::{WorkflowTaskPayload, get_background_workflow_tool_runs};

/// An entry without a join target starts its own cohort.
pub fn get_task_cohort_id(task: &WorkflowTaskPayload) -> &str {
    task.cohort_id.as_deref().unwrap_or(&task.task_id)
}

/// Maps every background task id to its cohort id, in registry order.
pub fn get_session_task_cohorts(state: Option<&JsonObject>) -> TaskResult<Vec<(String, String)>> {
    Ok(get_background_workflow_tool_runs(state)?
        .into_iter()
        .map(|entry| {
            let cohort = get_task_cohort_id(&entry.task).to_string();
            (entry.task.task_id, cohort)
        })
        .collect())
}

/// [`get_session_task_cohorts`] as a lookup map.
pub fn get_session_task_cohort_map(
    state: Option<&JsonObject>,
) -> TaskResult<BTreeMap<String, String>> {
    Ok(get_session_task_cohorts(state)?.into_iter().collect())
}

/// Ids of every background task whose parent-recorded outcome is already set
/// (`getBackgroundTasks(state).query({ state: "working" })`'s complement): a task without a
/// recorded outcome is "working", one with an outcome is not, regardless of whether the input
/// queue ever admitted a notification for it. `session.cancel({ tasks: true })` records a
/// cancelled task's terminal view directly on session state without enqueueing one
/// (`cancel_all_indexed_session_tasks`), so this is the only reliable source of truth for which
/// cohort members are still outstanding.
pub fn get_session_resolved_task_ids(state: Option<&JsonObject>) -> TaskResult<BTreeSet<String>> {
    Ok(get_background_workflow_tool_runs(state)?
        .into_iter()
        .filter(|entry| entry.task.outcome.is_some())
        .map(|entry| entry.task.task_id)
        .collect())
}
