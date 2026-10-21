//! Result and lookup helpers shared by the task-control executors
//! (`execution/tasks/parent/control-shared.ts`).

use adam_protocol::{JsonValue, TaskView, ToolCallActionRequest, ToolResultActionResult};
use adam_tasks::json::task_views_to_json;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, find_background_workflow_tool_run,
};

use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};

/// Either the owned index entries or the ids this session does not own.
#[derive(Clone, Debug, PartialEq)]
pub enum TaskEntryLookup {
    Found(Vec<BackgroundWorkflowToolRun>),
    Unknown(Vec<String>),
}

/// Resolves owned index entries, or the ids this session does not own (`lookupTaskEntries`).
pub fn lookup_task_entries(
    state: Option<&adam_harness::types::SessionStateMap>,
    task_ids: &[String],
) -> SessionResult<TaskEntryLookup> {
    let mut entries = Vec::new();
    let mut unknown = Vec::new();
    for task_id in task_ids {
        match find_background_workflow_tool_run(state, task_id)
            .map_err(|error| SessionError::message(error.to_string()))?
        {
            Some(entry) => entries.push(entry),
            None => unknown.push(task_id.clone()),
        }
    }
    Ok(if unknown.is_empty() {
        TaskEntryLookup::Found(entries)
    } else {
        TaskEntryLookup::Unknown(unknown)
    })
}

/// [`lookup_task_entries`] against a durable session snapshot.
pub fn lookup_task_entries_in(
    session_state: &DurableSessionState,
    task_ids: &[String],
) -> SessionResult<TaskEntryLookup> {
    let durable = crate::durable_session_store::read_durable_session(session_state)
        .map_err(|error| SessionError::message(error.to_string()))?;
    lookup_task_entries(durable.state.as_ref(), task_ids)
}

/// One successful task-control result carrying full task views (`createTaskViewsResult`).
pub fn create_task_views_result(
    action: &ToolCallActionRequest,
    views: &[TaskView],
) -> SessionResult<ToolResultActionResult> {
    Ok(ToolResultActionResult {
        parent_call_id: None,
        call_id: action.call_id.clone(),
        is_error: None,
        kind: Default::default(),
        output: task_views_to_json(views)
            .map_err(|error| SessionError::message(error.to_string()))?,
        tool_name: action.tool_name.clone(),
    })
}

/// One task-control error the model can act on (`createTaskControlError`).
pub fn create_task_control_error(
    action: &ToolCallActionRequest,
    message: impl Into<String>,
) -> ToolResultActionResult {
    ToolResultActionResult {
        parent_call_id: None,
        call_id: action.call_id.clone(),
        is_error: Some(true),
        kind: Default::default(),
        output: serde_json::json!({ "message": message.into() }),
        tool_name: action.tool_name.clone(),
    }
}

/// The ownership error for ids outside this session's task index (`createUnknownTasksError`).
pub fn create_unknown_tasks_error(
    action: &ToolCallActionRequest,
    unknown: &[String],
) -> ToolResultActionResult {
    create_task_control_error(
        action,
        format!(
            "Unknown task ids: {}. Tasks belong to the session that created them.",
            unknown.join(", ")
        ),
    )
}

/// The `taskIds` argument of one task-control call, dropping blanks (`readTaskIds`).
pub fn read_task_ids(input: &adam_protocol::JsonObject) -> Option<Vec<String>> {
    let JsonValue::Array(values) = input.get("taskIds")? else {
        return None;
    };
    Some(
        values
            .iter()
            .filter_map(JsonValue::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(str::to_string)
            .collect(),
    )
}
