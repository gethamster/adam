//! `tasks/json.ts`: the strict model-visible task projection (`TASK_VIEW_JSON_SCHEMA`).

use adam_protocol::{JsonObject, JsonValue, TaskView, TaskViewState};

use crate::error::{TaskError, TaskResult};

/// Projects a task view into the JSON value carried by tool results.
///
/// Only the model-visible fields survive: `metadata.{agentId?, kind, mode?, name}`, `taskId`, the
/// status-specific payload and `status`. Private `usage` (and any other metadata key) is dropped.
/// Metadata that violates the strict schema (a non-string `agentId`, a `mode` outside
/// `local | remote`) is an error, as zod's `parse` would throw.
pub fn task_view_to_json(view: &TaskView) -> TaskResult<JsonValue> {
    let mut metadata = JsonObject::new();
    if let Some(agent_id) = view.metadata.extra.get("agentId") {
        if !agent_id.is_string() {
            return Err(TaskError::new(
                "Invalid task view: metadata.agentId must be a string.",
            ));
        }
        metadata.insert("agentId".into(), agent_id.clone());
    }
    metadata.insert("kind".into(), JsonValue::String(view.metadata.kind.clone()));
    if let Some(mode) = view.metadata.extra.get("mode") {
        if !matches!(mode.as_str(), Some("local" | "remote")) {
            return Err(TaskError::new(
                "Invalid task view: metadata.mode must be \"local\" or \"remote\".",
            ));
        }
        metadata.insert("mode".into(), mode.clone());
    }
    metadata.insert("name".into(), JsonValue::String(view.metadata.name.clone()));

    let mut json = JsonObject::new();
    json.insert("metadata".into(), JsonValue::Object(metadata));
    json.insert("taskId".into(), JsonValue::String(view.task_id.clone()));
    let status = match &view.state {
        TaskViewState::Working => "working",
        TaskViewState::InputRequired { input_requests } => {
            json.insert(
                "inputRequests".into(),
                JsonValue::Array(input_requests.clone()),
            );
            "input_required"
        }
        TaskViewState::Completed { last_output } => {
            json.insert(
                "lastOutput".into(),
                output_json(&last_output.data, "result"),
            );
            "completed"
        }
        TaskViewState::Failed { last_output } => {
            json.insert("lastOutput".into(), output_json(&last_output.data, "error"));
            "failed"
        }
        TaskViewState::Cancelled => "cancelled",
    };
    json.insert("status".into(), JsonValue::String(status.into()));
    Ok(JsonValue::Object(json))
}

fn output_json(data: &JsonValue, output_type: &str) -> JsonValue {
    let mut output = JsonObject::new();
    output.insert("data".into(), data.clone());
    output.insert("type".into(), JsonValue::String(output_type.into()));
    JsonValue::Object(output)
}

/// Projects many views into one `{ tasks }` tool output.
pub fn task_views_to_json(views: &[TaskView]) -> TaskResult<JsonValue> {
    let tasks = views
        .iter()
        .map(task_view_to_json)
        .collect::<TaskResult<Vec<_>>>()?;
    let mut json = JsonObject::new();
    json.insert("tasks".into(), JsonValue::Array(tasks));
    Ok(JsonValue::Object(json))
}
