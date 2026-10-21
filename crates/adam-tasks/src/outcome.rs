//! Pure outcome projections from `execution/tools/workflow/owner-inbox.ts`.

use adam_protocol::{
    JsonValue, ToolResultActionResult, WorkflowToolRunOutcome, WorkflowToolRunOutcomeMessage,
};

/// Projects a workflow tool run outcome into the tool result the owning harness resumes with.
pub fn workflow_tool_run_outcome_to_tool_result(
    message: &WorkflowToolRunOutcomeMessage,
) -> ToolResultActionResult {
    let from = &message.from;
    match &message.result {
        WorkflowToolRunOutcome::Completed { output } => ToolResultActionResult {
            parent_call_id: None,
            call_id: from.call_id.clone(),
            is_error: None,
            kind: Default::default(),
            output: output.clone(),
            tool_name: from.tool_name.clone(),
        },
        WorkflowToolRunOutcome::Failed { .. } => ToolResultActionResult {
            parent_call_id: None,
            call_id: from.call_id.clone(),
            is_error: Some(true),
            kind: Default::default(),
            output: workflow_tool_run_failure_output(message).expect("failed outcome"),
            tool_name: from.tool_name.clone(),
        },
        WorkflowToolRunOutcome::Cancelled { reason } => ToolResultActionResult {
            parent_call_id: None,
            call_id: from.call_id.clone(),
            is_error: Some(true),
            kind: Default::default(),
            output: JsonValue::String(
                reason
                    .clone()
                    .unwrap_or_else(|| "The workflow tool run was cancelled.".to_string()),
            ),
            tool_name: from.tool_name.clone(),
        },
    }
}

/// The model-visible error output for a failed workflow tool run.
///
/// A JSON object carrying a string `code` passes through verbatim; anything else collapses to its
/// message text. Returns `None` for a non-failed outcome (eve throws a `TypeError`).
pub fn workflow_tool_run_failure_output(
    message: &WorkflowToolRunOutcomeMessage,
) -> Option<JsonValue> {
    let WorkflowToolRunOutcome::Failed { error } = &message.result else {
        return None;
    };
    if error
        .as_object()
        .is_some_and(|object| object.get("code").is_some_and(JsonValue::is_string))
    {
        return Some(error.clone());
    }
    Some(JsonValue::String(error_message(error)))
}

/// `String(error)` / `error.message` for a JSON-carried error value.
pub fn error_message(error: &JsonValue) -> String {
    if let Some(message) = error
        .as_object()
        .and_then(|object| object.get("message"))
        .and_then(JsonValue::as_str)
    {
        return message.to_string();
    }
    match error {
        JsonValue::String(text) => text.clone(),
        JsonValue::Null => "null".to_string(),
        JsonValue::Object(_) => "[object Object]".to_string(),
        JsonValue::Array(items) => items
            .iter()
            .map(error_message)
            .collect::<Vec<_>>()
            .join(","),
        other => other.to_string(),
    }
}
