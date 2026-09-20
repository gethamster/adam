//! Projection of tool outcomes into `action.result` payloads (`harness/action-result-helpers.ts`).

use adam_protocol::{JsonValue, ToolContentPart, ToolResultActionResult, ToolResultOutput};

use crate::authorization::{
    authorization_pending_as_json_object, is_authorization_pending_model_output,
    parse_authorization_signal, read_pending_connections,
};
use crate::step_hooks::{StepToolError, StepToolResult};

/// Coerces framework-owned sentinel values into their JSON-safe shape.
fn to_json_value(value: &JsonValue) -> JsonValue {
    if let Some(signal) = parse_authorization_signal(value) {
        let connections: Vec<String> = signal
            .challenges
            .iter()
            .map(|entry| entry.name.clone())
            .collect();
        return authorization_pending_as_json_object(&connections);
    }
    if is_authorization_pending_model_output(value) {
        return authorization_pending_as_json_object(&read_pending_connections(value));
    }
    value.clone()
}

/// The single coercion point for `action.result` projection: always the raw output, never the
/// `to_model_output` projection.
pub fn create_runtime_tool_result_from_value(
    call_id: &str,
    tool_name: &str,
    output: &JsonValue,
    is_error: bool,
) -> ToolResultActionResult {
    ToolResultActionResult {
        call_id: call_id.to_string(),
        is_error: is_error.then_some(true),
        kind: Default::default(),
        output: to_json_value(output),
        tool_name: tool_name.to_string(),
    }
}

pub fn create_runtime_tool_result_from_step_result(
    tool_result: &StepToolResult,
) -> ToolResultActionResult {
    create_runtime_tool_result_from_value(
        &tool_result.tool_call_id,
        &tool_result.tool_name,
        &tool_result.output,
        false,
    )
}

pub fn create_runtime_tool_result_from_tool_error(
    tool_error: &StepToolError,
) -> ToolResultActionResult {
    create_runtime_tool_result_from_value(
        &tool_error.tool_call_id,
        &tool_error.tool_name,
        &JsonValue::String(tool_error.error.clone()),
        true,
    )
}

/// The inline tool-result message part that repairs model history after a local tool error.
pub fn create_tool_result_message_part_from_tool_error(
    tool_error: &StepToolError,
) -> ToolContentPart {
    ToolContentPart::ToolResult {
        tool_call_id: tool_error.tool_call_id.clone(),
        tool_name: tool_error.tool_name.clone(),
        output: ToolResultOutput::ErrorText {
            value: tool_error.error.clone(),
        },
        provider_options: None,
    }
}

/// Builds a result from one tool-result message part (fallback when a result is missing from
/// the step's `tool_results`).
pub fn create_runtime_tool_result_from_message_part(
    tool_call_id: &str,
    tool_name: &str,
    output: &ToolResultOutput,
) -> ToolResultActionResult {
    create_runtime_tool_result_from_value(
        tool_call_id,
        tool_name,
        &tool_result_output_to_json_value(output),
        is_tool_result_error(output),
    )
}

/// Projects a history tool-result output into the JSON value `action.result` carries.
pub fn tool_result_output_to_json_value(output: &ToolResultOutput) -> JsonValue {
    match output {
        ToolResultOutput::Text { value } | ToolResultOutput::ErrorText { value } => {
            JsonValue::String(value.clone())
        }
        ToolResultOutput::Json { value } | ToolResultOutput::ErrorJson { value } => {
            to_json_value(value)
        }
        ToolResultOutput::ExecutionDenied { reason } => serde_json::json!({
            "code": "TOOL_EXECUTION_DENIED",
            "message": reason.clone().unwrap_or_else(|| "Tool execution was denied.".into()),
        }),
        ToolResultOutput::Content { value } => {
            to_json_value(&serde_json::to_value(value).expect("serializes"))
        }
    }
}

pub fn is_tool_result_error(output: &ToolResultOutput) -> bool {
    matches!(
        output,
        ToolResultOutput::ErrorJson { .. }
            | ToolResultOutput::ErrorText { .. }
            | ToolResultOutput::ExecutionDenied { .. }
    )
}
