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
        parent_call_id: None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::ToolResultKind;
    use serde_json::json;

    mod create_runtime_tool_result_from_value {
        use super::*;

        #[test]
        fn normalizes_an_absent_action_result_to_null() {
            assert_eq!(
                create_runtime_tool_result_from_value(
                    "call_empty",
                    "empty",
                    &JsonValue::Null,
                    false
                ),
                ToolResultActionResult {
                    parent_call_id: None,
                    call_id: "call_empty".into(),
                    is_error: None,
                    kind: ToolResultKind,
                    output: JsonValue::Null,
                    tool_name: "empty".into(),
                }
            );
        }

        #[test]
        fn projects_error_messages_for_failed_action_results() {
            assert_eq!(
                create_runtime_tool_result_from_value(
                    "call_failed",
                    "broken",
                    &json!("tool failed"),
                    true
                ),
                ToolResultActionResult {
                    parent_call_id: None,
                    call_id: "call_failed".into(),
                    is_error: Some(true),
                    kind: ToolResultKind,
                    output: json!("tool failed"),
                    tool_name: "broken".into(),
                }
            );
        }
    }

    mod create_runtime_tool_result_from_tool_error {
        use super::*;

        #[test]
        fn projects_tool_error_parts_as_failed_action_results() {
            let tool_error = StepToolError {
                tool_call_id: "call_load_skill".into(),
                tool_name: "load_skill".into(),
                input: json!({ "skill": "demo" }),
                error: r#"No skill named "demo""#.into(),
                provider_executed: false,
            };

            assert_eq!(
                create_runtime_tool_result_from_tool_error(&tool_error),
                ToolResultActionResult {
                    parent_call_id: None,
                    call_id: "call_load_skill".into(),
                    is_error: Some(true),
                    kind: ToolResultKind,
                    output: json!(r#"No skill named "demo""#),
                    tool_name: "load_skill".into(),
                }
            );
        }

        #[test]
        fn repairs_model_history_with_an_inline_error_text_part() {
            let tool_error = StepToolError {
                tool_call_id: "call_load_skill".into(),
                tool_name: "load_skill".into(),
                input: json!({ "skill": "demo" }),
                error: r#"No skill named "demo""#.into(),
                provider_executed: false,
            };

            assert_eq!(
                create_tool_result_message_part_from_tool_error(&tool_error),
                ToolContentPart::ToolResult {
                    tool_call_id: "call_load_skill".into(),
                    tool_name: "load_skill".into(),
                    output: ToolResultOutput::ErrorText {
                        value: r#"No skill named "demo""#.into()
                    },
                    provider_options: None,
                }
            );
        }
    }
}
