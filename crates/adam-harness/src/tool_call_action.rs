//! `harness/tool-call-action.ts`.

use adam_protocol::{JsonValue, ToolCallActionRequest};

use crate::coordination::resolve_tool_call_input_object;
use crate::error::HarnessResult;

/// Creates a runtime tool-call action shape from a model tool call.
pub fn create_runtime_tool_call_action_from_tool_call(
    tool_call_id: &str,
    tool_name: &str,
    input: &JsonValue,
) -> HarnessResult<ToolCallActionRequest> {
    Ok(ToolCallActionRequest {
        parent_call_id: None,
        call_id: tool_call_id.to_string(),
        input: resolve_tool_call_input_object(input, tool_call_id, tool_name)?,
        kind: Default::default(),
        tool_name: tool_name.to_string(),
    })
}

#[cfg(test)]
mod tests {
    //! The `createRuntimeToolCallActionFromToolCall` cases of `harness/input-requests.test.ts`.
    //! eve's "omits undefined properties from tool call input objects" has no Rust counterpart:
    //! a `JsonValue` object cannot hold an `undefined` property.

    use super::*;
    use serde_json::json;

    #[test]
    fn creates_a_tool_call_action_from_a_typed_tool_call() {
        let result = create_runtime_tool_call_action_from_tool_call(
            "call-123",
            "bash",
            &json!({ "command": "ls -la" }),
        )
        .unwrap();

        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({
                "callId": "call-123",
                "input": { "command": "ls -la" },
                "kind": "tool-call",
                "toolName": "bash",
            })
        );
    }

    #[test]
    fn defaults_to_empty_object_when_input_is_undefined() {
        let result = create_runtime_tool_call_action_from_tool_call(
            "call-456",
            "read_file",
            &JsonValue::Null,
        )
        .unwrap();

        assert!(result.input.is_empty());
    }

    #[test]
    fn includes_the_tool_name_when_tool_call_input_is_not_a_json_object() {
        let error = create_runtime_tool_call_action_from_tool_call("call-123", "bash", &json!([]))
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Failed to parse tool-call arguments for \"bash\" (call-123): Expected a JSON-serializable object."
        );
    }
}
