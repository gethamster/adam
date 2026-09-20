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
        call_id: tool_call_id.to_string(),
        input: resolve_tool_call_input_object(input, tool_call_id, tool_name)?,
        kind: Default::default(),
        tool_name: tool_name.to_string(),
    })
}
