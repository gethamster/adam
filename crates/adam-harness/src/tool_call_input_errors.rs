//! `harness/tool-call-input-errors.ts`.

use adam_protocol::JsonValue;

use crate::action_presentation::{
    RuntimeActionRequestProjection, create_presented_runtime_action_request_from_tool_call,
};
use crate::coordination::resolve_tool_call_input_object;
use crate::error::HarnessError;
use crate::step_hooks::{StepToolCall, StepToolError};
use crate::types::HarnessToolMap;

/// True when the model call marked the tool call invalid (unparsable JSON or an unknown tool).
pub fn is_invalid_tool_call(tool_call: &StepToolCall) -> bool {
    tool_call.invalid.is_some()
}

pub fn create_invalid_tool_call_input_error(
    error: &HarnessError,
    tool_call: &StepToolCall,
) -> StepToolError {
    StepToolError {
        tool_call_id: tool_call.tool_call_id.clone(),
        tool_name: tool_call.tool_name.clone(),
        input: tool_call.input.clone(),
        error: error.error_message(),
        provider_executed: tool_call.provider_executed,
    }
}

/// Resolves a provider-executed tool call into an observable runtime-action request, or the
/// synthesized tool error when the model emitted arguments that cannot satisfy the JSON-object
/// contract.
pub fn resolve_provider_tool_call_request(
    tool_call_id: &str,
    tool_name: &str,
    input: Option<&JsonValue>,
    tools: &HarnessToolMap,
) -> Result<RuntimeActionRequestProjection, StepToolError> {
    let tool_call = StepToolCall {
        tool_call_id: tool_call_id.to_string(),
        tool_name: tool_name.to_string(),
        input: input.cloned().unwrap_or(JsonValue::Null),
        raw_input: None,
        provider_executed: true,
        invalid: None,
        dynamic: false,
        provider_metadata: None,
    };
    match create_presented_runtime_action_request_from_tool_call(&tool_call, tools) {
        Ok(request) => Ok(request),
        Err(error @ HarnessError::Type(_)) => {
            Err(create_invalid_tool_call_input_error(&error, &tool_call))
        }
        Err(error) => Err(StepToolError {
            tool_call_id: tool_call_id.to_string(),
            tool_name: tool_name.to_string(),
            input: tool_call.input,
            error: error.error_message(),
            provider_executed: true,
        }),
    }
}

pub fn get_invalid_tool_call_input_error(tool_call: &StepToolCall) -> Option<StepToolError> {
    if is_invalid_tool_call(tool_call) {
        return None;
    }
    match resolve_tool_call_input_object(
        &tool_call.input,
        &tool_call.tool_call_id,
        &tool_call.tool_name,
    ) {
        Ok(_) => None,
        Err(error) => Some(create_invalid_tool_call_input_error(&error, tool_call)),
    }
}
