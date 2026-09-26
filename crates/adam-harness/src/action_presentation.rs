//! `harness/action-presentation.ts`.

use adam_protocol::{
    ActionPresentation, ActionPresentationByCallId, JsonValue, RuntimeActionRequest,
};

use crate::coordination::create_runtime_action_request_from_tool_call;
use crate::error::HarnessResult;
use crate::execute_tool::HarnessToolDefinition;
use crate::presentation_text::normalize_presentation_text;
use crate::step_hooks::StepToolCall;
use crate::types::HarnessToolMap;

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeActionRequestProjection {
    pub action: RuntimeActionRequest,
    pub presentation_label: Option<String>,
}

pub fn create_presented_runtime_action_request_from_tool_call(
    tool_call: &StepToolCall,
    tools: &HarnessToolMap,
) -> HarnessResult<RuntimeActionRequestProjection> {
    let action = create_runtime_action_request_from_tool_call(tool_call, tools)?;
    let presentation_label = project_tool_start_label(
        tools.get(&tool_call.tool_name),
        &JsonValue::Object(action.input().clone()),
    );
    Ok(RuntimeActionRequestProjection {
        action,
        presentation_label,
    })
}

/// Calls a tool's start label callback with a detached, JSON-safe input copy. A callback that
/// panics is treated as producing no label, mirroring eve's try/catch around the label call.
pub fn project_tool_start_label(
    definition: Option<&HarnessToolDefinition>,
    input: &JsonValue,
) -> Option<String> {
    let start = definition?.label.as_ref()?.start.as_ref()?;
    let label = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| start(input))).ok()?;
    let label = normalize_presentation_text(&label);
    (!label.is_empty()).then_some(label)
}

pub fn collect_action_presentation(
    actions: &[RuntimeActionRequestProjection],
) -> Option<ActionPresentationByCallId> {
    let presentation: ActionPresentationByCallId = actions
        .iter()
        .filter_map(|entry| {
            entry.presentation_label.as_ref().map(|label| {
                (
                    entry.action.call_id().to_string(),
                    ActionPresentation {
                        label: Some(label.clone()),
                    },
                )
            })
        })
        .collect();
    (!presentation.is_empty()).then_some(presentation)
}
