//! `harness/tool-presentation.ts`.

use adam_definitions::tool::LabelProgressFn;
use adam_protocol::{ActionPresentation, ActionPresentationByCallId, JsonObject, JsonValue};

use crate::execute_tool::HarnessToolDefinition;
use crate::presentation_text::normalize_presentation_text;

pub fn project_result_presentation(
    definition: Option<&HarnessToolDefinition>,
    call_id: &str,
    input: Option<&JsonObject>,
    output: &JsonValue,
) -> Option<ActionPresentationByCallId> {
    project_presentation_text(
        definition
            .and_then(|d| d.label.as_ref())
            .and_then(|l| l.complete.as_ref()),
        call_id,
        input,
        output,
    )
}

pub fn project_delta_presentation(
    definition: Option<&HarnessToolDefinition>,
    call_id: &str,
    input: Option<&JsonObject>,
    output: &JsonValue,
) -> Option<ActionPresentationByCallId> {
    project_presentation_text(
        definition
            .and_then(|d| d.label.as_ref())
            .and_then(|l| l.delta.as_ref()),
        call_id,
        input,
        output,
    )
}

fn project_presentation_text(
    project: Option<&LabelProgressFn>,
    call_id: &str,
    input: Option<&JsonObject>,
    value: &JsonValue,
) -> Option<ActionPresentationByCallId> {
    let project = project?;
    let input = input?;
    let text = normalize_presentation_text(&project(&JsonValue::Object(input.clone()), value));
    if text.is_empty() {
        return None;
    }
    let mut presentation = ActionPresentationByCallId::new();
    presentation.insert(
        call_id.to_string(),
        ActionPresentation { label: Some(text) },
    );
    Some(presentation)
}
