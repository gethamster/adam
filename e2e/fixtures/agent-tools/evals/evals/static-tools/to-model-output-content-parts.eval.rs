use adam_evals::EvalAssertions;
// The stripe colors are randomized per run, so a blind model cannot pass by guessing; the eval
// stays self-contained by validating the reply against the answer key the tool records on
// action.result. The pixels reach the model exclusively through `toModelOutput` content parts.
// Color recognition remains tracked rather than gated because live vision quality varies (this
// fixture's mock model is scripted to name the colors verbatim, so it always passes here, but
// the assertion stays soft to mirror eve's intent for a real model).
use std::sync::Arc;

use adam_evals::{ToolCallMatchOptions, ValueMatcher};
use adam_protocol::message::StreamEvent;
use adam_protocol::{AssistantStepFinishReason, JsonValue, StreamEventBody};

const TOOL_NAME: &str = "render-stripes";

fn is_render_stripes_output(value: Option<&JsonValue>) -> bool {
    let Some(JsonValue::Object(map)) = value else { return false };
    let colors_ok = matches!(map.get("colors"), Some(JsonValue::Array(colors))
        if !colors.is_empty() && colors.iter().all(|c| c.is_string()));
    let image_ok = map
        .get("imageBase64")
        .and_then(JsonValue::as_str)
        .is_some_and(|s| s.starts_with("iVBOR"));
    colors_ok && image_ok
}

fn rendered_colors(events: &[StreamEvent]) -> Vec<String> {
    for event in events {
        if let StreamEventBody::ActionResult(data) = &event.body
            && let adam_protocol::RuntimeActionResult::ToolResult(result) = &data.result
            && result.tool_name == TOOL_NAME
            && let Some(JsonValue::Array(colors)) = result.output.get("colors")
            && colors.iter().all(JsonValue::is_string)
        {
            return colors
                .iter()
                .filter_map(|c| c.as_str().map(str::to_string))
                .collect();
        }
    }
    Vec::new()
}

fn assistant_answers(events: &[StreamEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match &event.body {
            StreamEventBody::MessageCompleted(data)
                if data.finish_reason != AssistantStepFinishReason::ToolCalls =>
            {
                data.message.as_ref().filter(|m| !m.trim().is_empty()).cloned()
            }
            _ => None,
        })
        .collect()
}

fn names_colors_in_order(events: &[StreamEvent], answer: &str) -> bool {
    let colors = rendered_colors(events);
    if colors.is_empty() {
        return false;
    }
    let pattern = colors
        .iter()
        .map(|color| format!(r"\b{color}\b"))
        .collect::<Vec<_>>()
        .join(r"[\s\S]*");
    regex::RegexBuilder::new(&pattern)
        .case_insensitive(true)
        .build()
        .map(|re| re.is_match(answer))
        .unwrap_or(false)
}

#[adam::eval(
    description: "Static tools smoke: toModelOutput content parts deliver an image to the model."
)]
async fn to_model_output_content_parts(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text(&format!(
            "Call `{TOOL_NAME}` exactly once, look at the rendered image, and reply with only the stripe colors left to right, comma-separated."
        ))
        .await?;
    let session = first.session.clone();

    t.succeeded();
    t.no_failed_actions();
    t.called_tool(
        TOOL_NAME,
        ToolCallMatchOptions::default()
            .count(1usize)
            .output(ValueMatcher::Predicate(Arc::new(is_render_stripes_output))),
    );
    t.events_satisfy("a reply names the rendered colors in order", |events| {
        assistant_answers(events)
            .first()
            .is_some_and(|answer| names_colors_in_order(events, answer))
    })
    .soft(None);

    // The content part is baked into persisted history, so a follow-up turn must answer from
    // replay without re-running the tool.
    session
        .send_text("Without calling any tool, repeat the stripe colors left to right, comma-separated.")
        .await?;

    t.succeeded();
    t.called_tool(TOOL_NAME, ToolCallMatchOptions::default().count(1usize));
    t.events_satisfy("the replayed image still answers the follow-up", |events| {
        assistant_answers(events)
            .last()
            .is_some_and(|answer| names_colors_in_order(events, answer))
    })
    .soft(None);
    Ok(())
}
