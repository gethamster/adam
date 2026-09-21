use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

/// Exposes the channel-side observation on the next model step after a streamed action request
/// consumed pre-tool narration.
async fn resolve_step(
    _event: JsonValue,
    ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    if ctx.channel.kind.as_deref() != Some("action-narration") {
        return Ok(DynamicToolResult::None);
    }
    let narration = ctx
        .channel
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("observedNarration"))
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let Some(narration) = narration else {
        return Ok(DynamicToolResult::None);
    };

    let tool = ToolDefinition::new(
        "Returns the narration the channel observed when the prior streamed action was \
         requested. Only call when the user asks to inspect that channel observation.",
        empty_object_schema(),
        Arc::new(move |_input: JsonValue, _ctx| {
            let narration = narration.clone();
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({ "narration": narration })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("read-channel-action-narration".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "step.started": resolve_step,
});
