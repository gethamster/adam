use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

/// Smoke-test fixture: resolves a tool only when the session was started via the
/// `metadata-provider` channel. Verifies that `DynamicResolveContext.channel.metadata`
/// surfaces the channel's `metadata(state)` projection.
async fn resolve_turn(
    _event: JsonValue,
    ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    // `ctx.channel.kind` is always the `channel:<name>` registry key
    // (`resolve_channel_definition` in `crates/adam-channel/src/resolved.rs`), never the bare
    // `.kind_hint(..)` string authored in `agent/channels/metadata-provider.rs`.
    if ctx.channel.kind.as_deref() != Some("channel:metadata-provider") {
        return Ok(DynamicToolResult::None);
    }
    let Some(metadata) = ctx.channel.metadata.clone() else {
        return Ok(DynamicToolResult::None);
    };
    let topic = metadata.get("topic").and_then(JsonValue::as_str).map(str::to_string);
    let Some(topic) = topic else {
        return Ok(DynamicToolResult::None);
    };
    let context_messages = metadata
        .get("contextMessages")
        .cloned()
        .unwrap_or(JsonValue::Array(vec![]));
    let channel_kind = ctx.channel.kind.clone();

    let tool = ToolDefinition::new(
        "Returns channel metadata visible to this resolver. Only call when the user asks to \
         read channel context.",
        empty_object_schema(),
        Arc::new(move |_input: JsonValue, _ctx| {
            let topic = topic.clone();
            let context_messages = context_messages.clone();
            let channel_kind = channel_kind.clone();
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "channelKind": channel_kind,
                    "topic": topic,
                    "contextMessages": context_messages,
                })))
            })
        }),
    );
    Ok(DynamicToolResult::Single(Arc::new(tool)))
}

adam::dynamic!(tools {
    "turn.started": resolve_turn,
});
