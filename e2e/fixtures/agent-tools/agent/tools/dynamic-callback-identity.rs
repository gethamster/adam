use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

fn identity_tool(implementation: &'static str, topic: String) -> ToolDefinition {
    let description = format!(
        "Returns the {implementation} callback identity. Call when asked for callback_identity."
    );
    ToolDefinition::new(
        description,
        empty_object_schema(),
        Arc::new(move |_input: JsonValue, _ctx| {
            let topic = topic.clone();
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "implementation": implementation,
                    "topic": topic,
                })))
            })
        }),
    )
}

// Approximates eve's `isChannel(ctx.channel, metadataProvider)` narrowing (see
// `agent/channels/metadata-provider.rs` for why) with a plain `kind` string comparison.
//
// `resolve_channel_definition` (`crates/adam-channel/src/resolved.rs`) rewrites a
// behavior-carrying adapter's `kind` to the path-derived `channel:<name>` registry key before
// any session is created from it, so `ctx.channel.kind` here is always that prefixed form
// (`"channel:metadata-provider"`), never the bare `.kind_hint(..)` string authored in
// `agent/channels/metadata-provider.rs`.
async fn resolve(ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    if ctx.channel.kind.as_deref() != Some("channel:metadata-provider") {
        return Ok(DynamicToolResult::None);
    }
    let topic = ctx
        .channel
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("topic"))
        .cloned()
        .unwrap_or(JsonValue::Null);
    let topic = ctx
        .memo
        .get_or_init(
            serde_json::json!({"lookup":"callback-topic","sessionId":ctx.session.id}),
            move |_occurrence| async move { Ok(topic) },
        )
        .await
        .map_err(anyhow::Error::from_boxed)?;
    let tool = match topic.as_str() {
        Some("callback-guarded") => identity_tool("guarded", "callback-guarded".to_string()),
        Some("callback-open") => identity_tool("open", "callback-open".to_string()),
        _ => return Ok(DynamicToolResult::None),
    };
    let mut map = std::collections::BTreeMap::new();
    map.insert("callback_identity".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools resolve);
