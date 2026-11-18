use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

fn optional_tag_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema.insert(
        "properties".into(),
        serde_json::json!({ "tag": { "type": "string" } }),
    );
    schema
}

fn build_helper_tool(
    action: &'static str,
    session_id: String,
    version: &'static str,
) -> ToolDefinition {
    let endpoint = format!("/{version}/{action}");
    let description = format!(
        "Nested-helper smoke test: performs \"{action}\" via the {version} API. Only call when \
         the user explicitly asks to run the `nested_{action}` tool."
    );
    ToolDefinition::new(
        description,
        optional_tag_schema(),
        Arc::new(move |input: JsonValue, _ctx| {
            let endpoint = endpoint.clone();
            let session_id = session_id.clone();
            Box::pin(async move {
                let tag = input
                    .get("tag")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string);
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "action": action,
                    "endpoint": endpoint,
                    "sessionId": session_id,
                    "source": "helper",
                    "tag": tag,
                })))
            })
        }),
    )
}

async fn resolve_session(ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    let session_id = ctx.session.id.clone();
    let version = "v2";
    let tier = "premium";

    let nested_status = ToolDefinition::new(
        "Returns the tier resolved by the handler. Only call when the user explicitly asks to \
         run the `nested_status` tool.",
        {
            let mut schema = JsonObject::new();
            schema.insert("type".into(), JsonValue::String("object".into()));
            schema
        },
        Arc::new(move |_input: JsonValue, _ctx| {
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "tier": tier,
                    "version": version,
                    "source": "inline",
                })))
            })
        }),
    );

    let mut map = std::collections::BTreeMap::new();
    map.insert(
        "nested_query".to_string(),
        Arc::new(build_helper_tool("query", session_id, version)),
    );
    map.insert("nested_status".to_string(), Arc::new(nested_status));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools resolve_session);
