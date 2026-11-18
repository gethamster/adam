use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

pub const DYNAMIC_ECHO_TOKEN: &str = "dynamic-echo-ok-X7R2";

fn object_schema(properties: serde_json::Value, required: &[&str]) -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema.insert("properties".into(), properties);
    if !required.is_empty() {
        schema.insert(
            "required".into(),
            JsonValue::Array(
                required
                    .iter()
                    .map(|r| JsonValue::String((*r).into()))
                    .collect(),
            ),
        );
    }
    schema
}

async fn resolve_session(_ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    let schema = object_schema(
        serde_json::json!({ "message": { "type": "string" } }),
        &["message"],
    );
    let tool = ToolDefinition::new(
        "Smoke-test fixture for dynamic tools: echoes the input with a token. Only call when \
         the user explicitly asks to use `echo_dynamic`.",
        schema,
        Arc::new(|input: JsonValue, _ctx| {
            Box::pin(async move {
                let message = input
                    .get("message")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "echoed": message,
                    "token": DYNAMIC_ECHO_TOKEN,
                })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("echo_dynamic".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools resolve_session);
