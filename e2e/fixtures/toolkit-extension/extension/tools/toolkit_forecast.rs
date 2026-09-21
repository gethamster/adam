//! Port of eve's `extension/tools/toolkit_forecast.ts`: a dynamic capability authored inside an
//! extension — the resolver registers a tool at session start that composes and runs once mounted.
//! Mirrors `e2e/fixtures/agent-tools/agent/tools/dynamic-echo.rs`'s shape.

use std::sync::Arc;

use adam::{
    DynamicResolveContext, DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError,
    ToolOutcome,
};

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let tool = ToolDefinition::new(
        "Return the toolkit forecast token. Call when asked to run the toolkit forecast.",
        empty_object_schema(),
        Arc::new(|_input: JsonValue, _ctx| {
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "token": crate::extension::brand::stamp("forecast-ok-9F4Q"),
                })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("toolkit_forecast".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "session.started": resolve_session,
});
