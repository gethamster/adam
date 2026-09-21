use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

const TOOL_NAMES: [&str; 2] = ["alpha", "beta"];

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let mut map = std::collections::BTreeMap::new();
    for (index, name) in TOOL_NAMES.into_iter().enumerate() {
        let description = format!(
            "Loop-generated tool {name} at index {index}. Only call when the user asks for {name}."
        );
        let tool = ToolDefinition::new(
            description,
            empty_object_schema(),
            Arc::new(move |_input: JsonValue, _ctx| {
                Box::pin(async move {
                    Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                        "name": name,
                        "index": index,
                    })))
                })
            }),
        );
        map.insert(name.to_string(), Arc::new(tool));
    }
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "session.started": resolve_session,
});
