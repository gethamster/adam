use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

fn optional_label_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema.insert(
        "properties".into(),
        serde_json::json!({ "label": { "type": "string" } }),
    );
    schema
}

async fn resolve_step(ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    let message_count = ctx
        .messages()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .len();
    let tool_result_count = ctx
        .messages()
        .await
        .map_err(anyhow::Error::from_boxed)?
        .iter()
        .filter(|message| message.role() == "tool")
        .count();

    let tool = ToolDefinition::new(
        "Returns the message count and tool-result count visible to the resolver. Only call \
         when the user explicitly asks to check messages.",
        optional_label_schema(),
        Arc::new(move |input: JsonValue, _ctx| {
            Box::pin(async move {
                let label = input
                    .get("label")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string);
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "label": label,
                    "messageCount": message_count,
                    "toolResultCount": tool_result_count,
                })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("check_messages".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools resolve_step);
