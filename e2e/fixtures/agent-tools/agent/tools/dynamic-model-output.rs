use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolModelOutput, ToolOutcome};

pub const MODEL_OUTPUT_TOKEN: &str = "projected-X9K3";

fn value_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema.insert(
        "properties".into(),
        serde_json::json!({ "value": { "type": "string" } }),
    );
    schema.insert("required".into(), serde_json::json!(["value"]));
    schema
}

// The `action.result` stream event carries the RAW execute output (including the `secret`
// field); the model only sees the `toModelOutput` projection below
// (see evals/dynamic-tools/model-output.eval.rs).
async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let mut tool = ToolDefinition::new(
        "Returns a raw result with full metadata. The model sees a projected summary via \
         toModelOutput. Only call when the user explicitly asks to check model output.",
        value_schema(),
        Arc::new(|input: JsonValue, _ctx| {
            Box::pin(async move {
                let value = input
                    .get("value")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "raw": true,
                    "value": value,
                    "secret": "internal-only-data",
                })))
            })
        }),
    );
    tool.to_model_output = Some(Arc::new(|output: JsonValue| {
        Box::pin(async move {
            let value = output
                .get("value")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string();
            Ok::<_, ToolError>(ToolModelOutput::json(serde_json::json!({
                "projected": true,
                "value": value,
                "token": MODEL_OUTPUT_TOKEN,
            })))
        })
    }));

    let mut map = std::collections::BTreeMap::new();
    map.insert("check_model_output".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "session.started": resolve_session,
});
