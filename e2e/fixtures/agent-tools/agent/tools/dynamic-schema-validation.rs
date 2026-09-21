use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

// eve's `z.object({ value: z.string().trim().min(1) })` both trims the value and rejects it
// (before `execute` runs) when the trimmed result is blank. adam's tool input schema is plain
// JSON Schema (draft 2020-12) with no zod-style transform step, so `minLength` alone cannot
// express "reject once trimmed" (a single space has length 1 and would pass). This trims and
// validates by hand inside `execute` instead — see evals/dynamic-tools/schema-validation.eval.rs
// for why its eval is skipped rather than wired against this approximation.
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

async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let tool = ToolDefinition::new(
        "Returns the validated value. Call only when explicitly asked for schema_validate.",
        value_schema(),
        Arc::new(|input: JsonValue, _ctx| {
            Box::pin(async move {
                let raw = input.get("value").and_then(JsonValue::as_str).unwrap_or_default();
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(ToolError::InvalidInput(
                        "value must not be blank after trimming".to_string(),
                    ));
                }
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({ "value": trimmed })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("schema_validate".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "session.started": resolve_session,
});
