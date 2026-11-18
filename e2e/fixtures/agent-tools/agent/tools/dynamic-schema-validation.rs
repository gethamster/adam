use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

// eve's `z.object({ value: z.string().trim().min(1) })` both trims the value and rejects it
// (before `execute` runs) when the trimmed result is blank. adam's tool input schema is plain
// JSON Schema (draft 2020-12) with no zod-style transform step, so `minLength` alone cannot
// express "reject once trimmed" directly (a single space has length 1 and would pass a bare
// `minLength: 1`). "has at least one non-whitespace character" is exactly the trim+min(1)
// condition though (a string trims to non-blank iff it contains a non-whitespace character), and
// that *is* expressible as a JSON Schema `pattern`: `\S` matches only when such a character is
// present. adam-harness validates this pattern against the raw (untrimmed) input against the
// tool's `inputSchema` before `execute` runs (crates/adam-harness/src/execute_tool.rs's
// `validate_tool_input_schema`, called from model_call.rs's tool-call loop), so a blank-after-trim
// call is rejected the same way eve's zod parse rejects it: before this `execute` ever runs.
// `execute` itself still trims — the schema validates, it does not transform — so the tool keeps
// returning the trimmed value on the accepted path.
fn value_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema.insert(
        "properties".into(),
        serde_json::json!({ "value": { "type": "string", "pattern": "\\S" } }),
    );
    schema.insert("required".into(), serde_json::json!(["value"]));
    schema
}

async fn resolve_session(_ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    let tool = ToolDefinition::new(
        "Returns the validated value. Call only when explicitly asked for schema_validate.",
        value_schema(),
        Arc::new(|input: JsonValue, _ctx| {
            Box::pin(async move {
                let raw = input
                    .get("value")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default();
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

adam::dynamic!(tools resolve_session);
