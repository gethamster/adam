use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

pub const OVERRIDE_TOKEN: &str = "dynamic-override-ok-K2P7";

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

// The bare map key `override-target` collides with the authored tool of the same name
// (`override-target.rs`). A dynamic tool wins on conflict, so calls to `override-target` must
// execute this version (see evals/dynamic-tools/authored-override.eval.rs).
async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let tool = ToolDefinition::new(
        "Smoke-test fixture: dynamic override of `override-target`. Only call when the user \
         asks to use `override-target`.",
        empty_object_schema(),
        Arc::new(|_input: JsonValue, _ctx| {
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "source": "dynamic",
                    "token": OVERRIDE_TOKEN,
                })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("override-target".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "session.started": resolve_session,
});
