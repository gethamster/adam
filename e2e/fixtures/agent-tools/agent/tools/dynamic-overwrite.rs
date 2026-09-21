use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

adam::context::context_key!(
    static TURN_COUNT_KEY: u64 = "agent-tools.dynamic-overwrite.turn-count"
);

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let session_only = ToolDefinition::new(
        "A tool only from session scope. Call when the user asks for session_only.",
        empty_object_schema(),
        Arc::new(|_input: JsonValue, _ctx| {
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({ "source": "session" })))
            })
        }),
    );
    let shared = ToolDefinition::new(
        "Shared tool, session version. Call when the user asks for shared.",
        empty_object_schema(),
        Arc::new(|_input: JsonValue, _ctx| {
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(
                    serde_json::json!({ "source": "session", "turn": 0 }),
                ))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("session_only".to_string(), Arc::new(session_only));
    map.insert("shared".to_string(), Arc::new(shared));
    Ok(DynamicToolResult::Map(map))
}

// `session.started` and `turn.started` resolvers merge key-by-key: the turn-scoped `shared`
// wins over the session-scoped one, while `session_only` remains available from session scope
// (see evals/dynamic-tools/overwrite.eval.rs).
async fn resolve_turn(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let turn = adam::context::update_context(&TURN_COUNT_KEY, |current| current.copied().unwrap_or(0) + 1)?;
    let shared = ToolDefinition::new(
        "Shared tool, turn version (overrides session).",
        empty_object_schema(),
        Arc::new(move |_input: JsonValue, _ctx| {
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(
                    serde_json::json!({ "source": "turn", "turn": turn }),
                ))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("shared".to_string(), Arc::new(shared));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "session.started": resolve_session,
    "turn.started": resolve_turn,
});
