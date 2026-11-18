use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

adam::context::context_key!(
    static TURN_COUNT_KEY: u64 = "agent-tools.dynamic-overwrite.turn-count"
);

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

async fn resolve(ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    let session_only = ToolDefinition::new(
        "A tool only from session scope. Call when the user asks for session_only.",
        empty_object_schema(),
        Arc::new(|_input: JsonValue, _ctx| {
            Box::pin(async move {
                Ok::<_, ToolError>(ToolOutcome::Value(
                    serde_json::json!({ "source": "session" }),
                ))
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
    let Some(turn_frame) = ctx.turn.as_ref() else {
        return Ok(DynamicToolResult::Map(map));
    };
    let observed = ctx.memo.get_or_init(
        serde_json::json!({"lookup":"turn-count","sessionId":ctx.session.id,"turnId":turn_frame.id}),
        |_occurrence| async move {
            let turn = adam::context::update_context(&TURN_COUNT_KEY, |current| current.copied().unwrap_or(0)+1)?;
            Ok::<_, adam::BoxError>(serde_json::json!(turn))
        },
    ).await.map_err(anyhow::Error::from_boxed)?;
    let turn = observed
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("memoized turn count is not a number"))?;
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
    // The current turn’s tool replaces the base entry; the other base tools remain.
    map.insert("shared".to_string(), Arc::new(shared));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools resolve);
