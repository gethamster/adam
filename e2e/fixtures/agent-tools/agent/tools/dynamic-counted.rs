use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

adam::context::context_key!(
    /// Durable count of how many times the resolver's simulated I/O has actually executed.
    static IO_CALL_COUNT_KEY: u64 = "agent-tools.dynamic-counted.io-call-count"
);

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

async fn simulate_io() -> Result<&'static str, anyhow::Error> {
    adam::context::update_context(&IO_CALL_COUNT_KEY, |current| current.copied().unwrap_or(0) + 1)?;
    Ok("fetched")
}

// The resolver's simulated I/O runs once at `session.started`; the durable context cache
// replays it on later turns, so `get_io_count` stays at 1 across a session
// (see evals/dynamic-tools/io-once.eval.rs).
async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let label = simulate_io().await?;

    let tool = ToolDefinition::new(
        "Returns how many times the resolver's I/O function has actually executed. Only call \
         when the user explicitly asks for the I/O count.",
        empty_object_schema(),
        Arc::new(move |_input: JsonValue, _ctx| {
            Box::pin(async move {
                let io_call_count = adam::context::get_context(&IO_CALL_COUNT_KEY)
                    .ok()
                    .flatten()
                    .unwrap_or(0);
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "ioCallCount": io_call_count,
                    "label": label,
                })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("get_io_count".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools {
    "session.started": resolve_session,
});
