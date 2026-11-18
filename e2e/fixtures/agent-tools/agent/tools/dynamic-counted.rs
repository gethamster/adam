use std::sync::Arc;

use adam::DynamicResolveContext;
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

async fn simulate_io() -> Result<&'static str, adam::BoxError> {
    adam::context::update_context(&IO_CALL_COUNT_KEY, |current| {
        current.copied().unwrap_or(0) + 1
    })?;
    Ok("fetched")
}

// The function is evaluated for every model call; only its simulated I/O is memoized for
// this session (see evals/dynamic-tools/io-once.eval.rs).
async fn resolve(ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    let observed = ctx
        .memo
        .get_or_init(
            serde_json::json!({"lookup":"simulated-io","sessionId":ctx.session.id}),
            |_occurrence| async move {
                Ok::<_, adam::BoxError>(serde_json::json!(simulate_io().await?))
            },
        )
        .await
        .map_err(anyhow::Error::from_boxed)?;
    let label = observed
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("memoized I/O label is not text"))?
        .to_string();

    let tool = ToolDefinition::new(
        "Returns how many times the resolver's I/O function has actually executed. Only call \
         when the user explicitly asks for the I/O count.",
        empty_object_schema(),
        Arc::new(move |_input: JsonValue, _ctx| {
            let label = label.clone();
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

adam::dynamic!(tools resolve);
