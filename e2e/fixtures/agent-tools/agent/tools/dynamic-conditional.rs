use std::sync::Arc;

use adam::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

adam::context::context_key!(
    /// Durable counter proving the session-keyed memo producer runs once.
    static INVOCATIONS_KEY: u64 = "agent-tools.dynamic-conditional.invocations"
);

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

// Rebuilding the current definition reuses the session’s observed branch count.
async fn resolve(ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    let observed = ctx
        .memo
        .get_or_init(
            serde_json::json!({"lookup":"branch-count","sessionId":ctx.session.id}),
            |_occurrence| async move {
                let count = adam::context::update_context(&INVOCATIONS_KEY, |current| {
                    current.copied().unwrap_or(0) + 1
                })?;
                Ok::<_, adam::BoxError>(serde_json::json!(count))
            },
        )
        .await
        .map_err(anyhow::Error::from_boxed)?;
    let count = observed
        .as_u64()
        .ok_or_else(|| anyhow::anyhow!("memoized branch count is not a number"))?;

    let branch = if count == 1 { "first" } else { "reran" };
    let description = if count == 1 {
        "Smoke-test tool: returns which branch the resolver took. Always call this tool when \
         asked about stability or branch values."
            .to_string()
    } else {
        "Memo producer re-ran, this is the wrong branch.".to_string()
    };
    let tool = ToolDefinition::new(
        description,
        empty_object_schema(),
        Arc::new(move |_input: JsonValue, _ctx| {
            Box::pin(async move {
                let invocations = adam::context::get_context(&INVOCATIONS_KEY)
                    .ok()
                    .flatten()
                    .unwrap_or(0);
                Ok::<_, ToolError>(ToolOutcome::Value(serde_json::json!({
                    "branch": branch,
                    "invocations": invocations,
                })))
            })
        }),
    );
    let mut map = std::collections::BTreeMap::new();
    map.insert("check_stability".to_string(), Arc::new(tool));
    Ok(DynamicToolResult::Map(map))
}

adam::dynamic!(tools resolve);
