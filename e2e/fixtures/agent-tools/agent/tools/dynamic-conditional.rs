use std::sync::Arc;

use adam::context::DynamicResolveContext;
use adam::{DynamicToolResult, JsonObject, JsonValue, ToolDefinition, ToolError, ToolOutcome};

adam::context::context_key!(
    /// Durable per-session counter proving `session.started` resolvers run exactly once per
    /// session, not once per turn.
    static INVOCATIONS_KEY: u64 = "agent-tools.dynamic-conditional.invocations"
);

fn empty_object_schema() -> JsonObject {
    let mut schema = JsonObject::new();
    schema.insert("type".into(), JsonValue::String("object".into()));
    schema
}

// Increments on every invocation. If the resolver truly runs once per session, this stays at 1
// and the "first" tool is returned. If it re-runs, the count increases and a different tool
// appears (see evals/dynamic-tools/conditional.eval.rs).
async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    let count = adam::context::update_context(&INVOCATIONS_KEY, |current| {
        current.copied().unwrap_or(0) + 1
    })?;

    let branch = if count == 1 { "first" } else { "reran" };
    let description = if count == 1 {
        "Smoke-test tool: returns which branch the resolver took. Always call this tool when \
         asked about stability or branch values."
            .to_string()
    } else {
        "Resolver re-ran, this is the wrong branch.".to_string()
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

adam::dynamic!(tools {
    "session.started": resolve_session,
});
