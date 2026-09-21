use adam::JsonValue;
use adam::context::DynamicResolveContext;
use adam::DynamicToolResult;

async fn resolve_session(
    _event: JsonValue,
    _ctx: DynamicResolveContext,
) -> Result<DynamicToolResult, anyhow::Error> {
    Ok(DynamicToolResult::None)
}

adam::dynamic!(tools {
    "session.started": resolve_session,
});
