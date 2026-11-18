use adam::DynamicResolveContext;
use adam::DynamicToolResult;
use adam::JsonValue;

async fn resolve_session(_ctx: DynamicResolveContext) -> Result<DynamicToolResult, anyhow::Error> {
    Ok(DynamicToolResult::None)
}

adam::dynamic!(tools resolve_session);
