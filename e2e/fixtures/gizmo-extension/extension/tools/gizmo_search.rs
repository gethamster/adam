use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub query: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub query: String,
    pub result: String,
}

/// Port of eve's `gizmo_search` tool (`gizmo-extension/extension/tools/gizmo_search.ts`): searches
/// with gizmo, returning a deterministic fixture result. Only call when asked to search.
#[adam::tool]
pub async fn gizmo_search(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let result = format!("gizmo-result-for:{}", input.query);
    Ok(Output {
        query: input.query,
        result,
    })
}
