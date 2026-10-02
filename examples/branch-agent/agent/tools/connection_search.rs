use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}
#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {}

/// This workspace host does not expose ambient connector capabilities.
#[adam::tool]
pub async fn connection_search(
    _input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    anyhow::bail!("Use the authorized System workspace capabilities")
}
