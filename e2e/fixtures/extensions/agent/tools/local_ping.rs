//! Port of eve's `agent/tools/local_ping.ts`: the consuming agent's own ping tool.

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub reply: String,
}

/// The consuming agent's own ping tool. Call when asked to ping local.
#[adam::tool]
pub async fn local_ping(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        reply: "local-ping".to_string(),
    })
}
