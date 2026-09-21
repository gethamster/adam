//! Port of eve's `agent/extensions/toolkit/tools/toolkit_ping.ts`: a co-located override that
//! shadows the mounted extension's own same-named `toolkit_ping` tool.

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub reply: String,
}

/// Ping the toolkit extension. Call when asked to ping toolkit. (Consumer override.)
#[adam::tool]
pub async fn toolkit_ping(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        reply: "consumer-override-ping".to_string(),
    })
}
