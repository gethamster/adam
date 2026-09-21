//! Port of eve's `extension/tools/toolkit_ping.ts`.

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub reply: String,
}

/// Ping the toolkit extension. Returns the extension's own reply. Call when asked to ping toolkit.
#[adam::tool]
pub async fn toolkit_ping(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        reply: "toolkit-extension-ping".to_string(),
    })
}
