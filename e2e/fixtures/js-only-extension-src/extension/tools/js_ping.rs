use adam::prelude::*;

/// Port of eve's `e2e/fixtures/js-only-extension/extension/tools/js_ping.js`
/// (`defineTool({ inputSchema: z.object({}), async execute() { ... } })`).
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub reply: String,
}

/// Ping the JavaScript-only extension. Returns its deterministic fixture token. Call when asked
/// to ping the JavaScript extension.
#[adam::tool]
pub async fn js_ping(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        reply: "js-only-extension-dist-ok-4N7Q".to_string(),
    })
}
