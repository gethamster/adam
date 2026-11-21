use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub task: String,
    #[serde(default = "lease")]
    pub lease: u64,
}

fn lease() -> u64 {
    900
}

/// Claim Engage work. Its secret capability remains in private storage.
#[adam::tool]
pub async fn claim(input: Input, ctx: &dyn ToolContext) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools.claim(&input.task, input.lease, ctx).await?)
}
