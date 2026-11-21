use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub channel: String,
    pub text: String,
}

/// Find Engage threads in a configured channel.
#[adam::tool]
pub async fn search(input: Input, ctx: &dyn ToolContext) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools.search(&input.channel, &input.text, ctx).await?)
}
