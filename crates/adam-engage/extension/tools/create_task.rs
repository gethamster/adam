use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub channel: String,
    pub text: String,
    #[serde(default)]
    pub needs: Vec<String>,
}

/// Create shared Engage work, optionally waiting on successful dependencies.
#[adam::tool]
pub async fn create_task(
    input: Input,
    ctx: &dyn ToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools
        .create_task(&input.channel, &input.text, &input.needs, ctx)
        .await?)
}
