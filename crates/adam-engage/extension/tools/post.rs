use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub channel: String,
    pub text: String,
    #[serde(default)]
    pub attachments: Vec<String>,
}

/// Start a new Engage conversation in a configured channel.
#[adam::tool]
pub async fn post(input: Input, ctx: &dyn ToolContext) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools
        .post(&input.channel, &input.text, &input.attachments, ctx)
        .await?)
}
