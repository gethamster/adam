use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub thread: String,
    pub text: String,
}

/// Reply in an existing Engage thread with progress or proof.
#[adam::tool]
pub async fn reply(input: Input, ctx: &dyn ToolContext) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools.reply(&input.thread, &input.text, ctx).await?)
}
