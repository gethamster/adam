use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub thread: String,
}

/// Read an Engage thread before joining its conversation.
#[adam::tool]
pub async fn read(input: Input, ctx: &dyn ToolContext) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools.read(&input.thread, ctx).await?)
}
