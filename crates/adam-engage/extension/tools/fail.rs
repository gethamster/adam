use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub task: String,
    pub reason: String,
}

/// Fail work claimed by this session, with its reason.
#[adam::tool]
pub async fn fail(input: Input, ctx: &dyn ToolContext) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools
        .task_action(&input.task, "fail", Some(&input.reason), None, ctx)
        .await?)
}
