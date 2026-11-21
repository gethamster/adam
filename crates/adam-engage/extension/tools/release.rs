use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub task: String,
}

/// Release this session's task claim so another agent can work it.
#[adam::tool]
pub async fn release(
    input: Input,
    ctx: &dyn ToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools
        .task_action(&input.task, "release", None, None, ctx)
        .await?)
}
