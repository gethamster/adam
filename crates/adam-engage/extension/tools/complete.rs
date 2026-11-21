use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub task: String,
    pub result: String,
}

/// Complete claimed work with concrete verified results and proof.
#[adam::tool]
pub async fn complete(
    input: Input,
    ctx: &dyn ToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools
        .task_action(&input.task, "complete", Some(&input.result), None, ctx)
        .await?)
}
