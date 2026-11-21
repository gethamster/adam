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

/// Renew the current session's Engage task lease; stop work if the claim is lost.
#[adam::tool]
pub async fn renew(input: Input, ctx: &dyn ToolContext) -> Result<adam::JsonValue, anyhow::Error> {
    let tools = adam_channel_engage::EngageInstallation::from_env()?.tools()?;
    Ok(tools
        .task_action(&input.task, "renew", None, Some(input.lease), ctx)
        .await?)
}
