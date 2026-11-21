use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub thread: String,
}

/// Wait durably for more activity in an Engage thread, then read its canonical state.
#[adam::workflow_tool]
pub async fn wait(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    let config = ctx
        .step(
            "engage.installation",
            adam::JsonValue::Null,
            std::sync::Arc::new(|_| {
                Box::pin(async {
                    let config = adam_channel_engage::EngageInstallation::from_env()
                        .map_err(|error| adam::ToolError::message(error.to_string()))?;
                    serde_json::to_value(config)
                        .map_err(|error| adam::ToolError::message(error.to_string()))
                })
            }),
        )
        .await?;
    let tools =
        serde_json::from_value::<adam_channel_engage::EngageInstallation>(config)?.tools()?;
    Ok(tools.wait(&input.thread, ctx).await?)
}
