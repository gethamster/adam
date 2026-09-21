use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub held: String,
}

/// Hold a deploy open until cancelled. Parks the turn on a long durable sleep; exercises
/// cancellation cascading into a workflow tool run (`agent/tools/hold_deploy.ts`).
#[adam::workflow_tool]
pub async fn hold_deploy(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    ctx.sleep(600_000).await?;
    Ok(Output { held: input.service })
}
