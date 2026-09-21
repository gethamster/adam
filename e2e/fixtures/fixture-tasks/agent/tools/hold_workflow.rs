use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "45s" (eve's `z.literal("45s")`).
    pub duration: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub held: String,
}

/// Test-only durable foreground workflow hold (`agent/tools/hold_workflow.ts`).
#[adam::workflow_tool]
pub async fn hold_workflow(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    anyhow::ensure!(input.duration == "45s", "hold_workflow only accepts \"45s\"");
    ctx.sleep(45_000).await?;
    Ok(Output {
        held: input.duration,
    })
}
