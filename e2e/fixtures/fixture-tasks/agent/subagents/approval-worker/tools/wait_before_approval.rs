use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Always "20s" (eve's `z.literal("20s")`).
    pub delay: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub waited: String,
}

/// Wait before the deterministic approval sequence
/// (`agent/subagents/approval-worker/tools/wait_before_approval.ts`).
#[adam::workflow_tool]
pub async fn wait_before_approval(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    anyhow::ensure!(input.delay == "20s", "wait_before_approval only accepts \"20s\"");
    ctx.sleep(20_000).await?;
    Ok(Output { waited: input.delay })
}
