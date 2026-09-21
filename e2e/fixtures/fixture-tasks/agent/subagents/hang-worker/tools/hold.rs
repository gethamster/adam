use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    /// Always 45_000 (eve's `z.literal(45_000)`).
    pub duration_ms: u64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub held: String,
}

/// Test-only subagent hold (`agent/subagents/hang-worker/tools/hold.ts`). A plain (non-workflow)
/// tool, so a real wall-clock sleep is the faithful port of eve's `setTimeout`.
#[adam::tool]
#[allow(clippy::disallowed_methods)]
pub async fn hold(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    anyhow::ensure!(input.duration_ms == 45_000, "hold only accepts 45000ms");
    tokio::time::sleep(std::time::Duration::from_millis(input.duration_ms)).await;
    Ok(Output {
        held: format!("{}ms", input.duration_ms),
    })
}
