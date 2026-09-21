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

/// Test-only in-process foreground hold (`agent/tools/hold_in_process.ts`). A plain (non-workflow)
/// tool, so a real wall-clock sleep is the faithful port of eve's `setTimeout`, not a durable
/// `ctx.sleep` — this intentionally reproduces a real in-process hang for the TUI hang-lab evals.
#[adam::tool]
#[allow(clippy::disallowed_methods)]
pub async fn hold_in_process(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    anyhow::ensure!(input.duration_ms == 45_000, "hold_in_process only accepts 45000ms");
    tokio::time::sleep(std::time::Duration::from_millis(input.duration_ms)).await;
    Ok(Output {
        held: format!("{}ms", input.duration_ms),
    })
}
