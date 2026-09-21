use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// `z.union([z.enum(["RELEASE", "TASK-FAN-IN-1", "TASK-FAN-IN-2"]),
    /// z.string().regex(/^FANOUT-WORKER-(?:[1-9]|10)$/u)])`.
    pub marker: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
    pub released: bool,
}

/// Release one fanout task after its parent remains interactive
/// (`agent/subagents/fanout-worker/tools/release.ts`).
#[adam::tool(approval = "once")]
pub async fn release(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let valid = matches!(input.marker.as_str(), "RELEASE" | "TASK-FAN-IN-1" | "TASK-FAN-IN-2")
        || is_fanout_worker_marker(&input.marker);
    anyhow::ensure!(valid, "release: invalid marker {:?}", input.marker);
    Ok(Output {
        marker: input.marker,
        released: true,
    })
}

/// `/^FANOUT-WORKER-(?:[1-9]|10)$/u`.
fn is_fanout_worker_marker(marker: &str) -> bool {
    let Some(suffix) = marker.strip_prefix("FANOUT-WORKER-") else {
        return false;
    };
    matches!(suffix.parse::<u32>(), Ok(1..=10)) && !suffix.starts_with('0')
}
