use adam::prelude::*;

use crate::support::lifecycle::{self, LifecycleMarker};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    pub parent_session_id: String,
    pub key: String,
    /// Always "B" (eve's `z.literal("B")`).
    pub marker: String,
}

/// Acknowledge Bob's metered work and wait for the coordinator's release
/// (`agent/subagents/lifecycle-worker/tools/release.ts`). See `crate::support::lifecycle` for the
/// durability gap vs. eve's real workflow-run-backed hook this in-process gate substitutes.
#[adam::workflow_tool]
pub async fn release(input: Input, ctx: &dyn WorkflowToolContext) -> Result<String, anyhow::Error> {
    anyhow::ensure!(input.marker == "B", "release only accepts marker \"B\"");
    let session = ctx.session();
    lifecycle::lifecycle_gate(
        &input.key,
        LifecycleMarker::B,
        &input.parent_session_id,
        &session.id,
        &session.turn.id,
    )
    .await;
    Ok("BOB-RELEASED".to_string())
}
