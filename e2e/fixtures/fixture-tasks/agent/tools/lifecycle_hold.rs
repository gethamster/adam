use adam::prelude::*;

use crate::support::lifecycle::{self, LifecycleMarker};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub key: String,
}

/// Keep Alice's unrelated parent turn active until its session cancellation
/// (`agent/tools/lifecycle_hold.ts`).
///
/// eve's version races `lifecycleGate` (a durable hook) against `ctx.abortSignal`. This port
/// races the same in-process gate (`crate::support::lifecycle`, see its doc comment for the
/// durability gap vs. eve's real workflow-run-backed hook) against `ctx.abort().cancelled()`.
#[adam::workflow_tool]
pub async fn lifecycle_hold(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<String, anyhow::Error> {
    let session = ctx.session();
    let session_id = session.id.clone();
    let turn_id = session.turn.id.clone();
    let token = lifecycle::begin_gate(&input.key, LifecycleMarker::Parent, &session_id, &session_id, &turn_id);
    tokio::select! {
        () = lifecycle::await_release(&input.key, &token) => {}
        () = ctx.abort().cancelled() => {
            lifecycle::cancel_gate(&input.key, &token, LifecycleMarker::Parent, &session_id, &session_id, &turn_id);
        }
    }
    Ok("PARENT-RELEASED".to_string())
}
