//! Cancelling one workflow tool run (`execution/tools/workflow/cancel.ts`,
//! `cancellation-policy.ts`).

use adam_protocol::WorkflowToolRunControlMessage;
use adam_workflow::Engine;

use crate::error::SessionResult;

/// How long a cancelled body may keep running its cleanup before the run is torn down.
pub const WORKFLOW_CANCELLATION_CLEANUP_MS: i64 = 30_000;

/// Sends the cancel control message to one run's own hook.
pub async fn cancel_workflow_tool_run(
    engine: &Engine,
    hook_token: &str,
    reason: &str,
) -> SessionResult<()> {
    let payload = serde_json::to_value(WorkflowToolRunControlMessage::Cancel {
        reason: reason.to_string(),
    })?;
    // A run that already ended has no hook; cancellation is then already true.
    let _ = engine.resume_hook(hook_token, payload).await;
    Ok(())
}
