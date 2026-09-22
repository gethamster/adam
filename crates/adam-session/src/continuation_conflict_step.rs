//! Settling a lost continuation-token claim (`execution/continuation-conflict-step.ts`).
//!
//! Two runs can race for the same channel address; exactly one wins. The loser forwards the
//! delivery that created it to the winner and cancels the collector it started, so the caller
//! still gets exactly one session and one answer.

use adam_protocol::SendCommand;
use adam_workflow::{JsonValue, WorkflowCtx, WorkflowError};

use crate::error::SessionResult;
use crate::session_inbox::resume::{SessionAddress, resume_session_inbox};

/// Forwards the losing run's delivery to the winner and cancels its activity collector.
pub async fn settle_continuation_conflict(
    ctx: &WorkflowCtx,
    continuation_token: &str,
    command: Option<&SendCommand>,
    activity_collector_run_id: Option<&str>,
) -> SessionResult<()> {
    let payload = serde_json::json!({
        "continuationToken": continuation_token,
        "command": command,
        "activityCollectorRunId": activity_collector_run_id,
    });
    ctx.step(
        "settleContinuationConflict",
        payload,
        |step, input| async move {
            let token = input
                .get("continuationToken")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string();
            // eve: `try { resumeSessionInbox } finally { cancelCollector }` — the collector is
            // retired whether or not forwarding succeeded, and a forwarding failure (including a
            // vanished alias) still surfaces.
            let forwarded = match input.get("command").filter(|value| !value.is_null()) {
                Some(command) => resume_session_inbox(
                    step.engine(),
                    &SessionAddress::Token(token),
                    command.clone(),
                )
                .await
                .map(|_| ()),
                None => Ok(()),
            };
            if let Some(run_id) = input
                .get("activityCollectorRunId")
                .and_then(JsonValue::as_str)
            {
                match step
                    .engine()
                    .cancel_run(
                        run_id,
                        Some("Session candidate did not acquire continuation ownership".into()),
                    )
                    .await
                {
                    Ok(()) => {}
                    Err(error) if error.is_inactive_target() => {}
                    Err(error) => {
                        return Err(adam_workflow::StepError::failed(error.to_string()));
                    }
                }
            }
            forwarded.map_err(|error| adam_workflow::StepError::failed(error.to_string()))?;
            Ok(JsonValue::Null)
        },
    )
    .await
    .map_err(|error: WorkflowError| crate::error::SessionError::from(error))?;
    Ok(())
}
