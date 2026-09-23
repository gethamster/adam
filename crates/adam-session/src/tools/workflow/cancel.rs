//! Cancelling one workflow tool run (`execution/tools/workflow/cancel.ts`,
//! `cancellation-policy.ts`).

use adam_protocol::WorkflowToolRunControlMessage;
use adam_workflow::Engine;

use crate::error::SessionResult;

/// How long a cancelled body may keep running its cleanup before the run is torn down.
pub const WORKFLOW_CANCELLATION_CLEANUP_MS: i64 = 30_000;

/// Cleanup plus the grace the owner needs to persist its outcome and wake its parent.
pub const WORKFLOW_CANCELLATION_SETTLE_MS: i64 = WORKFLOW_CANCELLATION_CLEANUP_MS + 5_000;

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

/// Asks one run to cancel itself, then bounds its cooperative cleanup (`cancelWorkflowToolRun`,
/// the form `cancelDescendantTurnsStep` runs inside a step): the run gets
/// [`WORKFLOW_CANCELLATION_SETTLE_MS`] to settle on its own before it is cancelled outright. A run
/// that already ended (or never registered its control hook) is left as it is.
pub async fn cancel_workflow_tool_run_and_settle(
    engine: &Engine,
    run_id: &str,
    hook_token: &str,
    reason: &str,
) {
    let payload = match serde_json::to_value(WorkflowToolRunControlMessage::Cancel {
        reason: reason.to_string(),
    }) {
        Ok(payload) => payload,
        Err(_) => return,
    };
    let signalled = engine.resume_hook(hook_token, payload).await.is_ok();
    if signalled {
        let deadline = tokio::time::Instant::now()
            + std::time::Duration::from_millis(WORKFLOW_CANCELLATION_SETTLE_MS as u64);
        while tokio::time::Instant::now() < deadline {
            match engine.store().get_run(run_id).await {
                Ok(run) if !run.status.is_terminal() => {}
                // Terminal, or no longer readable: nothing left to stop.
                _ => return,
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }
    if let Err(error) = engine.cancel_run(run_id, Some(reason.to_string())).await {
        tracing::debug!(%run_id, %error, "workflow tool run was already settled");
    }
}

/// Allows cooperative cleanup, then forcibly stops a still-live run
/// (`settleWorkflowToolRunCancellation`).
///
/// The wait is paced by the run's own journaled clock (`ctx.now()` / `ctx.sleep`), and both the
/// status read and the cancellation are journaled steps, so a replay settles identically.
pub async fn settle_workflow_tool_run_cancellation(
    ctx: &adam_workflow::WorkflowCtx,
    run_id: &str,
    reason: &str,
    cooperative: bool,
) -> SessionResult<()> {
    if cooperative {
        let deadline = ctx.now().timestamp_millis() + WORKFLOW_CANCELLATION_SETTLE_MS;
        while ctx.now().timestamp_millis() < deadline {
            let status = read_run_status(ctx, run_id).await?;
            match status.as_deref() {
                // A run whose status can no longer be read is already gone.
                None => return Ok(()),
                Some("pending") | Some("running") => {}
                Some(_) => return Ok(()),
            }
            ctx.sleep(chrono::Duration::milliseconds(250))
                .await
                .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
        }
    }
    let payload = serde_json::json!({ "runId": run_id, "reason": reason });
    ctx.step("cancelWorkflowToolRun", payload, |step, input| async move {
        let run_id = input
            .get("runId")
            .and_then(adam_protocol::JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let reason = input
            .get("reason")
            .and_then(adam_protocol::JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        // An already-terminal or already-gone run needs no cancellation.
        let _ = step.engine().cancel_run(&run_id, Some(reason)).await;
        Ok(adam_protocol::JsonValue::Null)
    })
    .await
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    Ok(())
}

/// One run's status, as a journaled read; `None` when the run is no longer readable.
async fn read_run_status(
    ctx: &adam_workflow::WorkflowCtx,
    run_id: &str,
) -> SessionResult<Option<String>> {
    let payload = serde_json::json!({ "runId": run_id });
    let value = ctx
        .step(
            "readWorkflowToolRunStatus",
            payload,
            |step, input| async move {
                let run_id = input
                    .get("runId")
                    .and_then(adam_protocol::JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                Ok(match step.engine().get_run(&run_id).status().await {
                    Ok(status) => adam_protocol::JsonValue::String(status.as_str().to_string()),
                    Err(_) => adam_protocol::JsonValue::Null,
                })
            },
        )
        .await
        .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    Ok(value.as_str().map(str::to_string))
}
