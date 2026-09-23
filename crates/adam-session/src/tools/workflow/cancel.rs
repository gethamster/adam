//! Cancelling one workflow tool run (`execution/tools/workflow/cancel.ts`,
//! `cancellation-policy.ts`).
//!
//! Two entry points, as in eve:
//!
//! - [`cancel_workflow_tool_run`] asks a run to cancel itself through its control hook, then
//!   bounds cooperative cleanup and escalates to a hard cancel. It runs inside a step (eve's
//!   `cancelWorkflowToolRunStep`, called by `cancelDescendantTurnsStep` when the calling turn is
//!   cancelled) against a [`WorkflowToolRunCancelRuntime`], the seam eve's `cancel.test.ts` mocks
//!   (`resumeHook`, `getRun`, `cancelRun`, the timers and `logError`).
//! - [`settle_workflow_tool_run_cancellation`] is the same settle policy paced by a workflow
//!   body's journaled clock, for task cancellation.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::{JsonValue, WorkflowToolRunControlMessage};
use adam_tasks::workflow_tool_runs::WorkflowToolRunAddress;
use adam_workflow::{Engine, RunStatus, WorldError};

use crate::error::SessionResult;

/// How long a cancelled body may keep running its cleanup before the run is torn down.
pub const WORKFLOW_CANCELLATION_CLEANUP_MS: i64 = 30_000;

/// Cleanup plus the grace the owner needs to persist its outcome and wake its parent.
pub const WORKFLOW_CANCELLATION_SETTLE_MS: i64 = WORKFLOW_CANCELLATION_CLEANUP_MS + 5_000;

/// How often a cooperative cancellation re-reads the run's status.
const SETTLE_POLL_MS: u64 = 250;

/// The workflow runtime calls a step-side cancellation makes.
pub trait WorkflowToolRunCancelRuntime: Send + Sync {
    /// `resumeHook(token, payload)`.
    fn resume_hook<'a>(
        &'a self,
        token: &'a str,
        payload: JsonValue,
    ) -> BoxFuture<'a, Result<(), WorldError>>;
    /// `getRun(runId).status`.
    fn run_status<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, Result<RunStatus, WorldError>>;
    /// `cancelRun(world, runId, { cancelReason })`.
    fn cancel_run<'a>(
        &'a self,
        run_id: &'a str,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<(), WorldError>>;
    /// `Date.now()`, in milliseconds.
    fn now_ms(&self) -> i64;
    /// `setTimeout`.
    fn sleep_ms(&self, ms: u64) -> BoxFuture<'_, ()>;
    /// `logError(log, message, error, { runId })`.
    fn log_error(&self, message: &str, error: &WorldError, run_id: &str);
}

/// The real runtime: the engine, wall-clock time and `tracing`.
pub struct EngineCancelRuntime(pub Arc<Engine>);

impl WorkflowToolRunCancelRuntime for EngineCancelRuntime {
    fn resume_hook<'a>(
        &'a self,
        token: &'a str,
        payload: JsonValue,
    ) -> BoxFuture<'a, Result<(), WorldError>> {
        Box::pin(async move { self.0.resume_hook(token, payload).await.map(|_| ()) })
    }
    fn run_status<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, Result<RunStatus, WorldError>> {
        Box::pin(async move { self.0.get_run(run_id).status().await })
    }
    fn cancel_run<'a>(
        &'a self,
        run_id: &'a str,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<(), WorldError>> {
        Box::pin(async move { self.0.cancel_run(run_id, Some(reason.to_string())).await })
    }
    fn now_ms(&self) -> i64 {
        chrono::Utc::now().timestamp_millis()
    }
    fn sleep_ms(&self, ms: u64) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(std::time::Duration::from_millis(ms)))
    }
    fn log_error(&self, message: &str, error: &WorldError, run_id: &str) {
        tracing::error!(target: "execution.workflow-tool-run", run_id, %error, "{message}");
    }
}

/// `isTaskWorkflowTargetGone`: the hook or run no longer exists, or the run already ended.
fn is_target_gone(error: &WorldError) -> bool {
    error.is_inactive_target()
}

/// Asks the run to cancel itself, then bounds cooperative cleanup (`cancelWorkflowToolRun`).
/// Failures are logged, never returned: the caller has already committed cancellation of the
/// calling turn.
pub async fn cancel_workflow_tool_run(
    runtime: &dyn WorkflowToolRunCancelRuntime,
    run: &WorkflowToolRunAddress,
    reason: &str,
) {
    let cancel = WorkflowToolRunControlMessage::Cancel {
        reason: reason.to_string(),
    };
    let payload = serde_json::to_value(cancel).unwrap_or(JsonValue::Null);
    let signalled = match runtime.resume_hook(&run.hook_token, payload).await {
        Ok(()) => true,
        Err(error) => {
            // A fresh run may not have registered its control hook yet.
            if !is_target_gone(&error) {
                runtime.log_error(
                    "failed to signal a workflow tool run to cancel; cancelling it outright",
                    &error,
                    &run.run_id,
                );
            }
            false
        }
    };
    if let Err(error) =
        settle_workflow_tool_run_cancellation_with(runtime, &run.run_id, reason, signalled).await
    {
        if is_target_gone(&error) {
            return;
        }
        runtime.log_error(
            "failed to cancel workflow tool run; it may run to completion",
            &error,
            &run.run_id,
        );
    }
}

/// Allows cooperative cleanup, then forcibly stops a still-live run
/// (`settleWorkflowToolRunCancellation`), against a step-side runtime. A status read that fails
/// for any reason but the run being gone is an error, never a successful cancellation.
pub async fn settle_workflow_tool_run_cancellation_with(
    runtime: &dyn WorkflowToolRunCancelRuntime,
    run_id: &str,
    reason: &str,
    cooperative: bool,
) -> Result<(), WorldError> {
    if cooperative {
        let deadline = runtime.now_ms() + WORKFLOW_CANCELLATION_SETTLE_MS;
        while runtime.now_ms() < deadline {
            match runtime.run_status(run_id).await {
                Ok(RunStatus::Pending | RunStatus::Running) => {}
                Ok(_) => return Ok(()),
                Err(error) if is_target_gone(&error) => return Ok(()),
                Err(error) => return Err(error),
            }
            runtime.sleep_ms(SETTLE_POLL_MS).await;
        }
    }
    match runtime.cancel_run(run_id, reason).await {
        Err(error) if is_target_gone(&error) => Ok(()),
        other => other,
    }
}

/// Allows cooperative cleanup, then forcibly stops a still-live run
/// (`settleWorkflowToolRunCancellation`), from a workflow body.
///
/// The wait is paced by the run's own journaled clock (`ctx.now()` / `ctx.sleep`), and both the
/// status read and the cancellation are journaled steps, so a replay settles identically. A
/// status read or cancellation that fails for any reason but the run being gone fails its step
/// (and is retried) instead of passing for a settled run.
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
            ctx.sleep(chrono::Duration::milliseconds(SETTLE_POLL_MS as i64))
                .await
                .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
        }
    }
    let payload = serde_json::json!({ "runId": run_id, "reason": reason });
    ctx.step("cancelWorkflowToolRun", payload, |step, input| async move {
        let run_id = input
            .get("runId")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let reason = input
            .get("reason")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        match step.engine().cancel_run(&run_id, Some(reason)).await {
            // An already-terminal or already-gone run needs no cancellation.
            Ok(()) => Ok(JsonValue::Null),
            Err(error) if is_target_gone(&error) => Ok(JsonValue::Null),
            Err(error) => Err(adam_workflow::StepError::failed(error.to_string())),
        }
    })
    .await
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    Ok(())
}

/// One run's status, as a journaled read; `None` when the run is gone.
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
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                match step.engine().get_run(&run_id).status().await {
                    Ok(status) => Ok(JsonValue::String(status.as_str().to_string())),
                    Err(error) if is_target_gone(&error) => Ok(JsonValue::Null),
                    Err(error) => Err(adam_workflow::StepError::failed(error.to_string())),
                }
            },
        )
        .await
        .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    Ok(value.as_str().map(str::to_string))
}
