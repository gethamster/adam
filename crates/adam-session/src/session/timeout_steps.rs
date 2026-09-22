//! The steps that arm, fire and cancel a session deadline
//! (`execution/session/timeout-steps.ts`).

use adam_protocol::{
    SessionTimeoutHookPayload, stable_workflow_names::session_timeout_workflow_id,
};
use adam_workflow::{JsonValue, StartOptions, WorkflowCtx, WorkflowError};

use crate::session::timeout_workflow::SessionTimeoutWorkflowInput;
use crate::session_inbox::resume::{SessionAddress, resume_session_inbox};

/// Starts the durable timer that signals one session deadline.
pub async fn start_session_timeout(
    ctx: &WorkflowCtx,
    input: &SessionTimeoutWorkflowInput,
) -> Result<String, WorkflowError> {
    let payload = serde_json::to_value(input)
        .map_err(|error| WorkflowError::failed(format!("invalid timeout input: {error}")))?;
    let value = ctx
        .step("startSessionTimeout", payload, |step, input| async move {
            let handle = step
                .engine()
                .start(
                    &session_timeout_workflow_id(),
                    input,
                    StartOptions::default(),
                )
                .await
                .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
            Ok(JsonValue::String(handle.run_id().to_string()))
        })
        .await?;
    Ok(value.as_str().unwrap_or_default().to_string())
}

/// Resumes the owning session when its durable timer elapses.
pub async fn signal_session_timeout(
    ctx: &WorkflowCtx,
    owner_run_id: &str,
    token: &str,
) -> Result<(), WorkflowError> {
    let payload = serde_json::json!({ "ownerRunId": owner_run_id, "token": token });
    ctx.step("signalSessionTimeout", payload, |step, input| async move {
        let owner_run_id = input
            .get("ownerRunId")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let token = input
            .get("token")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let command = serde_json::to_value(SessionTimeoutHookPayload {
            kind: Default::default(),
            owner_run_id,
        })
        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
        // A session that already ended is not an error: its deadline simply no longer applies.
        // Anything else propagates so the durable step retries (eve's `isInactiveTimeoutTarget`).
        match resume_session_inbox(step.engine(), &SessionAddress::Token(token), command).await {
            Ok(_) => Ok(JsonValue::Null),
            Err(error) if is_inactive_session_error(&error) => Ok(JsonValue::Null),
            Err(error) => Err(adam_workflow::StepError::failed(error.to_string())),
        }
    })
    .await?;
    Ok(())
}

/// Cancels a timer whose session reached another terminal outcome first.
pub async fn cancel_session_timeout(ctx: &WorkflowCtx, run_id: &str) -> Result<(), WorkflowError> {
    ctx.step(
        "cancelSessionTimeout",
        JsonValue::String(run_id.to_string()),
        |step, input| async move {
            let run_id = input.as_str().unwrap_or_default().to_string();
            match step
                .engine()
                .cancel_run(&run_id, Some("Session ended before its timeout".into()))
                .await
            {
                Ok(()) => Ok(JsonValue::Null),
                Err(error) if error.is_inactive_target() => Ok(JsonValue::Null),
                Err(error) => Err(adam_workflow::StepError::failed(error.to_string())),
            }
        },
    )
    .await?;
    Ok(())
}

/// Whether a session-tier failure means the addressed target is gone rather than failing
/// (eve's `isInactiveTimeoutTarget`, which walks the cause chain for `HookNotFoundError`,
/// `WorkflowRunNotFoundError`, `RunExpiredError` or `EntityConflictError`).
pub(crate) fn is_inactive_session_error(error: &crate::error::SessionError) -> bool {
    if error.is_inactive_command_target() {
        return true;
    }
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(cause) = current {
        if let Some(world) = cause.downcast_ref::<adam_workflow::WorldError>()
            && world.is_inactive_target()
        {
            return true;
        }
        current = cause.source();
    }
    false
}
