//! The durable session-deadline timer (`execution/session/timeout-workflow.ts`).
//!
//! A separate run so the deadline survives the owner parking: it sleeps until the deadline, then
//! resumes the owner's stable command inbox with a `session-timeout` payload.

use adam_workflow::{JsonValue, WorkflowCtx, WorkflowError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::session::timeout_steps::signal_session_timeout;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionTimeoutWorkflowInput {
    pub deadline: DateTime<Utc>,
    /// Owner run that armed the timer.
    pub owner_run_id: String,
    pub token: String,
}

/// Sleeps until the session deadline, then signals its current owner.
pub async fn session_timeout_workflow(
    ctx: WorkflowCtx,
    input: JsonValue,
) -> Result<JsonValue, WorkflowError> {
    let input: SessionTimeoutWorkflowInput = serde_json::from_value(input)
        .map_err(|error| WorkflowError::failed(format!("invalid timeout input: {error}")))?;
    ctx.sleep_until(input.deadline).await?;
    signal_session_timeout(&ctx, &input.owner_run_id, &input.token).await?;
    Ok(JsonValue::Null)
}
