//! The root-session activity collector (`execution/activity-collector.ts`).
//!
//! A root session whose channel renders activity gets a collector run: a long-lived hook the
//! session and its descendants post activity to, so a channel can render progress without
//! reading the event stream. The collector holds the activity until its retention expires.

use adam_protocol::activity::ActivityVersion1;
use adam_protocol::{JsonObject, JsonValue};
use adam_workflow::{HookOptions, WorkflowCtx, WorkflowError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// The collector's durable input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityCollectorInput {
    pub expires_at: DateTime<Utc>,
    pub serialized_context: JsonObject,
    /// The opaque token the activity route addresses this collector by.
    pub token: String,
}

/// One submitted activity record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedActivity {
    pub version: ActivityVersion1,
    #[serde(flatten)]
    pub extra: JsonObject,
}

/// Collects activity until the session's retention expires.
pub async fn activity_collector_workflow(
    ctx: WorkflowCtx,
    input: JsonValue,
) -> Result<JsonValue, WorkflowError> {
    let input: ActivityCollectorInput = serde_json::from_value(input).map_err(|error| {
        WorkflowError::failed(format!("invalid activity collector input: {error}"))
    })?;
    let hook = ctx.create_hook(HookOptions {
        token: Some(activity_collector_hook_token(&input.token)),
        is_system: true,
        ..Default::default()
    });
    let mut records: Vec<JsonValue> = Vec::new();
    // The collector lives exactly as long as its retention window: every record posted before the
    // deadline is kept, and the run ends the moment it passes.
    let deadline = ctx.sleep_until(input.expires_at);
    let mut deadline = std::pin::pin!(deadline);
    loop {
        let next = hook.next();
        let mut next = std::pin::pin!(next);
        tokio::select! {
            biased;
            outcome = &mut deadline => {
                outcome?;
                break;
            }
            payload = &mut next => {
                match payload {
                    Ok(payload) => records.push(payload),
                    Err(_) => break,
                }
            }
        }
    }
    hook.dispose();
    Ok(serde_json::json!({ "records": records.len() }))
}

/// The hook token one collector answers to.
pub fn activity_collector_hook_token(token: &str) -> String {
    format!("eve:activity:v1:{token}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_the_collector_hook_token() {
        assert_eq!(activity_collector_hook_token("abc"), "eve:activity:v1:abc");
    }
}
