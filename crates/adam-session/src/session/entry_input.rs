//! The serializable workflow-entry input (`execution/session/entry-input.ts`).
//!
//! All runtime state travels through `serialized_context`, which `serialize_context` produced and
//! every step boundary deserializes again.

use adam_protocol::{
    JsonObject, JsonValue, RunSessionLimits, SendCommand, TokenUsage, UserContent,
};
use serde::{Deserialize, Serialize};

/// The message half of a run input (`RunInput["input"]`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowEntryMessage {
    #[serde(
        rename = "__eveInputText",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub input_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<UserContent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Vec<String>>,
    /// Plain user/assistant history imported before context and the current message.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "adam_protocol::deserialize_optional_session_history"
    )]
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<JsonObject>,
    #[serde(
        rename = "__eveClientContext",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub client_context: Option<Vec<String>>,
}

fn default_session_timeout_ms() -> Option<i64> {
    Some(crate::session::timeout::DEFAULT_SESSION_TIMEOUT_MS)
}

fn default_model_calls_per_step() -> u32 {
    1
}

fn is_default_model_calls_per_step(value: &u32) -> bool {
    *value == default_model_calls_per_step()
}

/// The address already committed by session admission.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionStartClaim {
    Inbox,
    Continuation,
}

/// A pinned collector launch executed by the admitted session's durable boot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityCollectorStart {
    pub run_id: String,
    pub deployment_id: String,
    pub input: crate::activity_collector::ActivityCollectorInput,
}

/// The input of the session entry workflow.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowEntryInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_claim: Option<SessionStartClaim>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_collector_start: Option<ActivityCollectorStart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_collector_run_id: Option<String>,
    /// Delivery to forward when another run wins the continuation-token claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation_conflict_command: Option<SendCommand>,
    pub input: WorkflowEntryMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<RunSessionLimits>,
    pub owner_deployment_id: String,
    /// Idle window in milliseconds; explicit `null` disables the timer. Missing legacy fields
    /// retain the historical thirty-day default, so existing workflow inputs remain readable.
    #[serde(default = "default_session_timeout_ms")]
    pub session_timeout_ms: Option<i64>,
    /// The runtime's existing batching setting, retained across durable entry replay.
    #[serde(
        default = "default_model_calls_per_step",
        skip_serializing_if = "is_default_model_calls_per_step"
    )]
    pub model_calls_per_step: u32,
    pub serialized_context: JsonObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
}

impl Default for WorkflowEntryInput {
    fn default() -> Self {
        Self {
            start_claim: None,
            activity_collector_start: None,
            idempotency_key: None,
            activity_collector_run_id: None,
            continuation_conflict_command: None,
            input: WorkflowEntryMessage::default(),
            limits: None,
            owner_deployment_id: String::new(),
            session_timeout_ms: default_session_timeout_ms(),
            model_calls_per_step: default_model_calls_per_step(),
            serialized_context: JsonObject::new(),
            task_id: None,
        }
    }
}

/// The result of the session entry workflow.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowEntryResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_delta: Option<TokenUsage>,
    pub output: JsonValue,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn model_call_batching_keeps_configured_values_and_defaults_legacy_to_one() {
        for value in [0, 1, 5] {
            let configured = WorkflowEntryInput {
                model_calls_per_step: value,
                ..Default::default()
            };
            let wire = serde_json::to_value(configured).unwrap();
            if value == 1 {
                assert!(wire.get("modelCallsPerStep").is_none());
            } else {
                assert_eq!(wire["modelCallsPerStep"], value);
            }
            assert_eq!(
                serde_json::from_value::<WorkflowEntryInput>(wire.clone())
                    .unwrap()
                    .model_calls_per_step,
                value
            );
            let mut legacy = wire;
            legacy.as_object_mut().unwrap().remove("modelCallsPerStep");
            assert_eq!(
                serde_json::from_value::<WorkflowEntryInput>(legacy)
                    .unwrap()
                    .model_calls_per_step,
                1
            );
        }
    }

    #[test]
    fn distinguishes_disabled_timeouts_from_legacy_missing_fields() {
        let disabled = WorkflowEntryInput {
            session_timeout_ms: None,
            ..Default::default()
        };
        let mut input = serde_json::to_value(disabled).unwrap();
        assert!(input["sessionTimeoutMs"].is_null());
        assert_eq!(
            serde_json::from_value::<WorkflowEntryInput>(input.clone())
                .unwrap()
                .session_timeout_ms,
            None
        );
        input.as_object_mut().unwrap().remove("sessionTimeoutMs");
        assert_eq!(
            serde_json::from_value::<WorkflowEntryInput>(input)
                .unwrap()
                .session_timeout_ms,
            default_session_timeout_ms()
        );
    }
}

#[cfg(test)]
mod initial_state_tests {
    use super::*;
    #[test]
    fn legacy_entry_messages_default_to_no_initial_state_patch() {
        let legacy: WorkflowEntryMessage =
            serde_json::from_value(serde_json::json!({"message":"hello"})).unwrap();
        assert!(legacy.state.is_none());
        assert!(serde_json::to_value(legacy).unwrap().get("state").is_none());
        let current: WorkflowEntryMessage = serde_json::from_value(serde_json::json!({"message":"hello","state":{"usersByPrincipal":{"employee:alice":"U1"}}})).unwrap();
        assert_eq!(
            serde_json::to_value(current).unwrap()["state"]["usersByPrincipal"]["employee:alice"],
            "U1"
        );
    }
}
