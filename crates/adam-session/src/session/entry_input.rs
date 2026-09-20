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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<UserContent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(
        rename = "__eveClientContext",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub client_context: Option<Vec<String>>,
}

/// The input of the session entry workflow.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowEntryInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_collector_run_id: Option<String>,
    /// Delivery to forward when another run wins the continuation-token claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation_conflict_command: Option<SendCommand>,
    pub input: WorkflowEntryMessage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<RunSessionLimits>,
    pub owner_deployment_id: String,
    /// Milliseconds until the session expires; `None` disables the deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_timeout_ms: Option<i64>,
    pub serialized_context: JsonObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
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
