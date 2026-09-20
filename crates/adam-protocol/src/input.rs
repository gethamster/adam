//! Human-input requests and responses (`shared/input.ts`).

use serde::{Deserialize, Serialize};

use crate::action_types::ToolCallActionRequest;

/// One selectable option presented to the user in an input request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InputOption {
    /// Optional additional context for this option.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Stable identifier for the option.
    pub id: String,
    /// User-facing label for the option.
    pub label: String,
    /// Visual treatment hint for the option.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<InputOptionStyle>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputOptionStyle {
    Primary,
    Danger,
    Default,
}

/// Framework-owned source of an input request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InputRequestKind {
    Question,
    SessionLimit,
    ToolApproval,
}

impl InputRequestKind {
    pub fn as_str(self) -> &'static str {
        match self {
            InputRequestKind::Question => "question",
            InputRequestKind::SessionLimit => "session-limit",
            InputRequestKind::ToolApproval => "tool-approval",
        }
    }
}

/// Rendering hint: the channel uses this to pick a UX treatment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InputDisplay {
    Confirmation,
    Select,
    Text,
}

/// Unified input request surfaced when the agent needs user input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InputRequest {
    pub action: ToolCallActionRequest,
    /// Whether the user may answer with freeform text instead of selecting one of the options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_freeform: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<InputDisplay>,
    /// Framework-owned request source used to resolve, route, and render the response.
    pub kind: InputRequestKind,
    /// Selectable answer options to present to the user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<InputOption>>,
    /// The prompt to present to the user.
    pub prompt: String,
    /// Stable identifier for this request.
    pub request_id: String,
}

/// Unified input response submitted by the client for a pending request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InputResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option_id: Option<String>,
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// Parses one response against the strict durable wire schema (`parseInputResponse`).
pub fn parse_input_response(value: &serde_json::Value) -> Result<InputResponse, serde_json::Error> {
    InputResponse::deserialize(value)
}

/// Parses a response array against the strict durable wire schema (`parseInputResponses`).
pub fn parse_input_responses(
    value: &serde_json::Value,
) -> Result<Vec<InputResponse>, serde_json::Error> {
    Vec::<InputResponse>::deserialize(value)
}

/// Returns true when a value matches the input request contract.
pub fn is_input_request(value: &serde_json::Value) -> bool {
    InputRequest::deserialize(value).is_ok()
}

/// Returns true when a value matches the input response contract.
pub fn is_input_response(value: &serde_json::Value) -> bool {
    InputResponse::deserialize(value).is_ok()
}
