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

#[cfg(test)]
mod tests {
    //! Port of `runtime/input/types.test.ts` (`inputRequestSchema` / `inputResponseSchema`).
    //! eve's `schema.parse(value)` round-trip is a deserialize-then-serialize comparison.

    use super::*;
    use serde_json::{Value, json};

    fn parse_request(value: &Value) -> Result<Value, serde_json::Error> {
        InputRequest::deserialize(value).map(|request| serde_json::to_value(request).unwrap())
    }

    fn parse_response(value: &Value) -> Result<Value, serde_json::Error> {
        parse_input_response(value).map(|response| serde_json::to_value(response).unwrap())
    }

    /// eve: "accepts a confirmation request (approval)".
    #[test]
    fn accepts_a_confirmation_request_approval() {
        let value = json!({
            "action": {
                "callId": "call-1",
                "input": { "command": "pwd" },
                "kind": "tool-call",
                "toolName": "bash",
            },
            "allowFreeform": false,
            "display": "confirmation",
            "kind": "tool-approval",
            "options": [
                { "id": "approve", "label": "Approve", "style": "primary" },
                { "id": "cancel", "label": "Cancel", "style": "danger" },
            ],
            "prompt": "Approve tool \"bash\"?",
            "requestId": "approval-1",
        });
        assert_eq!(parse_request(&value).unwrap(), value);
        assert!(is_input_request(&value));
    }

    /// eve: "accepts a select request (question with options)".
    #[test]
    fn accepts_a_select_request_question_with_options() {
        let value = json!({
            "action": {
                "callId": "call-2",
                "input": {
                    "options": [{ "id": "yes", "label": "Yes" }],
                    "prompt": "Continue?",
                },
                "kind": "tool-call",
                "toolName": "ask_question",
            },
            "display": "select",
            "kind": "question",
            "options": [{ "id": "yes", "label": "Yes" }],
            "prompt": "Continue?",
            "requestId": "call-2",
        });
        assert_eq!(parse_request(&value).unwrap(), value);
        assert!(is_input_request(&value));
    }

    /// eve: "accepts a text request (freeform question)".
    #[test]
    fn accepts_a_text_request_freeform_question() {
        let value = json!({
            "action": {
                "callId": "call-3",
                "input": { "prompt": "What is your name?" },
                "kind": "tool-call",
                "toolName": "ask_question",
            },
            "allowFreeform": true,
            "display": "text",
            "kind": "question",
            "prompt": "What is your name?",
            "requestId": "call-3",
        });
        assert_eq!(parse_request(&value).unwrap(), value);
        assert!(is_input_request(&value));
    }

    /// eve: "accepts a minimal request without optional fields".
    #[test]
    fn accepts_a_minimal_request_without_optional_fields() {
        let value = json!({
            "action": {
                "callId": "call-4",
                "input": {},
                "kind": "tool-call",
                "toolName": "ask_question",
            },
            "kind": "question",
            "prompt": "Are you sure?",
            "requestId": "req-4",
        });
        assert_eq!(parse_request(&value).unwrap(), value);
        assert!(is_input_request(&value));
    }

    /// eve: "requires a recognized request kind".
    #[test]
    fn requires_a_recognized_request_kind() {
        let mut value = json!({
            "action": {
                "callId": "call-5",
                "input": {},
                "kind": "tool-call",
                "toolName": "ask_question",
            },
            "prompt": "Hello?",
            "requestId": "req-5",
        });
        assert!(!is_input_request(&value));
        value["kind"] = json!("unknown");
        assert!(!is_input_request(&value));
    }

    /// eve: "rejects unknown fields".
    #[test]
    fn rejects_unknown_fields() {
        let value = json!({
            "action": {
                "callId": "call-6",
                "input": {},
                "kind": "tool-call",
                "toolName": "ask_question",
            },
            "kind": "question",
            "prompt": "Hello?",
            "requestId": "req-6",
            "unknown": true,
        });
        assert!(parse_request(&value).is_err());
    }

    /// eve: "accepts an option response".
    #[test]
    fn accepts_an_option_response() {
        let value = json!({ "optionId": "approve", "requestId": "req-1" });
        assert_eq!(parse_response(&value).unwrap(), value);
        assert!(is_input_response(&value));
    }

    /// eve: "accepts a text response".
    #[test]
    fn accepts_a_text_response() {
        let value = json!({ "requestId": "req-2", "text": "My name is Alice" });
        assert_eq!(parse_response(&value).unwrap(), value);
        assert!(is_input_response(&value));
    }

    /// eve: "accepts a minimal response (requestId only)".
    #[test]
    fn accepts_a_minimal_response_request_id_only() {
        let value = json!({ "requestId": "req-3" });
        assert_eq!(parse_response(&value).unwrap(), value);
        assert!(is_input_response(&value));
    }

    /// eve: "rejects channel-local metadata".
    #[test]
    fn rejects_channel_local_metadata() {
        let value = json!({
            "kind": "tool-approval",
            "optionId": "approve",
            "requestId": "req-4",
        });
        assert!(parse_response(&value).is_err());
        assert!(!is_input_response(&value));
    }
}
