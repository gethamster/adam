//! Model-facing input for one harness step (`harness/types.ts` `StepInput`) and the client
//! context carrier (`internal/client-context.ts`).
//!
//! Channels produce a [`StepInput`] from a deliver payload (the adapter `deliver` hook); the
//! harness consumes it before the model call.

use serde::{Deserialize, Serialize};

use crate::action_types::RuntimeActionResult;
use crate::input::InputResponse;
use crate::json::JsonObject;
use crate::session::SessionAuthContext;
use crate::user_content::UserContent;

/// Property name carrying client-supplied context strings across the delivery boundary.
pub const CLIENT_CONTEXT_KEY: &str = "__eveClientContext";
/// Private raw typed text, kept separate from the channel's model-facing message.
pub const INPUT_TEXT_KEY: &str = "__eveInputText";

/// One input response bound to the principal that produced it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AttributedInputResponse {
    /// Runtime-owned identity of the original delivery, preserved across queue coalescing.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "sourceDeliveryId"
    )]
    pub source_delivery_id: Option<String>,
    pub auth: Option<SessionAuthContext>,
    pub response: InputResponse,
}

/// Native ingress coordinates retained as data for Session-owned delivery validation.
/// A serialized selector never authenticates a caller or authorizes an answer.
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionDeliveryCarrier {
    pub source_event_id: String,
    pub payload_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_index: Option<usize>,
    pub kind: SessionDeliveryCarrierKind,
}

/// The original native payload carrier, independent of its later Harness projection.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionDeliveryCarrierKind {
    Message,
    InputResponse,
}

/// Positional source data for each answer projection; equal values retain distinct selectors.
#[doc(hidden)]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionDeliveryCarriers {
    pub plain_responses: Vec<Option<SessionDeliveryCarrier>>,
    pub attributed_responses: Vec<Option<SessionDeliveryCarrier>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<SessionDeliveryCarrier>,
}

/// Input the harness sees for one step.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepInput {
    /// Source coordinates supplied and revalidated by Session, never execution authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_delivery_carriers: Option<Box<SessionDeliveryCarriers>>,
    /// Exact native inbox evidence, stamped after channel delivery. Never accepted from JSON,
    /// emitted to providers, or used to authenticate/authorize a response.
    #[serde(skip)]
    pub native_approval_receipts: Vec<crate::NativeApprovalReceipt>,
    /// Adapter-owned restriction: ordinary message text cannot answer human prompts.
    /// Structured input responses remain available to the channel's authenticated controls.
    #[serde(default, skip_serializing_if = "is_false")]
    pub text_responses_disabled: bool,
    /// Internal responder-bound input produced at the delivery boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attributed_input_responses: Option<Vec<AttributedInputResponse>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_responses: Option<Vec<InputResponse>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<UserContent>,
    /// Internal actor attribution for `message`. Absent: unset. `Some(None)`: anonymous.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::session::nullable::deserialize"
    )]
    pub message_auth: Option<Option<SessionAuthContext>>,
    #[serde(
        rename = "__eveInputText",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub input_text: Option<String>,
    /// Actual delivery source for typed answers; stamped with `message_auth` by the runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_source_delivery_id: Option<String>,
    /// Context strings from the channel delivery, each appended as a synthetic user-role message
    /// before the delivery message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Vec<String>>,
    /// Plain user/assistant history imported before context and the current message.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::deserialize_optional_imported_history"
    )]
    pub history: Option<Vec<crate::SessionHistoryMessage>>,
    /// Run-scoped schema that replaces the session's current output schema when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    /// Runtime-owned action results being resumed into the current turn. Never produced by
    /// channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_action_results: Option<Vec<RuntimeActionResult>>,
    /// Client-supplied context strings (`__eveClientContext`) attached by the delivery layer.
    #[serde(
        rename = "__eveClientContext",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub client_context: Option<Vec<String>>,
    /// Execution-owned provenance for `message` (`markFrameworkStepInput`): the framework
    /// message kind its model message retains. Never produced by channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub framework_message_kind: Option<crate::UserMessageKind>,
}

fn is_false(value: &bool) -> bool {
    !value
}

impl StepInput {
    /// Raw answer text applies only to a string message; multipart messages are never shortcuts.
    pub fn answer_text(&self) -> Option<&str> {
        let UserContent::Text(message) = self.message.as_ref()? else {
            return None;
        };
        Some(self.input_text.as_deref().unwrap_or(message))
    }
    /// Attaches client context when present (`attachClientContext`).
    pub fn with_client_context(mut self, context: Option<Vec<String>>) -> Self {
        if context.is_some() {
            self.client_context = context;
        }
        self
    }
}

pub fn read_input_text(target: &JsonObject) -> Option<String> {
    target.get(INPUT_TEXT_KEY)?.as_str().map(str::to_string)
}

pub fn attach_input_text(target: &mut JsonObject, text: Option<&str>) {
    if let Some(text) = text {
        target.insert(INPUT_TEXT_KEY.into(), text.into());
    }
}

/// Reads the `__eveClientContext` carrier from any JSON object (`readClientContext`).
pub fn read_client_context(target: &JsonObject) -> Option<Vec<String>> {
    let value = target.get(CLIENT_CONTEXT_KEY)?;
    let entries = value.as_array()?;
    entries
        .iter()
        .map(|entry| entry.as_str().map(str::to_string))
        .collect()
}

/// Writes the `__eveClientContext` carrier onto a JSON object (`attachClientContext`).
pub fn attach_client_context(target: &mut JsonObject, context: Option<&[String]>) {
    if let Some(context) = context {
        target.insert(
            CLIENT_CONTEXT_KEY.to_string(),
            serde_json::Value::Array(
                context
                    .iter()
                    .map(|entry| serde_json::Value::String(entry.clone()))
                    .collect(),
            ),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn client_context_round_trips_through_json_objects() {
        let mut object = JsonObject::new();
        attach_client_context(&mut object, Some(&["a".to_string()]));
        assert_eq!(read_client_context(&object), Some(vec!["a".to_string()]));
        attach_client_context(&mut object, None);
        assert_eq!(read_client_context(&object), Some(vec!["a".to_string()]));
        let empty = JsonObject::new();
        assert_eq!(read_client_context(&empty), None);
    }

    #[test]
    fn step_input_serializes_the_carrier_under_its_wire_name() {
        let input = StepInput {
            message: Some(UserContent::text("hi")),
            ..Default::default()
        }
        .with_client_context(Some(vec!["ctx".into()]));
        assert_eq!(
            serde_json::to_value(&input).unwrap(),
            json!({ "message": "hi", "__eveClientContext": ["ctx"] })
        );
    }
}
