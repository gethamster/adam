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

/// Input the harness sees for one step.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepInput {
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
    /// Context strings from the channel delivery, each appended as a synthetic user-role message
    /// before the delivery message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Vec<String>>,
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
    /// Attaches client context when present (`attachClientContext`).
    pub fn with_client_context(mut self, context: Option<Vec<String>>) -> Self {
        if context.is_some() {
            self.client_context = context;
        }
        self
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
