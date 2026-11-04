//! Session-create body shape (`eve-channel/create-request.ts`).

use adam_channel::http::{ChannelResponse, json_error};
use adam_protocol::{
    ActivityObserverConfig, JsonObject, RunMode, SessionCallback, SessionCapabilities, UserContent,
};
use http::StatusCode;

/// Parsed `POST /eve/v1/session` body.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ParsedCreateBody {
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
    pub activity_observer: Option<ActivityObserverConfig>,
    pub callback: Option<SessionCallback>,
    pub capabilities: Option<SessionCapabilities>,
    pub message: Option<UserContent>,
    pub mode: Option<RunMode>,
    /// Turn-scoped `clientContext` messages (already prefixed).
    pub context: Option<Vec<String>>,
    /// Durable `context` entries, appended after the `on_message` hook's context.
    pub durable_context: Option<Vec<String>>,
    pub operation_id: Option<String>,
    pub output_schema: Option<JsonObject>,
}

/// Inputs for [`validate_message_free_create`].
pub struct MessageFreeCreateInput<'a> {
    pub activity_observer: Option<&'a ActivityObserverConfig>,
    pub callback: Option<&'a SessionCallback>,
    pub has_client_context: bool,
    pub has_durable_context: bool,
    pub has_message_field: bool,
    pub message: Option<&'a UserContent>,
    pub mode: Option<RunMode>,
    pub output_schema: Option<&'a JsonObject>,
}

/// Enforces the fields that only make sense when creation also starts a turn.
pub fn validate_message_free_create(input: MessageFreeCreateInput<'_>) -> Option<ChannelResponse> {
    if input.has_message_field && input.message.is_none() {
        return Some(json_error(
            StatusCode::BAD_REQUEST,
            "Expected 'message' to be non-empty when provided.",
        ));
    }
    if input.message.is_some() {
        return None;
    }
    if input.mode == Some(RunMode::Task) {
        return Some(json_error(
            StatusCode::BAD_REQUEST,
            "Task sessions require a non-empty 'message'.",
        ));
    }
    if input.has_durable_context {
        return Some(json_error(
            StatusCode::BAD_REQUEST,
            "Creating a session without a message does not accept 'context'.",
        ));
    }
    if input.has_client_context
        || input.callback.is_some()
        || input.activity_observer.is_some()
        || input.output_schema.is_some()
    {
        return Some(json_error(
            StatusCode::BAD_REQUEST,
            "Creating a session without a message does not accept 'clientContext', 'callback', 'activityObserver', or 'outputSchema'.",
        ));
    }
    None
}
