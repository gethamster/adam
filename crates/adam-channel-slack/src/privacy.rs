//! Slack conversation privacy classification (`public/channels/slack/privacy.ts`).

use adam_protocol::{JsonObject, JsonValue};
use serde_json::json;

use crate::BoxError;
use crate::api::SlackRequestFn;
use crate::chat_adapter_slack::api::SlackApiResponse;

/// How visible a Slack conversation is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlackConversationPrivacy {
    /// DM, group DM or private channel.
    Private,
    /// Public channel.
    Public,
    /// Not derivable from the event alone.
    Unknown,
}

/// Reads the conversation type carried on the inbound event.
pub fn read_slack_conversation_privacy(raw: Option<&JsonObject>) -> SlackConversationPrivacy {
    match raw
        .and_then(|raw| raw.get("channel_type"))
        .and_then(JsonValue::as_str)
    {
        Some("im") | Some("mpim") | Some("group") => SlackConversationPrivacy::Private,
        Some("channel") => SlackConversationPrivacy::Public,
        _ => SlackConversationPrivacy::Unknown,
    }
}

/// Arguments for [`is_private_slack_conversation`].
#[derive(Clone)]
pub struct IsPrivateSlackConversationInput {
    /// Slack channel id.
    pub channel_id: String,
    /// The raw inbound event, when one is available.
    pub raw: Option<JsonObject>,
    /// Raw Web API caller used for the `conversations.info` fallback.
    pub request: SlackRequestFn,
}

/// Whether the conversation is a DM, group DM or private channel.
///
/// Fails closed: an ambiguous or failing `conversations.info` lookup is treated as private.
pub async fn is_private_slack_conversation(input: IsPrivateSlackConversationInput) -> bool {
    let event_privacy = read_slack_conversation_privacy(input.raw.as_ref());
    if event_privacy != SlackConversationPrivacy::Unknown {
        return event_privacy == SlackConversationPrivacy::Private;
    }

    let response: Result<SlackApiResponse, BoxError> =
        (input.request)("conversations.info", json!({ "channel": input.channel_id })).await;
    match response {
        Ok(response) => {
            let privacy = read_conversation_info_privacy(&response);
            privacy != SlackConversationPrivacy::Public
        }
        Err(_) => true,
    }
}

fn read_conversation_info_privacy(response: &SlackApiResponse) -> SlackConversationPrivacy {
    if !response.is_ok() {
        return SlackConversationPrivacy::Unknown;
    }
    let Some(channel) = response.get("channel").and_then(JsonValue::as_object) else {
        return SlackConversationPrivacy::Unknown;
    };
    let is_true = |key: &str| channel.get(key) == Some(&JsonValue::Bool(true));
    if is_true("is_im") || is_true("is_mpim") || is_true("is_private") {
        return SlackConversationPrivacy::Private;
    }
    if channel.get("is_private") == Some(&JsonValue::Bool(false)) {
        return SlackConversationPrivacy::Public;
    }
    SlackConversationPrivacy::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pretty_assertions::assert_eq;

    fn raw(value: serde_json::Value) -> Option<JsonObject> {
        value.as_object().cloned()
    }

    fn responder(
        response: serde_json::Value,
        calls: Arc<parking_lot::Mutex<Vec<(String, JsonValue)>>>,
    ) -> SlackRequestFn {
        Arc::new(move |operation, body| {
            calls.lock().push((operation.to_string(), body));
            let response = response.clone();
            Box::pin(async move { Ok(SlackApiResponse(response.as_object().cloned().unwrap())) })
        })
    }

    fn failing(count: Arc<AtomicUsize>) -> SlackRequestFn {
        Arc::new(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Err("missing_scope".into()) })
        })
    }

    #[tokio::test]
    async fn reads_explicit_conversation_types_without_an_api_lookup() {
        assert_eq!(
            read_slack_conversation_privacy(
                raw(serde_json::json!({ "channel_type": "channel" })).as_ref()
            ),
            SlackConversationPrivacy::Public
        );
        for channel_type in ["im", "mpim", "group"] {
            assert_eq!(
                read_slack_conversation_privacy(
                    raw(serde_json::json!({ "channel_type": channel_type })).as_ref()
                ),
                SlackConversationPrivacy::Private
            );
        }
        assert_eq!(
            read_slack_conversation_privacy(raw(serde_json::json!({})).as_ref()),
            SlackConversationPrivacy::Unknown
        );

        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let request = responder(serde_json::json!({ "ok": true }), calls.clone());
        assert!(
            !is_private_slack_conversation(IsPrivateSlackConversationInput {
                channel_id: "C01".into(),
                raw: raw(serde_json::json!({ "channel_type": "channel" })),
                request: request.clone(),
            })
            .await
        );
        assert!(
            is_private_slack_conversation(IsPrivateSlackConversationInput {
                channel_id: "D01".into(),
                raw: raw(serde_json::json!({ "channel_type": "im" })),
                request,
            })
            .await
        );
        assert!(calls.lock().is_empty());
    }

    #[tokio::test]
    async fn resolves_events_without_channel_type_through_conversations_info() {
        for (is_private, expected) in [(false, false), (true, true)] {
            let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let request = responder(
                serde_json::json!({ "ok": true, "channel": { "is_private": is_private } }),
                calls.clone(),
            );
            assert_eq!(
                is_private_slack_conversation(IsPrivateSlackConversationInput {
                    channel_id: "C01".into(),
                    raw: raw(serde_json::json!({})),
                    request,
                })
                .await,
                expected
            );
            assert_eq!(
                calls.lock().as_slice(),
                [(
                    "conversations.info".to_string(),
                    serde_json::json!({ "channel": "C01" })
                )]
            );
        }
    }

    #[tokio::test]
    async fn treats_ambiguous_and_failed_lookups_as_private() {
        for response in [
            serde_json::json!({ "ok": true, "channel": { "is_private": true } }),
            serde_json::json!({ "ok": true, "channel": { "is_im": true } }),
            serde_json::json!({ "ok": true, "channel": { "is_mpim": true } }),
            serde_json::json!({ "ok": true, "channel": {} }),
            serde_json::json!({ "ok": false, "error": "missing_scope" }),
        ] {
            let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
            assert!(
                is_private_slack_conversation(IsPrivateSlackConversationInput {
                    channel_id: "C01".into(),
                    raw: raw(serde_json::json!({})),
                    request: responder(response, calls),
                })
                .await
            );
        }
    }

    #[tokio::test]
    async fn fails_closed_when_conversations_info_throws() {
        let count = Arc::new(AtomicUsize::new(0));
        assert!(
            is_private_slack_conversation(IsPrivateSlackConversationInput {
                channel_id: "C01".into(),
                raw: raw(serde_json::json!({})),
                request: failing(count.clone()),
            })
            .await
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}
