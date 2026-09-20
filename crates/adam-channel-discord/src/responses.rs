//! Discord interaction callback response helpers (`responses.ts`).

use adam_channel::http::ChannelResponse;
use adam_protocol::{JsonObject, JsonValue};
use http::StatusCode;

use crate::inbound::{DISCORD_EPHEMERAL_MESSAGE_FLAG, DISCORD_INTERACTION_RESPONSE_TYPE};

/// Builds the Discord acknowledgement response for deferred command handling.
pub fn discord_deferred_json(ephemeral: bool) -> ChannelResponse {
    let mut body = JsonObject::new();
    body.insert(
        "type".to_string(),
        JsonValue::from(DISCORD_INTERACTION_RESPONSE_TYPE.deferred_channel_message_with_source),
    );
    if ephemeral {
        let mut data = JsonObject::new();
        data.insert(
            "flags".to_string(),
            JsonValue::from(DISCORD_EPHEMERAL_MESSAGE_FLAG),
        );
        body.insert("data".to_string(), JsonValue::Object(data));
    }
    discord_json_body(&body)
}

/// Input accepted by [`discord_json`]: either a shorthand text reply or a raw interaction
/// callback body (`{ content, ephemeral? } | Record<string, unknown>` in eve).
pub enum DiscordJsonInput {
    Content { content: String, ephemeral: bool },
    Raw(JsonObject),
}

/// Builds a Discord interaction callback JSON response.
pub fn discord_json(input: DiscordJsonInput) -> ChannelResponse {
    match input {
        DiscordJsonInput::Content { content, ephemeral } => {
            let mut data = JsonObject::new();
            let mut allowed_mentions = JsonObject::new();
            allowed_mentions.insert("parse".to_string(), JsonValue::Array(Vec::new()));
            data.insert(
                "allowed_mentions".to_string(),
                JsonValue::Object(allowed_mentions),
            );
            data.insert("content".to_string(), JsonValue::String(content));
            if ephemeral {
                data.insert(
                    "flags".to_string(),
                    JsonValue::from(DISCORD_EPHEMERAL_MESSAGE_FLAG),
                );
            }
            let mut body = JsonObject::new();
            body.insert("data".to_string(), JsonValue::Object(data));
            body.insert(
                "type".to_string(),
                JsonValue::from(DISCORD_INTERACTION_RESPONSE_TYPE.channel_message_with_source),
            );
            discord_json_body(&body)
        }
        DiscordJsonInput::Raw(body) => discord_json_body(&body),
    }
}

/// Serializes a Discord interaction callback body.
pub fn discord_json_body(body: &JsonObject) -> ChannelResponse {
    ChannelResponse::json(StatusCode::OK, body)
        .with_header("content-type", "application/json; charset=utf-8")
}

/// Reads component or modal source message content from a raw Discord interaction.
pub fn read_message_content(raw: &JsonObject) -> Option<String> {
    raw.get("message")
        .and_then(JsonValue::as_object)
        .and_then(|message| message.get("content"))
        .and_then(JsonValue::as_str)
        .filter(|content| !content.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discord_json_builds_a_channel_message_response() {
        let response = discord_json(DiscordJsonInput::Content {
            content: "hi".to_string(),
            ephemeral: true,
        });
        assert_eq!(
            response.header("content-type"),
            Some("application/json; charset=utf-8")
        );
        let body = response.collect_body().await.unwrap();
        let json: JsonValue = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["type"], 4);
        assert_eq!(json["data"]["content"], "hi");
        assert_eq!(json["data"]["flags"], 64);
        assert_eq!(
            json["data"]["allowed_mentions"],
            serde_json::json!({ "parse": [] })
        );
    }

    #[tokio::test]
    async fn discord_deferred_json_marks_ephemeral_deferrals() {
        let response = discord_deferred_json(true);
        let body = response.collect_body().await.unwrap();
        let json: JsonValue = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["type"], 5);
        assert_eq!(json["data"]["flags"], 64);
    }

    #[test]
    fn read_message_content_reads_the_source_message_content() {
        let mut message = JsonObject::new();
        message.insert(
            "content".to_string(),
            JsonValue::String("hello".to_string()),
        );
        let mut raw = JsonObject::new();
        raw.insert("message".to_string(), JsonValue::Object(message));
        assert_eq!(read_message_content(&raw).as_deref(), Some("hello"));
        assert_eq!(read_message_content(&JsonObject::new()), None);
    }
}
