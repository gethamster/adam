//! Minimal Discord REST API wrapper (`api.ts`). The channel talks directly to Discord's JSON
//! HTTP API rather than exposing a third-party SDK through the channel surface.

use std::sync::LazyLock;

use adam_protocol::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::secret::{
    DiscordApplicationId, DiscordBotToken, resolve_discord_application_id,
    resolve_discord_bot_token,
};

pub use crate::secret::{DiscordPublicKey, resolve_discord_public_key};

/// HTTP client override used by tests or non-standard runtimes (`DiscordFetch = typeof fetch`).
/// Defaults to a shared [`reqwest::Client`] when omitted.
pub type DiscordFetch = reqwest::Client;

/// Credentials used by the native Discord channel. Each field falls back to the matching
/// `DISCORD_*` env var when omitted.
#[derive(Clone, Default)]
pub struct DiscordCredentials {
    /// Required to edit or follow up on interaction responses. Falls back to
    /// `DISCORD_APPLICATION_ID`.
    pub application_id: Option<DiscordApplicationId>,
    /// Required for channel messages and typing indicators. Falls back to `DISCORD_BOT_TOKEN`.
    pub bot_token: Option<DiscordBotToken>,
    /// Required for inbound Ed25519 interaction verification. Falls back to `DISCORD_PUBLIC_KEY`.
    pub public_key: Option<DiscordPublicKey>,
}

/// Shared Discord API options.
#[derive(Clone, Default)]
pub struct DiscordApiOptions {
    pub api_base_url: Option<String>,
    pub credentials: Option<DiscordCredentials>,
    pub fetch: Option<DiscordFetch>,
}

/// Raw Discord API call result. `body` is parsed JSON, or text/null when not JSON.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordApiResponse {
    pub status: u16,
    pub ok: bool,
    pub body: DiscordApiResponseBody,
}

/// Response body of a raw Discord API call.
#[derive(Clone, Debug, PartialEq)]
pub enum DiscordApiResponseBody {
    Json(JsonValue),
    Text(String),
    Null,
}

impl DiscordApiResponseBody {
    pub fn as_object(&self) -> Option<&JsonObject> {
        match self {
            DiscordApiResponseBody::Json(JsonValue::Object(object)) => Some(object),
            _ => None,
        }
    }
}

/// Minimal Discord message object returned by channel write operations.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordPostedMessage {
    /// Discord message id, when Discord returned one.
    pub id: String,
    /// Channel id associated with the message, when Discord returned one.
    pub channel_id: Option<String>,
    /// Discord's raw JSON response.
    pub raw: DiscordApiResponseBody,
}

/// Allowed mentions payload that suppresses all generated pings.
pub static DISCORD_NO_MENTIONS: LazyLock<JsonObject> = LazyLock::new(|| {
    let mut object = JsonObject::new();
    object.insert("parse".to_string(), JsonValue::Array(Vec::new()));
    object
});

/// Discord's documented message-content cap.
pub const DISCORD_MESSAGE_CONTENT_MAX_LENGTH: usize = 2000;

/// Builds the channel-local continuation token (`<channelId>:<conversationId>`).
pub fn discord_continuation_token(channel_id: &str, conversation_id: Option<&str>) -> String {
    format!("{channel_id}:{}", conversation_id.unwrap_or(""))
}

fn default_client() -> reqwest::Client {
    static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(reqwest::Client::new);
    CLIENT.clone()
}

/// HTTP method for a raw Discord API call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscordApiMethod {
    Delete,
    Get,
    Patch,
    Post,
    Put,
}

impl DiscordApiMethod {
    fn as_reqwest(self) -> reqwest::Method {
        match self {
            DiscordApiMethod::Delete => reqwest::Method::DELETE,
            DiscordApiMethod::Get => reqwest::Method::GET,
            DiscordApiMethod::Patch => reqwest::Method::PATCH,
            DiscordApiMethod::Post => reqwest::Method::POST,
            DiscordApiMethod::Put => reqwest::Method::PUT,
        }
    }
}

/// Input to [`call_discord_api`].
#[derive(Clone, Default)]
pub struct CallDiscordApiInput<'a> {
    pub api_base_url: Option<&'a str>,
    pub body: Option<&'a JsonObject>,
    pub bot_token: Option<&'a DiscordBotToken>,
    pub fetch: Option<DiscordFetch>,
    pub method: Option<DiscordApiMethod>,
    pub path: &'a str,
}

/// Low-level Discord JSON API call. Defaults to `POST` against
/// `https://discord.com/api/v10`. Bot-token auth is added only when a token is supplied
/// (interaction webhook endpoints run unauthenticated). Does not error on non-2xx; callers must
/// inspect `ok`/`status`.
pub async fn call_discord_api(
    input: CallDiscordApiInput<'_>,
) -> Result<DiscordApiResponse, BoxError> {
    let client = input.fetch.clone().unwrap_or_else(default_client);
    let base = input.api_base_url.unwrap_or("https://discord.com/api/v10");
    let url = format!("{base}{}", input.path);
    let method = input.method.unwrap_or(DiscordApiMethod::Post).as_reqwest();

    let mut request = client
        .request(method, url)
        .header("content-type", "application/json; charset=utf-8");
    if let Some(bot_token) = input.bot_token {
        let token = resolve_discord_bot_token(Some(bot_token)).await?;
        request = request.header("authorization", format!("Bot {token}"));
    }
    if let Some(body) = input.body {
        request = request.body(serde_json::to_vec(body)?);
    }

    let response = request.send().await?;
    let status = response.status().as_u16();
    let ok = response.status().is_success();
    let text = response.text().await?;
    Ok(DiscordApiResponse {
        status,
        ok,
        body: parse_response_body(&text),
    })
}

fn parse_response_body(text: &str) -> DiscordApiResponseBody {
    if text.is_empty() {
        return DiscordApiResponseBody::Null;
    }
    match serde_json::from_str::<JsonValue>(text) {
        Ok(value) => DiscordApiResponseBody::Json(value),
        Err(_) => DiscordApiResponseBody::Text(text.to_string()),
    }
}

/// JSON body for the Discord message endpoints the channel calls. When `allowed_mentions` is
/// omitted, channel write helpers default it to [`DISCORD_NO_MENTIONS`] (no pings); set it
/// explicitly to allow mentions.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DiscordMessageBody {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_mentions: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub components: Option<Vec<JsonValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flags: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tts: Option<bool>,
}

impl DiscordMessageBody {
    pub fn text(content: impl Into<String>) -> Self {
        Self {
            content: Some(content.into()),
            ..Default::default()
        }
    }
}

impl From<&str> for DiscordMessageBody {
    fn from(value: &str) -> Self {
        DiscordMessageBody::text(value)
    }
}

impl From<String> for DiscordMessageBody {
    fn from(value: String) -> Self {
        DiscordMessageBody::text(value)
    }
}

fn normalize_message_body(body: &DiscordMessageBody) -> JsonObject {
    let mut value =
        serde_json::to_value(body).unwrap_or_else(|_| JsonValue::Object(JsonObject::new()));
    if let JsonValue::Object(object) = &mut value
        && !object.contains_key("allowed_mentions")
    {
        object.insert(
            "allowed_mentions".to_string(),
            JsonValue::Object(DISCORD_NO_MENTIONS.clone()),
        );
    }
    match value {
        JsonValue::Object(object) => object,
        _ => JsonObject::new(),
    }
}

fn to_posted_message(body: DiscordApiResponseBody) -> DiscordPostedMessage {
    let object = body.as_object();
    let id = object
        .and_then(|object| object.get("id"))
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string();
    let channel_id = object
        .and_then(|object| object.get("channel_id"))
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    DiscordPostedMessage {
        channel_id,
        id,
        raw: body,
    }
}

/// Sends a bot-authenticated message to one Discord channel.
pub async fn send_discord_channel_message(
    api: &DiscordApiOptions,
    channel_id: &str,
    body: &DiscordMessageBody,
) -> Result<DiscordPostedMessage, BoxError> {
    let bot_token = api.credentials.as_ref().and_then(|c| c.bot_token.as_ref());
    let response = call_discord_api(CallDiscordApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&normalize_message_body(body)),
        bot_token,
        fetch: api.fetch.clone(),
        method: None,
        path: &format!("/channels/{}/messages", urlencode(channel_id)),
    })
    .await?;
    if !response.ok {
        return Err(format!(
            "Discord create message failed with HTTP {}.",
            response.status
        )
        .into());
    }
    Ok(to_posted_message(response.body))
}

/// Triggers Discord's short-lived channel typing indicator with bot auth.
pub async fn trigger_discord_typing_indicator(
    api: &DiscordApiOptions,
    channel_id: &str,
) -> Result<(), BoxError> {
    let bot_token = api.credentials.as_ref().and_then(|c| c.bot_token.as_ref());
    let response = call_discord_api(CallDiscordApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: None,
        bot_token,
        fetch: api.fetch.clone(),
        method: None,
        path: &format!("/channels/{}/typing", urlencode(channel_id)),
    })
    .await?;
    if !response.ok {
        return Err(format!(
            "Discord typing indicator failed with HTTP {}.",
            response.status
        )
        .into());
    }
    Ok(())
}

/// Edits the original response for a deferred Discord interaction.
pub async fn edit_discord_original_response(
    api: &DiscordApiOptions,
    interaction_token: &str,
    body: &DiscordMessageBody,
) -> Result<DiscordPostedMessage, BoxError> {
    let application_id = resolve_discord_application_id(
        api.credentials
            .as_ref()
            .and_then(|c| c.application_id.as_ref()),
    )
    .await?;
    let response = call_discord_api(CallDiscordApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&normalize_message_body(body)),
        bot_token: None,
        fetch: api.fetch.clone(),
        method: Some(DiscordApiMethod::Patch),
        path: &format!(
            "/webhooks/{}/{}/messages/@original",
            urlencode(&application_id),
            urlencode(interaction_token)
        ),
    })
    .await?;
    if !response.ok {
        return Err(format!(
            "Discord edit original response failed with HTTP {}.",
            response.status
        )
        .into());
    }
    Ok(to_posted_message(response.body))
}

/// Creates a Discord interaction followup message.
pub async fn create_discord_followup_message(
    api: &DiscordApiOptions,
    interaction_token: &str,
    body: &DiscordMessageBody,
) -> Result<DiscordPostedMessage, BoxError> {
    let application_id = resolve_discord_application_id(
        api.credentials
            .as_ref()
            .and_then(|c| c.application_id.as_ref()),
    )
    .await?;
    let response = call_discord_api(CallDiscordApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&normalize_message_body(body)),
        bot_token: None,
        fetch: api.fetch.clone(),
        method: None,
        path: &format!(
            "/webhooks/{}/{}",
            urlencode(&application_id),
            urlencode(interaction_token)
        ),
    })
    .await?;
    if !response.ok {
        return Err(format!(
            "Discord followup message failed with HTTP {}.",
            response.status
        )
        .into());
    }
    Ok(to_posted_message(response.body))
}

fn urlencode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

fn last_index_of(chars: &[char], needle: char, from_index: usize) -> i64 {
    if chars.is_empty() {
        return -1;
    }
    let search_end = from_index.min(chars.len() - 1);
    for index in (0..=search_end).rev() {
        if chars[index] == needle {
            return index as i64;
        }
    }
    -1
}

/// Splits text into chunks Discord accepts as individual message contents. An empty string
/// yields one empty chunk so callers can handle no-content messages.
///
/// Operates on Rust `char`s rather than JS UTF-16 code units: identical for the common case
/// (ASCII/BMP text), off by one for astral-plane characters (most emoji), which JS counts as two
/// UTF-16 units and Rust counts as one `char`.
pub fn split_discord_message_content(content: &str) -> Vec<String> {
    let chars: Vec<char> = content.chars().collect();
    if chars.len() <= DISCORD_MESSAGE_CONTENT_MAX_LENGTH {
        return vec![content.to_string()];
    }

    let mut chunks = Vec::new();
    let mut rest = chars;
    while rest.len() > DISCORD_MESSAGE_CONTENT_MAX_LENGTH {
        let mut cut = last_index_of(&rest, '\n', DISCORD_MESSAGE_CONTENT_MAX_LENGTH);
        if cut <= 0 {
            cut = last_index_of(&rest, ' ', DISCORD_MESSAGE_CONTENT_MAX_LENGTH);
        }
        if cut <= 0 {
            cut = DISCORD_MESSAGE_CONTENT_MAX_LENGTH as i64;
        }
        let cut = cut as usize;
        let piece: String = rest[..cut].iter().collect();
        chunks.push(piece.trim_end().to_string());
        let remainder: String = rest[cut..].iter().collect();
        rest = remainder.trim_start().chars().collect();
    }
    chunks.push(rest.iter().collect());
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn discord_continuation_token_builds_a_channel_local_token_from_channel_and_conversation_ids() {
        assert_eq!(discord_continuation_token("C01", Some("M01")), "C01:M01");
        assert_eq!(discord_continuation_token("C01", None), "C01:");
    }

    #[test]
    fn split_discord_message_content_keeps_short_content_intact() {
        assert_eq!(
            split_discord_message_content("hello"),
            vec!["hello".to_string()]
        );
    }

    #[test]
    fn split_discord_message_content_splits_long_content_at_discords_2000_character_cap() {
        let content = format!("{}\n{}", "a".repeat(1990), "b".repeat(30));
        let chunks = split_discord_message_content(&content);
        assert_eq!(chunks.len(), 2);
        assert!(chunks[0].chars().count() <= 2000);
        assert_eq!(chunks[1], "b".repeat(30));
    }

    #[tokio::test]
    async fn call_discord_api_posts_json_with_optional_bot_auth() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .and(header("authorization", "Bot bot-token"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let mut body = JsonObject::new();
        body.insert(
            "content".to_string(),
            JsonValue::String("hello".to_string()),
        );
        let response = call_discord_api(CallDiscordApiInput {
            api_base_url: Some(&server.uri()),
            body: Some(&body),
            bot_token: Some(&DiscordBotToken::from("bot-token")),
            fetch: None,
            method: None,
            path: "/channels/C01/messages",
        })
        .await
        .unwrap();
        assert!(response.ok);
        assert_eq!(response.body.as_object().unwrap().get("id").unwrap(), "M01");
    }

    #[tokio::test]
    async fn send_discord_channel_message_suppresses_allowed_mentions_by_default() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let api = DiscordApiOptions {
            api_base_url: Some(server.uri()),
            credentials: Some(DiscordCredentials {
                bot_token: Some(DiscordBotToken::from("bot-token")),
                ..Default::default()
            }),
            fetch: None,
        };
        let posted =
            send_discord_channel_message(&api, "C01", &DiscordMessageBody::text("hello @everyone"))
                .await
                .unwrap();
        assert_eq!(posted.id, "M01");
        assert_eq!(posted.channel_id.as_deref(), Some("C01"));

        let requests = server.received_requests().await.unwrap();
        let sent_body: JsonValue = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(
            sent_body["allowed_mentions"],
            serde_json::json!({ "parse": [] })
        );
        assert_eq!(sent_body["content"], "hello @everyone");
    }

    #[tokio::test]
    async fn trigger_discord_typing_indicator_posts_to_discords_typing_endpoint_with_bot_auth() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/typing"))
            .and(header("authorization", "Bot bot-token"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let api = DiscordApiOptions {
            api_base_url: Some(server.uri()),
            credentials: Some(DiscordCredentials {
                bot_token: Some(DiscordBotToken::from("bot-token")),
                ..Default::default()
            }),
            fetch: None,
        };
        trigger_discord_typing_indicator(&api, "C01").await.unwrap();
    }

    #[tokio::test]
    async fn edit_discord_original_response_patches_the_original_interaction_message() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .and(path("/webhooks/APP1/tok/messages/@original"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M01" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let api = DiscordApiOptions {
            api_base_url: Some(server.uri()),
            credentials: Some(DiscordCredentials {
                application_id: Some(DiscordApplicationId::from("APP1")),
                ..Default::default()
            }),
            fetch: None,
        };
        let posted = edit_discord_original_response(&api, "tok", &DiscordMessageBody::text("hi"))
            .await
            .unwrap();
        assert_eq!(posted.id, "M01");
    }

    #[tokio::test]
    async fn create_discord_followup_message_posts_to_the_webhook_endpoint() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/webhooks/APP1/tok"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "channel_id": "C01", "id": "M02" })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let api = DiscordApiOptions {
            api_base_url: Some(server.uri()),
            credentials: Some(DiscordCredentials {
                application_id: Some(DiscordApplicationId::from("APP1")),
                ..Default::default()
            }),
            fetch: None,
        };
        let posted = create_discord_followup_message(&api, "tok", &DiscordMessageBody::text("hi"))
            .await
            .unwrap();
        assert_eq!(posted.id, "M02");
    }

    #[tokio::test]
    async fn non_2xx_responses_error_with_the_status_code() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/channels/C01/messages"))
            .respond_with(ResponseTemplate::new(403))
            .expect(1)
            .mount(&server)
            .await;

        let api = DiscordApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        };
        let error = send_discord_channel_message(&api, "C01", &DiscordMessageBody::text("hi"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("403"));
    }
}
