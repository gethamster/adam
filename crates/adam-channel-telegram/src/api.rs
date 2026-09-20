//! Minimal Telegram Bot API wrapper for the Telegram channel (eve `telegram/api.ts`).
//!
//! The channel talks directly to Telegram's JSON HTTP API through its own `reqwest::Client`
//! instead of exposing a third-party SDK through public surfaces.
//!
//! eve's `api.ts` issues single-shot HTTP calls with no retry or rate-limit backoff of its own
//! (Telegram 429s are not specially handled); this port stays faithful to that — no invented
//! retry policy.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{Map as JsonMap, Value as JsonValue};

use crate::BoxError;
use crate::inbound::{TelegramChatType, parse_telegram_chat_type};

/// An async secret provider: `() -> Future<Output = Result<String, BoxError>>`.
type AsyncSecretProvider =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send>> + Send + Sync>;

/// Telegram bot token, materialized directly or from an async secret provider.
#[derive(Clone)]
pub enum TelegramBotToken {
    Static(String),
    Provider(AsyncSecretProvider),
}

impl std::fmt::Debug for TelegramBotToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TelegramBotToken::Static(_) => f.write_str("TelegramBotToken::Static(..)"),
            TelegramBotToken::Provider(_) => f.write_str("TelegramBotToken::Provider(..)"),
        }
    }
}

impl From<String> for TelegramBotToken {
    fn from(value: String) -> Self {
        TelegramBotToken::Static(value)
    }
}
impl From<&str> for TelegramBotToken {
    fn from(value: &str) -> Self {
        TelegramBotToken::Static(value.to_string())
    }
}

impl TelegramBotToken {
    pub fn provider<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        TelegramBotToken::Provider(Arc::new(move || Box::pin(f())))
    }

    async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            TelegramBotToken::Static(value) => Ok(value.clone()),
            TelegramBotToken::Provider(provider) => provider().await,
        }
    }
}

/// Reads `TELEGRAM_BOT_TOKEN` from the process environment. This is the only place besides
/// [`crate::verify::resolve_telegram_webhook_secret_token`]'s equivalent allowed to call
/// `std::env::var` directly; it exists solely to reproduce eve's `resolveTelegramBotToken`
/// fallback.
#[allow(clippy::disallowed_methods)]
fn bot_token_env_fallback() -> Option<String> {
    std::env::var("TELEGRAM_BOT_TOKEN").ok()
}

/// Resolves a Telegram bot token, falling back to `TELEGRAM_BOT_TOKEN`.
pub async fn resolve_telegram_bot_token(
    token: Option<&TelegramBotToken>,
) -> Result<String, BoxError> {
    match token {
        Some(token) => token.resolve().await,
        None => bot_token_env_fallback().ok_or_else(|| "TELEGRAM_BOT_TOKEN is required.".into()),
    }
}

/// Credentials for the native Telegram channel.
#[derive(Clone, Debug, Default)]
pub struct TelegramCredentials {
    pub bot_token: Option<TelegramBotToken>,
}

/// Common options for the Telegram API helpers. `api_base_url` defaults to
/// `https://api.telegram.org`; `file_base_url` falls back to `api_base_url` for file downloads.
#[derive(Clone, Debug, Default)]
pub struct TelegramApiOptions {
    pub api_base_url: Option<String>,
    pub file_base_url: Option<String>,
}

/// Decoded result of a Telegram JSON API call: `body` is the parsed response (JSON object,
/// string, or null); `ok` and `status` mirror the HTTP response.
#[derive(Clone, Debug)]
pub struct TelegramApiResponse {
    pub body: JsonValue,
    pub ok: bool,
    pub status: u16,
}

/// Minimal Telegram message object returned by channel write operations.
#[derive(Clone, Debug, Default)]
pub struct TelegramMessageResult {
    /// Telegram message id, or `""` when Telegram returned no message id.
    pub id: String,
    /// Telegram chat id associated with the message, when Telegram returned one.
    pub chat_id: Option<String>,
    /// Recognized Telegram chat type associated with the message, when returned.
    pub chat_type: Option<TelegramChatType>,
    /// Telegram's raw JSON response.
    pub raw: JsonValue,
}

/// Callback query that grants this ephemeral response's 15-second delivery window, and the
/// Telegram user id that may view a group or supergroup response.
#[derive(Clone, Debug, Default)]
pub struct TelegramEphemeralMessageParameters {
    pub callback_query_id: Option<String>,
    pub receiver_user_id: String,
}

/// Body for Telegram's `sendMessage`. Only `text` is required; the remaining snake_case fields
/// are forwarded to Telegram unchanged.
#[derive(Clone, Debug, Default)]
pub struct TelegramMessageBody {
    pub disable_notification: Option<bool>,
    /// Delivers this group or supergroup response only to one member.
    pub ephemeral_message_parameters: Option<TelegramEphemeralMessageParameters>,
    pub link_preview_options: Option<JsonMap<String, JsonValue>>,
    pub message_thread_id: Option<i64>,
    pub protect_content: Option<bool>,
    pub reply_markup: Option<JsonValue>,
    pub reply_parameters: Option<JsonMap<String, JsonValue>>,
    pub text: String,
}

impl TelegramMessageBody {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            ..Default::default()
        }
    }

    pub fn to_json(&self) -> JsonMap<String, JsonValue> {
        let mut object = JsonMap::new();
        object.insert("text".to_string(), JsonValue::String(self.text.clone()));
        if let Some(value) = self.disable_notification {
            object.insert("disable_notification".to_string(), JsonValue::Bool(value));
        }
        if let Some(params) = &self.ephemeral_message_parameters {
            let mut ephemeral = JsonMap::new();
            if let Some(id) = &params.callback_query_id {
                ephemeral.insert(
                    "callback_query_id".to_string(),
                    JsonValue::String(id.clone()),
                );
            }
            ephemeral.insert(
                "receiver_user_id".to_string(),
                JsonValue::String(params.receiver_user_id.clone()),
            );
            object.insert(
                "ephemeral_message_parameters".to_string(),
                JsonValue::Object(ephemeral),
            );
        }
        if let Some(options) = &self.link_preview_options {
            object.insert(
                "link_preview_options".to_string(),
                JsonValue::Object(options.clone()),
            );
        }
        if let Some(thread_id) = self.message_thread_id {
            object.insert(
                "message_thread_id".to_string(),
                JsonValue::Number(thread_id.into()),
            );
        }
        if let Some(value) = self.protect_content {
            object.insert("protect_content".to_string(), JsonValue::Bool(value));
        }
        if let Some(markup) = &self.reply_markup {
            object.insert("reply_markup".to_string(), markup.clone());
        }
        if let Some(params) = &self.reply_parameters {
            object.insert(
                "reply_parameters".to_string(),
                JsonValue::Object(params.clone()),
            );
        }
        object
    }

    fn from_json_map(mut object: JsonMap<String, JsonValue>) -> Self {
        Self {
            disable_notification: object
                .remove("disable_notification")
                .and_then(|v| v.as_bool()),
            ephemeral_message_parameters: object.remove("ephemeral_message_parameters").and_then(
                |v| {
                    let object = v.as_object()?;
                    Some(TelegramEphemeralMessageParameters {
                        callback_query_id: object
                            .get("callback_query_id")
                            .and_then(JsonValue::as_str)
                            .map(str::to_string),
                        receiver_user_id: object
                            .get("receiver_user_id")
                            .map(|v| match v {
                                JsonValue::String(s) => s.clone(),
                                other => other.to_string(),
                            })
                            .unwrap_or_default(),
                    })
                },
            ),
            link_preview_options: object.remove("link_preview_options").and_then(|v| match v {
                JsonValue::Object(map) => Some(map),
                _ => None,
            }),
            message_thread_id: object.remove("message_thread_id").and_then(|v| v.as_i64()),
            protect_content: object.remove("protect_content").and_then(|v| v.as_bool()),
            reply_markup: object.remove("reply_markup"),
            reply_parameters: object.remove("reply_parameters").and_then(|v| match v {
                JsonValue::Object(map) => Some(map),
                _ => None,
            }),
            text: object
                .remove("text")
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default(),
        }
    }
}

impl serde::Serialize for TelegramMessageBody {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for TelegramMessageBody {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let object = JsonMap::<String, JsonValue>::deserialize(deserializer)?;
        Ok(TelegramMessageBody::from_json_map(object))
    }
}

/// Telegram's documented text-message cap.
pub const TELEGRAM_MESSAGE_TEXT_MAX_LENGTH: usize = 4096;

/// Builds the channel-local continuation token.
///
/// Private chats use only `chat_id`; group and forum-topic sessions add `message_thread_id` and
/// `conversation_id` so multiple bot conversations in the same chat do not collapse into one
/// session.
pub fn telegram_continuation_token(
    chat_id: &str,
    conversation_id: Option<&str>,
    message_thread_id: Option<i64>,
) -> String {
    let thread = message_thread_id
        .map(|id| id.to_string())
        .unwrap_or_default();
    let conversation = conversation_id.unwrap_or_default();
    format!("{chat_id}:{thread}:{conversation}")
}

fn api_base(api_base_url: Option<&str>) -> &str {
    api_base_url.unwrap_or("https://api.telegram.org")
}

/// Low-level Telegram JSON API call.
pub async fn call_telegram_api(
    input: CallTelegramApiInput<'_>,
) -> Result<TelegramApiResponse, BoxError> {
    let token = resolve_telegram_bot_token(input.bot_token).await?;
    let url = format!(
        "{}/bot{token}/{}",
        api_base(input.api_base_url),
        percent_encode_method(input.method)
    );
    let mut request = input
        .client
        .post(&url)
        .header("content-type", "application/json; charset=utf-8");
    if let Some(body) = input.body {
        request = request.body(serde_json::to_vec(&JsonValue::Object(body.clone()))?);
    }
    let response = request.send().await?;
    let status = response.status().as_u16();
    let ok = response.status().is_success();
    let text = response.text().await?;
    let body = parse_response_body(&text);
    Ok(TelegramApiResponse { body, ok, status })
}

/// Inputs for [`call_telegram_api`].
pub struct CallTelegramApiInput<'a> {
    pub api_base_url: Option<&'a str>,
    pub body: Option<&'a JsonMap<String, JsonValue>>,
    pub bot_token: Option<&'a TelegramBotToken>,
    pub client: &'a reqwest::Client,
    pub method: &'a str,
}

/// Sends a text message through Telegram's `sendMessage` method.
pub async fn send_telegram_message(
    client: &reqwest::Client,
    api: &TelegramApiOptions,
    credentials: &TelegramCredentials,
    chat_id: &str,
    body: &TelegramMessageBody,
) -> Result<TelegramMessageResult, BoxError> {
    let mut json = body.to_json();
    json.insert("chat_id".to_string(), chat_id_json(chat_id));
    let response = call_telegram_api(CallTelegramApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&json),
        bot_token: credentials.bot_token.as_ref(),
        client,
        method: "sendMessage",
    })
    .await?;
    if !response.ok {
        return Err(format!(
            "Telegram sendMessage failed with HTTP {}: {}",
            response.status,
            format_telegram_error_body(&response.body)
        )
        .into());
    }
    Ok(to_telegram_message_result(&response.body))
}

/// Sends a Telegram chat action (e.g. `typing`) for the given chat. Pass `message_thread_id` to
/// scope the indicator to a forum topic.
pub async fn send_telegram_chat_action(
    client: &reqwest::Client,
    api: &TelegramApiOptions,
    credentials: &TelegramCredentials,
    action: &str,
    chat_id: &str,
    message_thread_id: Option<i64>,
) -> Result<TelegramApiResponse, BoxError> {
    let mut json = JsonMap::new();
    json.insert("action".to_string(), JsonValue::String(action.to_string()));
    json.insert("chat_id".to_string(), chat_id_json(chat_id));
    if let Some(thread_id) = message_thread_id {
        json.insert(
            "message_thread_id".to_string(),
            JsonValue::Number(thread_id.into()),
        );
    }
    call_telegram_api(CallTelegramApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&json),
        bot_token: credentials.bot_token.as_ref(),
        client,
        method: "sendChatAction",
    })
    .await
}

/// Answers a Telegram callback query so the user's client clears the spinner.
pub async fn answer_telegram_callback_query(
    client: &reqwest::Client,
    api: &TelegramApiOptions,
    credentials: &TelegramCredentials,
    callback_query_id: &str,
    show_alert: Option<bool>,
    text: Option<&str>,
) -> Result<TelegramApiResponse, BoxError> {
    let mut json = JsonMap::new();
    json.insert(
        "callback_query_id".to_string(),
        JsonValue::String(callback_query_id.to_string()),
    );
    if let Some(show_alert) = show_alert {
        json.insert("show_alert".to_string(), JsonValue::Bool(show_alert));
    }
    if let Some(text) = text {
        json.insert("text".to_string(), JsonValue::String(text.to_string()));
    }
    call_telegram_api(CallTelegramApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&json),
        bot_token: credentials.bot_token.as_ref(),
        client,
        method: "answerCallbackQuery",
    })
    .await
}

/// Edits the text and optional reply markup for one Telegram message.
pub async fn edit_telegram_message_text(
    client: &reqwest::Client,
    api: &TelegramApiOptions,
    credentials: &TelegramCredentials,
    chat_id: &str,
    message_id: &str,
    reply_markup: Option<&JsonValue>,
    text: &str,
) -> Result<TelegramApiResponse, BoxError> {
    let mut json = JsonMap::new();
    json.insert("chat_id".to_string(), chat_id_json(chat_id));
    json.insert("message_id".to_string(), message_id_json(message_id));
    if let Some(markup) = reply_markup {
        json.insert("reply_markup".to_string(), markup.clone());
    }
    json.insert("text".to_string(), JsonValue::String(text.to_string()));
    call_telegram_api(CallTelegramApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&json),
        bot_token: credentials.bot_token.as_ref(),
        client,
        method: "editMessageText",
    })
    .await
}

/// Edits only the reply markup for one Telegram message.
pub async fn edit_telegram_message_reply_markup(
    client: &reqwest::Client,
    api: &TelegramApiOptions,
    credentials: &TelegramCredentials,
    chat_id: &str,
    message_id: &str,
    reply_markup: Option<&JsonValue>,
) -> Result<TelegramApiResponse, BoxError> {
    let mut json = JsonMap::new();
    json.insert("chat_id".to_string(), chat_id_json(chat_id));
    json.insert("message_id".to_string(), message_id_json(message_id));
    if let Some(markup) = reply_markup {
        json.insert("reply_markup".to_string(), markup.clone());
    }
    call_telegram_api(CallTelegramApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&json),
        bot_token: credentials.bot_token.as_ref(),
        client,
        method: "editMessageReplyMarkup",
    })
    .await
}

/// Resolved Telegram file metadata from `getFile`.
pub struct TelegramFile {
    pub file_path: String,
    pub raw: JsonValue,
}

/// Resolves Telegram file metadata through `getFile`.
pub async fn get_telegram_file(
    client: &reqwest::Client,
    api: &TelegramApiOptions,
    credentials: &TelegramCredentials,
    file_id: &str,
) -> Result<TelegramFile, BoxError> {
    let mut json = JsonMap::new();
    json.insert(
        "file_id".to_string(),
        JsonValue::String(file_id.to_string()),
    );
    let response = call_telegram_api(CallTelegramApiInput {
        api_base_url: api.api_base_url.as_deref(),
        body: Some(&json),
        bot_token: credentials.bot_token.as_ref(),
        client,
        method: "getFile",
    })
    .await?;
    if !response.ok {
        return Err(format!("Telegram getFile failed with HTTP {}.", response.status).into());
    }
    let result = response
        .body
        .as_object()
        .and_then(|body| body.get("result"))
        .and_then(JsonValue::as_object);
    let file_path = result
        .and_then(|result| result.get("file_path"))
        .and_then(JsonValue::as_str)
        .filter(|path| !path.is_empty());
    match file_path {
        Some(file_path) => Ok(TelegramFile {
            file_path: file_path.to_string(),
            raw: response.body,
        }),
        None => Err("Telegram getFile response did not include result.file_path.".into()),
    }
}

/// Downloads file bytes from Telegram's file endpoint.
pub async fn download_telegram_file(
    client: &reqwest::Client,
    api: &TelegramApiOptions,
    credentials: &TelegramCredentials,
    file_path: &str,
) -> Result<reqwest::Response, BoxError> {
    let token = resolve_telegram_bot_token(credentials.bot_token.as_ref()).await?;
    let base = api
        .file_base_url
        .as_deref()
        .or(api.api_base_url.as_deref())
        .unwrap_or("https://api.telegram.org");
    let url = format!("{base}/file/bot{token}/{file_path}");
    Ok(client.get(&url).send().await?)
}

/// Splits text into chunks Telegram will accept as individual sendMessage calls.
pub fn split_telegram_message_text(text: &str) -> Vec<String> {
    if text.chars().count() <= TELEGRAM_MESSAGE_TEXT_MAX_LENGTH {
        return vec![text.to_string()];
    }

    let mut chunks = Vec::new();
    let mut rest: Vec<char> = text.chars().collect();
    while rest.len() > TELEGRAM_MESSAGE_TEXT_MAX_LENGTH {
        let mut cut = rfind_char(&rest, '\n', TELEGRAM_MESSAGE_TEXT_MAX_LENGTH);
        if cut == 0 {
            cut = rfind_char(&rest, ' ', TELEGRAM_MESSAGE_TEXT_MAX_LENGTH);
        }
        if cut == 0 {
            cut = TELEGRAM_MESSAGE_TEXT_MAX_LENGTH;
        }
        let head: String = rest[..cut].iter().collect();
        chunks.push(head.trim_end().to_string());
        rest = rest[cut..].to_vec();
        let trimmed_start = rest
            .iter()
            .position(|c| !c.is_whitespace())
            .unwrap_or(rest.len());
        rest = rest[trimmed_start..].to_vec();
    }
    chunks.push(rest.into_iter().collect());
    chunks
}

/// `lastIndexOf(needle, search_from)` over a char slice: searches `chars[..=search_from.min(len-1)]`
/// for the last occurrence of `needle`, or `0` when absent (mirrors JS `String.lastIndexOf`
/// returning `-1`, folded to `0` by the caller like eve's `cut <= 0` checks).
fn rfind_char(chars: &[char], needle: char, search_from: usize) -> usize {
    let end = search_from.min(chars.len().saturating_sub(1));
    for index in (0..=end).rev() {
        if chars[index] == needle {
            return index;
        }
    }
    0
}

/// Telegram chat ids are strings all the way through the channel (`TelegramChat.id: string` in
/// eve's `inbound.ts`); unlike `message_id`, eve never coerces `chat_id` to a number when
/// posting, so this stays a JSON string.
fn chat_id_json(chat_id: &str) -> JsonValue {
    JsonValue::String(chat_id.to_string())
}

fn message_id_json(message_id: &str) -> JsonValue {
    match message_id.parse::<i64>() {
        Ok(id) => JsonValue::Number(id.into()),
        Err(_) => JsonValue::String(message_id.to_string()),
    }
}

fn percent_encode_method(method: &str) -> String {
    let mut out = String::with_capacity(method.len());
    for byte in method.bytes() {
        let is_unreserved =
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if is_unreserved {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn to_telegram_message_result(body: &JsonValue) -> TelegramMessageResult {
    let result = body.as_object().and_then(|raw| raw.get("result"));
    let chat = result
        .and_then(|result| result.as_object())
        .and_then(|result| result.get("chat"));
    let chat_id = chat
        .and_then(JsonValue::as_object)
        .and_then(|chat| chat.get("id"))
        .and_then(number_or_string_to_string);
    let chat_type = chat
        .and_then(JsonValue::as_object)
        .and_then(|chat| chat.get("type"))
        .and_then(|value| parse_telegram_chat_type(Some(value)));
    let id = result
        .and_then(JsonValue::as_object)
        .and_then(|result| result.get("message_id"))
        .and_then(number_or_string_to_string)
        .unwrap_or_default();
    TelegramMessageResult {
        id,
        chat_id,
        chat_type,
        raw: body.clone(),
    }
}

fn number_or_string_to_string(value: &JsonValue) -> Option<String> {
    match value {
        JsonValue::String(s) => Some(s.clone()),
        JsonValue::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn format_telegram_error_body(body: &JsonValue) -> String {
    if let JsonValue::String(s) = body {
        return s.clone();
    }
    if let Some(description) = body
        .as_object()
        .and_then(|body| body.get("description"))
        .and_then(JsonValue::as_str)
        && !description.is_empty()
    {
        return description.to_string();
    }
    match serde_json::to_string(body) {
        Ok(text) if !text.is_empty() => text,
        _ => "empty response body".to_string(),
    }
}

fn parse_response_body(text: &str) -> JsonValue {
    if text.is_empty() {
        return JsonValue::Null;
    }
    serde_json::from_str(text).unwrap_or_else(|_| JsonValue::String(text.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn telegram_continuation_token_builds_a_channel_local_token() {
        assert_eq!(telegram_continuation_token("123", None, None), "123::");
        assert_eq!(
            telegram_continuation_token("-1001", Some("88"), Some(7)),
            "-1001:7:88"
        );
    }

    #[tokio::test]
    async fn call_telegram_api_posts_json_to_the_bot_api_with_the_resolved_token() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botbot-token/sendMessage"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "ok": true, "result": true })),
            )
            .mount(&server)
            .await;

        let client = reqwest::Client::new();
        let mut body = JsonMap::new();
        body.insert("chat_id".to_string(), JsonValue::String("C1".to_string()));
        body.insert("text".to_string(), JsonValue::String("hello".to_string()));
        let response = call_telegram_api(CallTelegramApiInput {
            api_base_url: Some(&server.uri()),
            body: Some(&body),
            bot_token: Some(&TelegramBotToken::from("bot-token")),
            client: &client,
            method: "sendMessage",
        })
        .await
        .unwrap();
        assert!(response.ok);

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].body_json::<JsonValue>().unwrap(),
            serde_json::json!({ "chat_id": "C1", "text": "hello" })
        );
    }

    #[tokio::test]
    async fn keeps_the_telegram_token_delimiter_unescaped_in_the_api_path() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/bot123456:ABCDEF/getMe"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "ok": true })),
            )
            .mount(&server)
            .await;

        let client = reqwest::Client::new();
        let response = call_telegram_api(CallTelegramApiInput {
            api_base_url: Some(&server.uri()),
            body: None,
            bot_token: Some(&TelegramBotToken::from("123456:ABCDEF")),
            client: &client,
            method: "getMe",
        })
        .await
        .unwrap();
        assert!(response.ok);
    }

    #[tokio::test]
    async fn send_telegram_message_extracts_the_posted_message_id_and_chat_id() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botbot-token/sendMessage"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true,
                "result": { "message_id": 42, "chat": { "id": -1001 } },
            })))
            .mount(&server)
            .await;
        let client = reqwest::Client::new();
        let posted = send_telegram_message(
            &client,
            &TelegramApiOptions {
                api_base_url: Some(server.uri()),
                file_base_url: None,
            },
            &TelegramCredentials {
                bot_token: Some("bot-token".into()),
            },
            "-1001",
            &TelegramMessageBody::text("hello"),
        )
        .await
        .unwrap();
        assert_eq!(posted.id, "42");
        assert_eq!(posted.chat_id.as_deref(), Some("-1001"));
    }

    #[tokio::test]
    async fn send_telegram_message_includes_telegrams_error_description_when_delivery_fails() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botbot-token/sendMessage"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "description": "Bad Request: bot is not an administrator",
            })))
            .mount(&server)
            .await;
        let client = reqwest::Client::new();
        let error = send_telegram_message(
            &client,
            &TelegramApiOptions {
                api_base_url: Some(server.uri()),
                file_base_url: None,
            },
            &TelegramCredentials {
                bot_token: Some("bot-token".into()),
            },
            "-1001",
            &TelegramMessageBody::text("hello"),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Telegram sendMessage failed with HTTP 400: Bad Request: bot is not an administrator"
        );
    }

    #[tokio::test]
    async fn send_telegram_message_extracts_recognized_chat_types() {
        for chat_type in ["channel", "group", "private", "supergroup"] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/botbot-token/sendMessage"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "ok": true,
                    "result": { "message_id": 42, "chat": { "id": -1001, "type": chat_type } },
                })))
                .mount(&server)
                .await;
            let client = reqwest::Client::new();
            let posted = send_telegram_message(
                &client,
                &TelegramApiOptions {
                    api_base_url: Some(server.uri()),
                    file_base_url: None,
                },
                &TelegramCredentials {
                    bot_token: Some("bot-token".into()),
                },
                "-1001",
                &TelegramMessageBody::text("hello"),
            )
            .await
            .unwrap();
            assert_eq!(posted.chat_type.map(|t| t.as_str()), Some(chat_type));
        }
    }

    #[tokio::test]
    async fn send_telegram_message_ignores_missing_and_unrecognized_chat_types() {
        for chat in [
            serde_json::json!({ "id": -1001 }),
            serde_json::json!({ "id": -1001, "type": "bot" }),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/botbot-token/sendMessage"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "ok": true,
                    "result": { "message_id": 42, "chat": chat },
                })))
                .mount(&server)
                .await;
            let client = reqwest::Client::new();
            let posted = send_telegram_message(
                &client,
                &TelegramApiOptions {
                    api_base_url: Some(server.uri()),
                    file_base_url: None,
                },
                &TelegramCredentials {
                    bot_token: Some("bot-token".into()),
                },
                "-1001",
                &TelegramMessageBody::text("hello"),
            )
            .await
            .unwrap();
            assert!(posted.chat_type.is_none());
        }
    }

    #[tokio::test]
    async fn edit_telegram_message_text_sends_the_replacement_text_and_omits_reply_markup() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botbot-token/editMessageText"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "ok": true })),
            )
            .mount(&server)
            .await;
        let client = reqwest::Client::new();
        edit_telegram_message_text(
            &client,
            &TelegramApiOptions {
                api_base_url: Some(server.uri()),
                file_base_url: None,
            },
            &TelegramCredentials {
                bot_token: Some("bot-token".into()),
            },
            "C1",
            "42",
            None,
            "Notion connected.",
        )
        .await
        .unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests[0].body_json::<JsonValue>().unwrap(),
            serde_json::json!({ "chat_id": "C1", "message_id": 42, "text": "Notion connected." })
        );
    }

    #[tokio::test]
    async fn send_telegram_chat_action_passes_message_thread_id_when_supplied() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/botbot-token/sendChatAction"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "ok": true })),
            )
            .mount(&server)
            .await;
        let client = reqwest::Client::new();
        send_telegram_chat_action(
            &client,
            &TelegramApiOptions {
                api_base_url: Some(server.uri()),
                file_base_url: None,
            },
            &TelegramCredentials {
                bot_token: Some("bot-token".into()),
            },
            "typing",
            "-1001",
            Some(10),
        )
        .await
        .unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests[0].body_json::<JsonValue>().unwrap(),
            serde_json::json!({ "action": "typing", "chat_id": "-1001", "message_thread_id": 10 })
        );
    }

    #[test]
    fn split_telegram_message_text_keeps_short_content_intact_and_splits_long_content() {
        assert_eq!(
            split_telegram_message_text("short"),
            vec!["short".to_string()]
        );

        let text = format!("{}\n{}", "a".repeat(4090), "b".repeat(20));
        let chunks = split_telegram_message_text(&text);
        assert_eq!(chunks.len(), 2);
        assert!(chunks[0].chars().count() <= 4096);
        assert_eq!(chunks[1], "b".repeat(20));
    }
}
