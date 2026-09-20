//! Inbound Telegram update parsing and prompt shaping (eve `telegram/inbound.ts`).
//!
//! The channel defines small, documented data shapes and does not return Telegram's raw webhook
//! payloads as the public API.

use serde_json::Value as JsonValue;

/// Telegram chat types the channel recognizes. Note: the channel parses `channel` updates but
/// never dispatches them to the agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TelegramChatType {
    Channel,
    Group,
    Private,
    Supergroup,
}

impl TelegramChatType {
    pub fn as_str(self) -> &'static str {
        match self {
            TelegramChatType::Channel => "channel",
            TelegramChatType::Group => "group",
            TelegramChatType::Private => "private",
            TelegramChatType::Supergroup => "supergroup",
        }
    }
}

impl std::fmt::Display for TelegramChatType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Parses the Telegram chat types eve recognizes from inbound and send responses.
pub fn parse_telegram_chat_type(value: Option<&JsonValue>) -> Option<TelegramChatType> {
    match value.and_then(JsonValue::as_str) {
        Some("channel") => Some(TelegramChatType::Channel),
        Some("group") => Some(TelegramChatType::Group),
        Some("private") => Some(TelegramChatType::Private),
        Some("supergroup") => Some(TelegramChatType::Supergroup),
        _ => None,
    }
}

/// Telegram user metadata that inbound messages and callbacks carry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramUser {
    pub first_name: Option<String>,
    pub id: String,
    pub is_bot: bool,
    pub language_code: Option<String>,
    pub last_name: Option<String>,
    pub username: Option<String>,
}

/// Telegram chat metadata that inbound messages carry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramChat {
    pub id: String,
    pub title: Option<String>,
    pub chat_type: TelegramChatType,
    pub username: Option<String>,
}

/// Inbound Telegram file attachment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TelegramAttachmentKind {
    Document,
    Photo,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramAttachment {
    pub file_id: String,
    pub file_name: Option<String>,
    pub file_unique_id: Option<String>,
    pub height: Option<i64>,
    pub kind: TelegramAttachmentKind,
    pub media_type: Option<String>,
    pub size: Option<u64>,
    pub width: Option<i64>,
}

/// Minimal Telegram message representation nested on replies/callbacks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramMessageReference {
    pub chat: TelegramChat,
    pub from: Option<TelegramUser>,
    pub message_id: String,
    pub message_thread_id: Option<i64>,
}

/// Channel-owned representation of one inbound Telegram message. `text` and `caption` default to
/// `""` (never absent), and `attachments` is always a vec (possibly empty).
#[derive(Clone, Debug, PartialEq)]
pub struct TelegramMessage {
    pub attachments: Vec<TelegramAttachment>,
    pub caption: String,
    pub chat: TelegramChat,
    pub from: Option<TelegramUser>,
    pub message_id: String,
    pub message_thread_id: Option<i64>,
    pub raw: serde_json::Map<String, JsonValue>,
    pub reply_to_message: Option<TelegramMessageReference>,
    pub text: String,
}

/// Channel-owned representation of one inbound Telegram callback query.
#[derive(Clone, Debug, PartialEq)]
pub struct TelegramCallbackQuery {
    pub data: Option<String>,
    pub from: TelegramUser,
    pub id: String,
    pub message: Option<TelegramMessageReference>,
    pub raw: serde_json::Map<String, JsonValue>,
}

/// Discriminated union of inbound updates the channel handles.
#[derive(Clone, Debug, PartialEq)]
pub enum TelegramUpdate {
    Message(TelegramMessage),
    CallbackQuery(TelegramCallbackQuery),
}

const TELEGRAM_RESPONSE_INSTRUCTIONS: &str = "Reply for Telegram in concise plain text. Avoid tables, long code fences, and formatting that depends on Markdown rendering.";

/// Inbound identity and response guidance that [`format_telegram_context_block`] renders into the
/// model-visible context block.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TelegramInboundContext {
    pub bot_username: Option<String>,
    pub chat_id: String,
    pub chat_title: Option<String>,
    pub chat_type: Option<TelegramChatType>,
    pub is_mentioned: Option<bool>,
    pub message_id: String,
    pub message_thread_id: Option<i64>,
    pub user_id: Option<String>,
    pub username: Option<String>,
}

/// Parses one JSON-decoded Telegram update payload.
pub fn parse_telegram_update(value: &JsonValue) -> Option<TelegramUpdate> {
    let object = value.as_object()?;

    if let Some(message) = object.get("message").and_then(parse_telegram_message) {
        return Some(TelegramUpdate::Message(message));
    }

    if let Some(callback_query) = object
        .get("callback_query")
        .and_then(parse_telegram_callback_query)
    {
        return Some(TelegramUpdate::CallbackQuery(callback_query));
    }

    None
}

/// Renders one [`TelegramInboundContext`] as a deterministic `<telegram_context>` block with
/// fixed response instructions and the chat and user identity fields.
pub fn format_telegram_context_block(context: &TelegramInboundContext) -> String {
    let mut lines = vec![
        "<telegram_context>".to_string(),
        "response_medium: telegram".to_string(),
        format!("response_instructions: {TELEGRAM_RESPONSE_INSTRUCTIONS}"),
        format!("chat_id: {}", context.chat_id),
    ];
    if let Some(chat_type) = context.chat_type {
        lines.push(format!("chat_type: {chat_type}"));
    }
    if let Some(chat_title) = &context.chat_title
        && !chat_title.is_empty()
    {
        lines.push(format!("chat_title: {chat_title}"));
    }
    lines.push(format!("message_id: {}", context.message_id));
    if let Some(message_thread_id) = context.message_thread_id {
        lines.push(format!("message_thread_id: {message_thread_id}"));
    }
    if let Some(user_id) = &context.user_id
        && !user_id.is_empty()
    {
        lines.push(format!("user_id: {user_id}"));
    }
    if let Some(username) = &context.username
        && !username.is_empty()
    {
        lines.push(format!("username: {username}"));
    }
    if let Some(bot_username) = &context.bot_username
        && !bot_username.is_empty()
    {
        lines.push(format!("bot_username: {bot_username}"));
    }
    if let Some(is_mentioned) = context.is_mentioned {
        lines.push(format!("is_mentioned: {is_mentioned}"));
    }
    lines.push("</telegram_context>".to_string());
    lines.join("\n")
}

fn parse_telegram_message(value: &JsonValue) -> Option<TelegramMessage> {
    let object = value.as_object()?;
    let chat = parse_telegram_chat(object.get("chat"))?;
    let message_id = number_like_to_string(object.get("message_id"))?;

    Some(TelegramMessage {
        attachments: parse_attachments(object),
        caption: object
            .get("caption")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_string(),
        chat,
        from: parse_telegram_user(object.get("from")),
        message_id,
        message_thread_id: object.get("message_thread_id").and_then(JsonValue::as_i64),
        raw: object.clone(),
        reply_to_message: object
            .get("reply_to_message")
            .and_then(parse_message_reference),
        text: object
            .get("text")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_string(),
    })
}

fn parse_telegram_callback_query(value: &JsonValue) -> Option<TelegramCallbackQuery> {
    let object = value.as_object()?;
    let id = object.get("id").and_then(JsonValue::as_str)?;
    if id.is_empty() {
        return None;
    }
    let from = parse_telegram_user(object.get("from"))?;
    Some(TelegramCallbackQuery {
        data: object
            .get("data")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        from,
        id: id.to_string(),
        message: object.get("message").and_then(parse_message_reference),
        raw: object.clone(),
    })
}

fn parse_message_reference(value: &JsonValue) -> Option<TelegramMessageReference> {
    let object = value.as_object()?;
    let chat = parse_telegram_chat(object.get("chat"))?;
    let message_id = number_like_to_string(object.get("message_id"))?;
    Some(TelegramMessageReference {
        chat,
        from: parse_telegram_user(object.get("from")),
        message_id,
        message_thread_id: object.get("message_thread_id").and_then(JsonValue::as_i64),
    })
}

fn parse_telegram_chat(value: Option<&JsonValue>) -> Option<TelegramChat> {
    let object = value?.as_object()?;
    let id = number_like_to_string(object.get("id"))?;
    let chat_type = parse_telegram_chat_type(object.get("type"))?;
    Some(TelegramChat {
        id,
        title: object
            .get("title")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        chat_type,
        username: object
            .get("username")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

fn parse_telegram_user(value: Option<&JsonValue>) -> Option<TelegramUser> {
    let object = value?.as_object()?;
    let id = number_like_to_string(object.get("id"))?;
    Some(TelegramUser {
        first_name: object
            .get("first_name")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        id,
        is_bot: object.get("is_bot").and_then(JsonValue::as_bool) == Some(true),
        language_code: object
            .get("language_code")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        last_name: object
            .get("last_name")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        username: object
            .get("username")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

fn parse_attachments(value: &serde_json::Map<String, JsonValue>) -> Vec<TelegramAttachment> {
    let mut attachments = Vec::new();
    if let Some(photo) = value.get("photo").and_then(parse_largest_photo) {
        attachments.push(photo);
    }
    if let Some(document) = value.get("document").and_then(parse_document) {
        attachments.push(document);
    }
    attachments
}

struct CandidatePhoto {
    file_id: String,
    file_unique_id: Option<String>,
    height: Option<i64>,
    size: Option<u64>,
    width: Option<i64>,
}

fn score_photo(photo: &CandidatePhoto) -> i64 {
    if let Some(size) = photo.size {
        return size as i64;
    }
    photo.width.unwrap_or(0) * photo.height.unwrap_or(0)
}

fn parse_largest_photo(value: &JsonValue) -> Option<TelegramAttachment> {
    let array = value.as_array()?;
    if array.is_empty() {
        return None;
    }
    let mut photos: Vec<CandidatePhoto> = array
        .iter()
        .filter_map(|photo| {
            let object = photo.as_object()?;
            let file_id = object
                .get("file_id")
                .and_then(JsonValue::as_str)
                .unwrap_or("")
                .to_string();
            if file_id.is_empty() {
                return None;
            }
            Some(CandidatePhoto {
                file_id,
                file_unique_id: object
                    .get("file_unique_id")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string),
                height: object.get("height").and_then(JsonValue::as_i64),
                size: object.get("file_size").and_then(JsonValue::as_u64),
                width: object.get("width").and_then(JsonValue::as_i64),
            })
        })
        .collect();
    photos.sort_by_key(|photo| std::cmp::Reverse(score_photo(photo)));
    let selected = photos.into_iter().next()?;
    Some(TelegramAttachment {
        file_id: selected.file_id,
        file_name: Some("photo.jpg".to_string()),
        file_unique_id: selected.file_unique_id,
        height: selected.height,
        kind: TelegramAttachmentKind::Photo,
        media_type: Some("image/jpeg".to_string()),
        size: selected.size,
        width: selected.width,
    })
}

fn parse_document(value: &JsonValue) -> Option<TelegramAttachment> {
    let object = value.as_object()?;
    let file_id = object.get("file_id").and_then(JsonValue::as_str)?;
    Some(TelegramAttachment {
        file_id: file_id.to_string(),
        file_name: object
            .get("file_name")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        file_unique_id: object
            .get("file_unique_id")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        height: None,
        kind: TelegramAttachmentKind::Document,
        media_type: object
            .get("mime_type")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        size: object.get("file_size").and_then(JsonValue::as_u64),
        width: None,
    })
}

fn number_like_to_string(value: Option<&JsonValue>) -> Option<String> {
    match value? {
        JsonValue::String(s) if !s.is_empty() => Some(s.clone()),
        JsonValue::Number(n) if n.as_f64().is_some_and(f64::is_finite) => Some(n.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_inbound_messages_with_text_actor_reply_context_and_largest_photo() {
        let update = parse_telegram_update(&json!({
            "update_id": 1,
            "message": {
                "message_id": 10,
                "message_thread_id": 7,
                "from": { "id": 42, "is_bot": false, "first_name": "Ada", "username": "ada" },
                "chat": { "id": -1001, "type": "supergroup", "title": "Ops" },
                "text": "/ask@testbot hello",
                "reply_to_message": {
                    "message_id": 9,
                    "from": { "id": 99, "is_bot": true, "username": "testbot" },
                    "chat": { "id": -1001, "type": "supergroup", "title": "Ops" },
                },
                "photo": [
                    { "file_id": "small", "file_unique_id": "u1", "width": 10, "height": 10, "file_size": 100 },
                    { "file_id": "large", "file_unique_id": "u2", "width": 20, "height": 20, "file_size": 400 },
                ],
            },
        }))
        .unwrap();

        let TelegramUpdate::Message(message) = update else {
            panic!("expected message");
        };
        assert_eq!(message.message_id, "10");
        assert_eq!(message.message_thread_id, Some(7));
        assert_eq!(message.text, "/ask@testbot hello");
        assert_eq!(message.chat.id, "-1001");
        assert_eq!(message.chat.chat_type, TelegramChatType::Supergroup);
        assert_eq!(message.chat.title.as_deref(), Some("Ops"));
        assert_eq!(message.from.as_ref().unwrap().id, "42");
        assert_eq!(
            message.from.as_ref().unwrap().username.as_deref(),
            Some("ada")
        );
        let reply = message.reply_to_message.as_ref().unwrap();
        assert_eq!(reply.message_id, "9");
        assert!(reply.from.as_ref().unwrap().is_bot);
        assert_eq!(message.attachments.len(), 1);
        assert_eq!(message.attachments[0].file_id, "large");
        assert_eq!(message.attachments[0].kind, TelegramAttachmentKind::Photo);
        assert_eq!(
            message.attachments[0].media_type.as_deref(),
            Some("image/jpeg")
        );
    }

    #[test]
    fn parses_document_messages_and_callback_queries() {
        let message = parse_telegram_update(&json!({
            "message": {
                "message_id": 11,
                "chat": { "id": 42, "type": "private" },
                "document": {
                    "file_id": "doc-id",
                    "file_name": "report.pdf",
                    "mime_type": "application/pdf",
                    "file_size": 123,
                },
            },
        }))
        .unwrap();
        let TelegramUpdate::Message(message) = message else {
            panic!("expected message");
        };
        assert_eq!(message.attachments.len(), 1);
        assert_eq!(message.attachments[0].file_id, "doc-id");
        assert_eq!(
            message.attachments[0].file_name.as_deref(),
            Some("report.pdf")
        );
        assert_eq!(
            message.attachments[0].kind,
            TelegramAttachmentKind::Document
        );
        assert_eq!(
            message.attachments[0].media_type.as_deref(),
            Some("application/pdf")
        );
        assert_eq!(message.attachments[0].size, Some(123));

        let callback = parse_telegram_update(&json!({
            "callback_query": {
                "id": "cb1",
                "from": { "id": 42, "is_bot": false, "username": "ada" },
                "data": "eve:0",
                "message": {
                    "message_id": 12,
                    "chat": { "id": 42, "type": "private" },
                },
            },
        }))
        .unwrap();
        let TelegramUpdate::CallbackQuery(callback) = callback else {
            panic!("expected callback query");
        };
        assert_eq!(callback.data.as_deref(), Some("eve:0"));
        assert_eq!(callback.from.id, "42");
        assert_eq!(callback.from.username.as_deref(), Some("ada"));
        assert_eq!(callback.id, "cb1");
        let message = callback.message.as_ref().unwrap();
        assert_eq!(message.message_id, "12");
        assert_eq!(message.chat.id, "42");
    }

    #[test]
    fn returns_none_for_unsupported_or_incomplete_updates() {
        assert!(parse_telegram_update(&json!({ "edited_message": {} })).is_none());
        assert!(parse_telegram_update(&json!({ "message": { "message_id": 1 } })).is_none());
    }

    #[test]
    fn renders_a_deterministic_context_block() {
        let block = format_telegram_context_block(&TelegramInboundContext {
            bot_username: Some("testbot".to_string()),
            chat_id: "-1001".to_string(),
            chat_title: Some("Ops".to_string()),
            chat_type: Some(TelegramChatType::Supergroup),
            is_mentioned: Some(true),
            message_id: "10".to_string(),
            message_thread_id: Some(7),
            user_id: Some("42".to_string()),
            username: Some("ada".to_string()),
        });
        assert!(block.contains("is_mentioned: true"));
    }

    #[test]
    fn renders_chat_and_actor_identity_into_the_block() {
        let block = format_telegram_context_block(&TelegramInboundContext {
            chat_id: "42".to_string(),
            chat_type: Some(TelegramChatType::Private),
            message_id: "1".to_string(),
            user_id: Some("7".to_string()),
            username: Some("ada".to_string()),
            ..Default::default()
        });
        assert!(block.contains("<telegram_context>"));
        assert!(block.contains("chat_id: 42"));
        assert!(block.contains("user_id: 7"));
        assert!(block.contains("username: ada"));
    }
}
