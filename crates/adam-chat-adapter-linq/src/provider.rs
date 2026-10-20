//! Inbound wire normalization from the integrity-verified Linq adapter 0.5.1 and SDK 0.47.1.
use adam_chat_adapter::{
    Attachment, AttachmentType, Author, ChatAdapterError, ChatResult, IsBot, Message,
    MessageMetadata, parse_markdown,
};
use chrono::{DateTime, Utc};
use serde_json::Value;

fn invalid() -> ChatAdapterError {
    ChatAdapterError::Other("Invalid Linq message payload.".into())
}
fn required(value: &Value) -> ChatResult<&str> {
    value
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 512 && !s.chars().any(char::is_control))
        .ok_or_else(invalid)
}

/// None identifies the original native forwarding shape, which remains a separate legacy path.
pub(crate) fn parse(raw: &Value) -> Option<ChatResult<Message>> {
    if !raw.get("chat").is_some_and(Value::is_object) && raw.get("chat_id").is_none() {
        return None;
    }
    Some(parse_wire(raw))
}

fn parse_wire(raw: &Value) -> ChatResult<Message> {
    let (message, chat, sender, is_me, sent, edited) = if raw["chat"].is_object() {
        let direction = raw["direction"]
            .as_str()
            .filter(|d| matches!(*d, "inbound" | "outbound"))
            .ok_or_else(invalid)?;
        (
            raw,
            required(&raw["chat"]["id"])?,
            &raw["sender_handle"],
            direction == "outbound" || raw["sender_handle"]["is_me"] == true,
            raw["sent_at"].as_str(),
            false,
        )
    } else if raw["message"].is_object() {
        (
            &raw["message"],
            required(&raw["chat_id"])?,
            &raw["message"]["from_handle"],
            true,
            raw["message"]["sent_at"]
                .as_str()
                .or(raw["message"]["created_at"].as_str()),
            false,
        )
    } else {
        (
            raw,
            required(&raw["chat_id"])?,
            &raw["from_handle"],
            raw["is_from_me"] == true || raw["from_handle"]["is_me"] == true,
            raw["sent_at"].as_str().or(raw["created_at"].as_str()),
            raw["updated_at"].is_string() && raw["updated_at"] != raw["created_at"],
        )
    };
    if chat.contains(':') {
        return Err(invalid());
    }
    let parts = message["parts"].as_array().ok_or_else(invalid)?;
    let mut text = parts
        .iter()
        .filter(|part| matches!(part["type"].as_str(), Some("text" | "link")))
        .filter_map(|part| part["value"].as_str())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let attachments = parts
        .iter()
        .filter(|part| part["type"] == "media")
        .map(|part| {
            let mime = part["mime_type"]
                .as_str()
                .unwrap_or("application/octet-stream");
            let kind = if mime.starts_with("image/") {
                AttachmentType::Image
            } else if mime.starts_with("video/") {
                AttachmentType::Video
            } else if mime.starts_with("audio/") {
                AttachmentType::Audio
            } else {
                AttachmentType::File
            };
            let name = part["filename"].as_str().map(str::to_owned);
            let label = name.as_deref().unwrap_or(mime);
            let kind_label = match kind {
                AttachmentType::Image => "image",
                AttachmentType::Video => "video",
                AttachmentType::Audio => "audio",
                AttachmentType::File => "file",
            };
            text.push(format!("[{kind_label} attachment: {label}]"));
            Attachment {
                kind,
                name,
                mime_type: Some(mime.into()),
                size: part["size_bytes"].as_u64(),
                url: part["url"]
                    .as_str()
                    .filter(|value| {
                        url::Url::parse(value).is_ok_and(|url| {
                            url.scheme() == "https"
                                && url.host_str().is_some()
                                && url.username().is_empty()
                                && url.password().is_none()
                        })
                    })
                    .map(str::to_owned),
            }
        })
        .collect();
    let sender_id = sender["id"]
        .as_str()
        .or(sender["handle"].as_str())
        .filter(|id| !id.is_empty());
    if sender_id.is_none() && !is_me {
        return Err(invalid());
    }
    let sender_id = sender_id.unwrap_or("unknown");
    let name = sender["handle"].as_str().unwrap_or(sender_id);
    let text = text.join("\n").trim().to_owned();
    Ok(Message {
        id: required(&message["id"])?.into(),
        thread_id: format!("linq:{chat}"),
        author: Author {
            user_id: sender_id.into(),
            user_name: name.into(),
            full_name: name.into(),
            is_bot: IsBot::Known(is_me),
            is_me,
            ..Default::default()
        },
        formatted: parse_markdown(text.clone()),
        text,
        attachments,
        metadata: MessageMetadata {
            date_sent: sent
                .and_then(|date| DateTime::parse_from_rfc3339(date).ok())
                .map(|date| date.with_timezone(&Utc))
                .unwrap_or_else(Utc::now),
            edited,
        },
        raw: raw.clone(),
        ..Default::default()
    })
}
