//! Spectrum message normalization from the integrity-verified Photon adapter 3.2.0.
use adam_chat_adapter::{
    Attachment, AttachmentType, Author, ChatAdapterError, ChatResult, Message, MessageMetadata,
    parse_markdown,
};
use chrono::{DateTime, Utc};
use serde_json::Value;

fn invalid() -> ChatAdapterError {
    ChatAdapterError::Other("Invalid Photon message payload.".into())
}
fn id(value: &Value) -> ChatResult<&str> {
    value
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 512 && !id.chars().any(char::is_control))
        .ok_or_else(invalid)
}

pub(crate) fn parse(message: &Value, space: &Value) -> ChatResult<Message> {
    let chat = id(&space["id"])?;
    if chat.contains('~') {
        return Err(invalid());
    }
    let phone = space["phone"]
        .as_str()
        .or_else(|| message["space"]["phone"].as_str());
    if phone.is_some_and(|phone| phone.contains('~') || phone.chars().any(char::is_control)) {
        return Err(invalid());
    }
    let direction = message["direction"]
        .as_str()
        .filter(|d| matches!(*d, "inbound" | "outbound"))
        .ok_or_else(invalid)?;
    let sender = id(&message["sender"]["id"])?;
    let content = message
        .get("content")
        .filter(|c| c.is_object())
        .ok_or_else(invalid)?;
    let mut text = Vec::new();
    let mut attachments = Vec::new();
    extract(content, 0, &mut text, &mut attachments);
    let text = text
        .into_iter()
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    Ok(Message {
        id: id(&message["id"])?.into(),
        thread_id: format!(
            "imessage:{chat}{}",
            phone
                .filter(|phone| !phone.is_empty())
                .map(|phone| format!("~{phone}"))
                .unwrap_or_default()
        ),
        author: Author {
            user_id: sender.into(),
            user_name: sender.into(),
            full_name: sender.into(),
            is_me: direction == "outbound",
            ..Default::default()
        },
        formatted: parse_markdown(text.clone()),
        text,
        attachments,
        is_mention: Some(chat.contains(";-;")),
        reply_to: None,
        metadata: MessageMetadata {
            date_sent: message["timestamp"]
                .as_str()
                .and_then(|date| DateTime::parse_from_rfc3339(date).ok())
                .map(|date| date.with_timezone(&Utc))
                .unwrap_or_else(Utc::now),
            edited: false,
        },
        raw: message.clone(),
    })
}

fn extract(content: &Value, depth: usize, text: &mut Vec<String>, files: &mut Vec<Attachment>) {
    if depth >= 32 {
        return;
    }
    match content["type"].as_str() {
        Some("text") => {
            if let Some(value) = content["text"].as_str() {
                text.push(value.into())
            }
        }
        Some("richlink") => {
            if let Some(value) = content["url"].as_str() {
                text.push(value.into())
            }
        }
        Some("poll") => {
            if let Some(value) = content["title"].as_str() {
                text.push(value.into())
            }
        }
        Some("reply") => extract(&content["content"], depth + 1, text, files),
        Some("group") => {
            if let Some(items) = content["items"].as_array() {
                for item in items {
                    extract(&item["content"], depth + 1, text, files)
                }
            }
        }
        Some("attachment" | "voice") => {
            let mime = content["mimeType"].as_str();
            let kind = match mime {
                Some(mime) if mime.starts_with("image/") => AttachmentType::Image,
                Some(mime) if mime.starts_with("audio/") => AttachmentType::Audio,
                Some(mime) if mime.starts_with("video/") => AttachmentType::Video,
                _ => AttachmentType::File,
            };
            files.push(Attachment {
                kind,
                name: content["name"]
                    .as_str()
                    .map(str::to_owned)
                    .or_else(|| (content["type"] == "voice").then(|| "voice".into())),
                mime_type: mime.map(str::to_owned),
                size: content["size"].as_u64(),
                url: None,
            });
        }
        _ => {}
    }
}
