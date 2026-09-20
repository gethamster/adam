//! `Message`, `Author`, `Attachment` and friends — the provider-neutral inbound message shape
//! every `ChatAdapter::parse_message` produces (`chat`'s `Message`, used throughout
//! `chatSdkChannel.ts` and `chatSdkChannel.test.ts`).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// Who sent a message (`chat`'s `Author`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Author {
    pub user_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_name: Option<String>,
    #[serde(default)]
    pub is_bot: bool,
    #[serde(default)]
    pub is_me: bool,
}

/// Kind of an inbound attachment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttachmentType {
    File,
    Image,
    Video,
    Audio,
}

/// One inbound attachment (`chat`'s `Attachment`). `url` is absent for providers that only
/// deliver attachment bytes out of band; [`crate::message::messageToUserContent`]-equivalent
/// code (`messageToUserContent` in `adam-channel-chat`) skips attachments without one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Attachment {
    #[serde(rename = "type")]
    pub kind: AttachmentType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// When a message was sent, and whether it has since been edited (`chat`'s `MessageMetadata`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MessageMetadata {
    pub date_sent: DateTime<Utc>,
    #[serde(default)]
    pub edited: bool,
}

impl Default for MessageMetadata {
    fn default() -> Self {
        Self {
            date_sent: DateTime::<Utc>::UNIX_EPOCH,
            edited: false,
        }
    }
}

/// Pre-rendered content a provider's own formatting system produced. eve only ever calls
/// [`ChatAdapter::render_formatted`](crate::adapter::ChatAdapter::render_formatted) with the
/// value this wraps; adam keeps the provider's markdown source rather than an mdast tree, since
/// nothing downstream parses it structurally.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FormattedContent(pub String);

/// `chat`'s `parseMarkdown`: builds [`FormattedContent`] from a markdown string.
pub fn parse_markdown(markdown: impl Into<String>) -> FormattedContent {
    FormattedContent(markdown.into())
}

/// One inbound message, normalized by the adapter that received it (`chat`'s `Message`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub thread_id: String,
    pub author: Author,
    pub text: String,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub formatted: FormattedContent,
    #[serde(default)]
    pub metadata: MessageMetadata,
    /// Whether this message explicitly addresses the bot (`@mention`, a fresh inbound thread on
    /// mention-only surfaces, …). Drives `Chat::process_message`'s new-mention vs
    /// subscribed-message dispatch.
    #[serde(default)]
    pub is_mention: bool,
    /// The provider's original payload, kept for adapter-specific follow-up calls.
    #[serde(default)]
    pub raw: JsonValue,
}

impl Message {
    /// `Message.fromJSON`.
    pub fn from_json(value: JsonValue) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }

    /// `message.toJSON()` (`Message` serializes to itself; kept for symmetry with
    /// `SerializedThread`'s explicit `to_json`).
    pub fn to_json(&self) -> JsonValue {
        serde_json::to_value(self).unwrap_or(JsonValue::Null)
    }
}
