//! User message content: a plain string or AI SDK-shaped `UserContent` parts.

use serde::{Deserialize, Serialize};
use url::Url;

use crate::json::JsonObject;

/// `string | UserContent` on the wire.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UserContent {
    Text(String),
    Parts(Vec<UserContentPart>),
}

impl From<String> for UserContent {
    fn from(value: String) -> Self {
        UserContent::Text(value)
    }
}
impl From<&str> for UserContent {
    fn from(value: &str) -> Self {
        UserContent::Text(value.to_string())
    }
}

impl UserContent {
    pub fn text(s: impl Into<String>) -> Self {
        UserContent::Text(s.into())
    }
    pub fn is_empty(&self) -> bool {
        match self {
            UserContent::Text(t) => t.is_empty(),
            UserContent::Parts(p) => p.is_empty(),
        }
    }
}

/// One part of a structured user message (AI SDK `TextPart | ImagePart | FilePart`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum UserContentPart {
    Text {
        text: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    Image {
        image: FileData,
        #[serde(rename = "mediaType", default, skip_serializing_if = "Option::is_none")]
        media_type: Option<String>,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
    File {
        data: FileData,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(rename = "mediaType")]
        media_type: String,
        #[serde(
            rename = "providerOptions",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        provider_options: Option<JsonObject>,
    },
}

/// The `data` / `image` datum of a file-like part.
///
/// On the wire this is a string (base64, a `data:` URL, an `http(s)` URL, or an internal ref) or a
/// tagged object. `Bytes` and `Url` exist for in-process values that eve represents as
/// `Uint8Array` / `URL` instances; they serialize as a base64 string and the URL's href.
#[derive(Clone, Debug, PartialEq)]
pub enum FileData {
    Bytes(Vec<u8>),
    Url(Url),
    Text(String),
    Tagged(TaggedFileData),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum TaggedFileData {
    Data { data: Box<FileData> },
    Reference { reference: serde_json::Value },
    Text { text: String },
    Url { url: String },
}

impl Serialize for FileData {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            FileData::Bytes(bytes) => {
                use base64::Engine;
                s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(bytes))
            }
            FileData::Url(url) => s.serialize_str(url.as_str()),
            FileData::Text(text) => s.serialize_str(text),
            FileData::Tagged(tagged) => tagged.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for FileData {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(d)?;
        match value {
            serde_json::Value::String(s) => Ok(FileData::Text(s)),
            serde_json::Value::Object(_) => TaggedFileData::deserialize(value)
                .map(FileData::Tagged)
                .map_err(serde::de::Error::custom),
            other => Err(serde::de::Error::custom(format!(
                "unsupported file data: {other}"
            ))),
        }
    }
}

impl FileData {
    /// Byte length when the datum is inline bytes (`byteLengthOf`).
    pub fn byte_length(&self) -> Option<u64> {
        match self {
            FileData::Bytes(b) => Some(b.len() as u64),
            _ => None,
        }
    }
}
