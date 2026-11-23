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
    /// Decoded inline byte length, including strings restored from the durable JSON queue.
    pub fn byte_length(&self) -> Option<u64> {
        match self {
            FileData::Bytes(bytes) => Some(bytes.len() as u64),
            FileData::Text(text) => inline_string_length(text),
            FileData::Url(url) if url.scheme() == "data" => inline_string_length(url.as_str()),
            FileData::Tagged(TaggedFileData::Data { data }) => data.byte_length(),
            FileData::Tagged(TaggedFileData::Text { text }) => Some(text.len() as u64),
            FileData::Tagged(TaggedFileData::Url { url }) if url.starts_with("data:") => {
                inline_string_length(url)
            }
            _ => None,
        }
    }
}

fn inline_string_length(text: &str) -> Option<u64> {
    let body = if let Some(data) = text.strip_prefix("data:") {
        let (header, body) = data.split_once(',')?;
        if !header.ends_with(";base64") {
            let mut index = 0;
            let mut size = 0;
            let bytes = body.as_bytes();
            while index < bytes.len() {
                let encoded = bytes[index] == b'%'
                    && bytes.get(index + 1).is_some_and(u8::is_ascii_hexdigit)
                    && bytes.get(index + 2).is_some_and(u8::is_ascii_hexdigit);
                index += if encoded { 3 } else { 1 };
                size += 1;
            }
            return Some(size);
        }
        body
    } else {
        text
    };
    // Count through the decoder without allocating another copy of an inline payload.
    for engine in [
        &base64::engine::general_purpose::STANDARD,
        &base64::engine::general_purpose::STANDARD_NO_PAD,
    ] {
        let mut reader = base64::read::DecoderReader::new(body.trim().as_bytes(), engine);
        if let Ok(size) = std::io::copy(&mut reader, &mut std::io::sink()) {
            return Some(size);
        }
    }
    None
}
