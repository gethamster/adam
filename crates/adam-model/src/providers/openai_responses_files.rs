//! Responses user-file projection. Provider identity is explicit, never inferred from options.
use std::ops::Range;

use adam_protocol::{FileData, JsonValue, TaggedFileData, UserContentPart};
use base64::Engine;
use serde_json::json;

use super::convert::{FileSource, file_source};
use crate::{ModelError, ModelRequest, ModelResult};

#[derive(Clone, Copy, Default)]
pub(super) enum FilePolicy {
    #[default]
    OpenAi,
    Azure,
}
impl FilePolicy {
    fn namespace(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Azure => "azure",
        }
    }
    fn prefix(self) -> &'static str {
        match self {
            Self::OpenAi => "file-",
            Self::Azure => "assistant-",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Files {
    policy: FilePolicy,
    unsupported: bool,
}
impl Files {
    pub(super) fn new(policy: FilePolicy, request: &ModelRequest) -> ModelResult<Self> {
        let unsupported = match request
            .provider_namespace("openai")
            .and_then(|value| value.get("passThroughUnsupportedFiles"))
        {
            None => false,
            Some(JsonValue::Bool(value)) => *value,
            _ => {
                return Err(ModelError::config(
                    "Invalid Responses passThroughUnsupportedFiles option.",
                ));
            }
        };
        Ok(Self {
            policy,
            unsupported,
        })
    }

    pub(super) fn part(self, part: &UserContentPart, index: usize) -> ModelResult<JsonValue> {
        let (mut projected, options) = match part {
            UserContentPart::Text {
                text,
                provider_options,
            } => (
                json!({"type":"input_text","text":text}),
                provider_options.as_ref(),
            ),
            UserContentPart::Image {
                image,
                media_type,
                provider_options,
            } => (
                self.file(
                    image,
                    media_type.as_deref().unwrap_or("image/png"),
                    None,
                    index,
                )?,
                provider_options.as_ref(),
            ),
            UserContentPart::File {
                data,
                media_type,
                filename,
                provider_options,
            } => (
                self.file(data, media_type, filename.as_deref(), index)?,
                provider_options.as_ref(),
            ),
        };
        // Azure already projects only its selected part namespace into this private copy.
        let options = options.and_then(|options| options.get("openai"));
        if projected["type"] == "input_image"
            && let Some(detail) = options.and_then(|options| options.get("imageDetail"))
        {
            projected["detail"] = detail.clone();
        }
        if let Some(cache) = options
            .and_then(|options| options.get("promptCacheBreakpoint"))
            .filter(|value| !value.is_null())
        {
            projected["prompt_cache_breakpoint"] = cache.clone();
        }
        Ok(projected)
    }

    fn file(
        self,
        mut data: &FileData,
        media_type: &str,
        filename: Option<&str>,
        index: usize,
    ) -> ModelResult<JsonValue> {
        while let FileData::Tagged(TaggedFileData::Data { data: inner }) = data {
            data = inner;
        }
        let image = media_type.split('/').next() == Some("image");
        if let FileData::Tagged(TaggedFileData::Reference { reference }) = data {
            let id = reference
                .as_object()
                .and_then(|mapping| mapping.get(self.policy.namespace()))
                .and_then(JsonValue::as_str)
                .ok_or_else(|| {
                    ModelError::config("Responses file reference is unavailable for this provider.")
                })?;
            return Ok(json!({"type":if image {"input_image"}else{"input_file"},"file_id":id}));
        }
        if matches!(data, FileData::Tagged(TaggedFileData::Text { .. })) {
            return Err(ModelError::config(
                "Responses does not support text file parts.",
            ));
        }
        match file_source(data).ok_or_else(unsupported_media)? {
            FileSource::Url(url) => Ok(if image {
                json!({"type":"input_image","image_url":url})
            } else {
                json!({"type":"input_file","file_url":url})
            }),
            FileSource::Base64(encoded) => {
                self.inline(&encoded, media_type, filename, index, image)
            }
        }
    }

    fn inline(
        self,
        encoded: &str,
        media_type: &str,
        filename: Option<&str>,
        index: usize,
        image: bool,
    ) -> ModelResult<JsonValue> {
        if image && encoded.starts_with(self.policy.prefix()) {
            return Ok(json!({"type":"input_image","file_id":encoded}));
        }
        let full = full_media_type(encoded, media_type)?;
        if image {
            return Ok(
                json!({"type":"input_image","image_url":format!("data:{full};base64,{encoded}")}),
            );
        }
        if full != "application/pdf" && !self.unsupported {
            return Err(ModelError::config(
                "Responses inline file media type is unsupported without passThroughUnsupportedFiles.",
            ));
        }
        if encoded.starts_with(self.policy.prefix()) {
            return Ok(json!({"type":"input_file","file_id":encoded}));
        }
        let filename = filename.map(str::to_owned).unwrap_or_else(|| {
            format!(
                "part-{index}{}",
                if full == "application/pdf" {
                    ".pdf"
                } else {
                    ""
                }
            )
        });
        Ok(
            json!({"type":"input_file","filename":filename,"file_data":format!("data:{full};base64,{encoded}")}),
        )
    }
}

fn unsupported_media() -> ModelError {
    ModelError::config("Responses file media type must include a detectable subtype.")
}

fn full_media_type<'a>(encoded: &str, declared: &'a str) -> ModelResult<&'a str> {
    if declared
        .split_once('/')
        .is_some_and(|(_, subtype)| !subtype.is_empty() && subtype != "*")
    {
        return Ok(declared);
    }
    detect(encoded, declared.split('/').next().unwrap_or_default()).ok_or_else(unsupported_media)
}

fn prefix(encoded: &str, max_bytes: usize) -> Option<Vec<u8>> {
    let mut encoded = encoded
        .chars()
        .take(max_bytes.div_ceil(3) * 4)
        .filter(|byte| !byte.is_ascii_whitespace())
        .map(|byte| match byte {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect::<String>();
    // atob permits omitted padding, but never repairs malformed existing padding.
    if encoded.contains('=') && !encoded.len().is_multiple_of(4) {
        return None;
    }
    while !encoded.len().is_multiple_of(4) {
        encoded.push('=');
    }
    // JavaScript atob accepts nonzero unused trailing bits; sniffing must agree.
    let decoder = base64::engine::general_purpose::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::general_purpose::GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true),
    );
    let mut bytes = decoder.decode(encoded).ok()?;
    bytes.truncate(max_bytes);
    Some(bytes)
}

type Signature = (&'static str, &'static [u8], Range<usize>);
const IMAGE: &[Signature] = &[
    ("image/gif", b"GIF87a", 0..0),
    ("image/gif", b"GIF89a", 0..0),
    ("image/png", b"\x89PNG", 0..0),
    ("image/jpeg", b"\xff\xd8", 0..0),
    ("image/webp", b"RIFF\0\0\0\0WEBP", 4..8),
    ("image/bmp", b"BM\0\0\0\0\0\0\0\0", 2..6),
    ("image/tiff", b"II*\0", 0..0),
    ("image/tiff", b"MM\0*", 0..0),
    ("image/avif", b"\0\0\0\0ftypavif", 3..4),
    ("image/heic", b"\0\0\0\0ftypheic", 3..4),
];
const APPLICATION: &[Signature] = &[("application/pdf", b"%PDF", 0..0)];
const AUDIO: &[Signature] = &[
    ("audio/aac", b"\xff\xf0", 0..0),
    ("audio/aac", b"\xff\xf1", 0..0),
    ("audio/aac", b"\xff\xf8", 0..0),
    ("audio/aac", b"\xff\xf9", 0..0),
    ("audio/mpeg", b"\xff\xfb", 0..0),
    ("audio/mpeg", b"\xff\xfa", 0..0),
    ("audio/mpeg", b"\xff\xf3", 0..0),
    ("audio/mpeg", b"\xff\xf2", 0..0),
    ("audio/mpeg", b"\xff\xe3", 0..0),
    ("audio/mpeg", b"\xff\xe2", 0..0),
    ("audio/wav", b"RIFF\0\0\0\0WAVE", 4..8),
    ("audio/ogg", b"OggS", 0..0),
    ("audio/flac", b"fLaC", 0..0),
    ("audio/aac", b"\x40\x15\0\0", 0..0),
    ("audio/webm", b"\x1a\x45\xdf\xa3", 0..0),
    ("audio/mp4", b"\0\0\0\0ftyp", 3..4),
];
const VIDEO: &[Signature] = &[
    ("video/mp4", b"\0\0\0\0ftyp", 3..4),
    ("video/webm", b"\x1a\x45\xdf\xa3", 0..0),
    ("video/quicktime", b"\0\0\0\x14ftypqt", 0..0),
    ("video/x-msvideo", b"RIFF", 0..0),
];

fn detect(encoded: &str, top: &str) -> Option<&'static str> {
    let initial = prefix(encoded, 18)?;
    // Match the pinned bounded ID3 scan without decoding the entire attachment.
    let bytes = if initial.len() > 10 && initial.starts_with(b"ID3") {
        let size = initial[6..10]
            .iter()
            .fold(0usize, |size, byte| (size << 7) | usize::from(byte & 0x7f));
        prefix(encoded, 128 * 1024 + 12)?.get(size + 10..)?.to_vec()
    } else {
        initial
    };
    let signatures = match top {
        "image" => IMAGE,
        "application" => APPLICATION,
        "audio" => AUDIO,
        "video" => VIDEO,
        _ => return None,
    };
    signatures.iter().find_map(|(media, signature, wildcards)| {
        (bytes.len() >= signature.len()
            && signature
                .iter()
                .enumerate()
                .all(|(index, byte)| wildcards.contains(&index) || bytes[index] == *byte))
        .then_some(*media)
    })
}
