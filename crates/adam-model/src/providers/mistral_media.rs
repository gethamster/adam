//! Native Chat file formatting and bounded signature resolution from frozen provider-utils.
use super::super::convert::{FileSource, file_source};
use crate::{ModelError, ModelResult};
use adam_protocol::{FileData, JsonValue, TaggedFileData};
use base64::Engine;
use serde_json::json;

fn unsupported() -> ModelError {
    ModelError::config(
        "Mistral Chat requires materialized image/PDF data or HTTP(S) URLs with a resolvable media type.",
    )
}
pub(super) fn part(data: &FileData, media_type: &str) -> ModelResult<JsonValue> {
    reject_opaque(data)?;
    let source = file_source(data).ok_or_else(unsupported)?;
    let top = media_type.split('/').next().unwrap_or_default();
    let (kind, url) = match source {
        FileSource::Url(url) => {
            if !url::Url::parse(&url).is_ok_and(|u| matches!(u.scheme(), "http" | "https")) {
                return Err(unsupported());
            }
            let kind = if top == "image" {
                "image_url"
            } else if media_type == "application/pdf" {
                "document_url"
            } else {
                return Err(unsupported());
            };
            (kind, url)
        }
        FileSource::Base64(encoded) => {
            let full = media_type
                .split_once('/')
                .filter(|(_, sub)| !sub.is_empty() && *sub != "*")
                .map(|_| media_type);
            let detected = match full {
                Some(full) => full,
                None => detect(&encoded, top).ok_or_else(unsupported)?,
            };
            let kind = if top == "image" {
                "image_url"
            } else if detected == "application/pdf" {
                "document_url"
            } else {
                return Err(unsupported());
            };
            (kind, format!("data:{detected};base64,{encoded}"))
        }
    };
    Ok(json!({"type":kind,kind:url}))
}
fn reject_opaque(data: &FileData) -> ModelResult<()> {
    match data {
        FileData::Tagged(TaggedFileData::Reference { .. } | TaggedFileData::Text { .. }) => {
            Err(unsupported())
        }
        FileData::Tagged(TaggedFileData::Data { data }) => reject_opaque(data),
        _ => Ok(()),
    }
}
fn prefix(encoded: &str, bytes: usize) -> Option<Vec<u8>> {
    let chars = bytes.div_ceil(3) * 4;
    let mut encoded = encoded
        .chars()
        .take(chars)
        .filter(|c| !c.is_ascii_whitespace())
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect::<String>();
    while !encoded.len().is_multiple_of(4) {
        encoded.push('=');
    }
    let mut decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    decoded.truncate(bytes);
    Some(decoded)
}
fn detect(encoded: &str, top: &str) -> Option<&'static str> {
    let initial = prefix(encoded, 18)?;
    // The upstream shared detector skips bounded ID3 headers before checking its tables.
    let bytes = if initial.len() > 10 && initial.starts_with(b"ID3") {
        let size = initial[6..10]
            .iter()
            .fold(0usize, |size, byte| (size << 7) | usize::from(byte & 0x7f));
        let expanded = prefix(encoded, 128 * 1024 + 12)?;
        expanded.get(size + 10..)?.to_vec()
    } else {
        initial
    };
    match top {
        "application" => bytes.starts_with(b"%PDF").then_some("application/pdf"),
        "image" => {
            for (signature, mime) in [
                (b"GIF87a".as_slice(), "image/gif"),
                (b"GIF89a".as_slice(), "image/gif"),
                (b"\x89PNG".as_slice(), "image/png"),
                (b"\xff\xd8".as_slice(), "image/jpeg"),
                (b"II*\0".as_slice(), "image/tiff"),
                (b"MM\0*".as_slice(), "image/tiff"),
            ] {
                if bytes.starts_with(signature) {
                    return Some(mime);
                }
            }
            if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
                return Some("image/webp");
            }
            if bytes.starts_with(b"BM") && bytes.get(6..10) == Some(b"\0\0\0\0") {
                return Some("image/bmp");
            }
            if bytes.starts_with(b"\0\0\0") {
                match bytes.get(4..12) {
                    Some(b"ftypavif") => return Some("image/avif"),
                    Some(b"ftypheic") => return Some("image/heic"),
                    _ => {}
                }
            }
            None
        }
        _ => None,
    }
}
