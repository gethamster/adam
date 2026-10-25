//! Source-ordered, bounded upload MIME inference and inline base64 conversion.
use super::UploadData;
use crate::{ModelError, ModelResult};
use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};

pub(crate) fn decode(value: &str) -> ModelResult<Vec<u8>> {
    let normalized: String = value
        .chars()
        .filter(|c| !matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{c}'))
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    if normalized.contains('=') && !normalized.len().is_multiple_of(4) {
        return Err(ModelError::config("Invalid base64 file upload data."));
    }
    GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    )
    .decode(normalized)
    .map_err(|_| ModelError::config("Invalid base64 file upload data."))
}

fn prefix(data: &UploadData, limit: usize) -> ModelResult<Vec<u8>> {
    match data {
        UploadData::Bytes(bytes) => Ok(bytes[..bytes.len().min(limit)].to_vec()),
        UploadData::Base64(value) => {
            let encoded: String = value.chars().take(limit.div_ceil(3) * 4).collect();
            let mut bytes = decode(&encoded)?;
            bytes.truncate(limit);
            Ok(bytes)
        }
        _ => unreachable!("only inline bytes are sniffed"),
    }
}

// -1 denotes a variable byte. Generic detection keeps image/PDF/audio/video
// source order: MP4 is video, while EBML matches audio/webm first.
const SIGNATURES: &[(&str, &[i16])] = &[
    ("image/gif", &[71, 73, 70, 56, 55, 97]),
    ("image/gif", &[71, 73, 70, 56, 57, 97]),
    ("image/png", &[137, 80, 78, 71]),
    ("image/jpeg", &[255, 216]),
    (
        "image/webp",
        &[82, 73, 70, 70, -1, -1, -1, -1, 87, 69, 66, 80],
    ),
    ("image/bmp", &[66, 77, -1, -1, -1, -1, 0, 0, 0, 0]),
    ("image/tiff", &[73, 73, 42, 0]),
    ("image/tiff", &[77, 77, 0, 42]),
    (
        "image/avif",
        &[0, 0, 0, -1, 102, 116, 121, 112, 97, 118, 105, 102],
    ),
    (
        "image/heic",
        &[0, 0, 0, -1, 102, 116, 121, 112, 104, 101, 105, 99],
    ),
    ("application/pdf", &[37, 80, 68, 70]),
    ("audio/aac", &[255, 240]),
    ("audio/aac", &[255, 241]),
    ("audio/aac", &[255, 248]),
    ("audio/aac", &[255, 249]),
    ("audio/mpeg", &[255, 251]),
    ("audio/mpeg", &[255, 250]),
    ("audio/mpeg", &[255, 243]),
    ("audio/mpeg", &[255, 242]),
    ("audio/mpeg", &[255, 227]),
    ("audio/mpeg", &[255, 226]),
    (
        "audio/wav",
        &[82, 73, 70, 70, -1, -1, -1, -1, 87, 65, 86, 69],
    ),
    ("audio/ogg", &[79, 103, 103, 83]),
    ("audio/flac", &[102, 76, 97, 67]),
    ("audio/aac", &[64, 21, 0, 0]),
    ("audio/webm", &[26, 69, 223, 163]),
    ("video/mp4", &[0, 0, 0, -1, 102, 116, 121, 112]),
    ("video/webm", &[26, 69, 223, 163]),
    (
        "video/quicktime",
        &[0, 0, 0, 20, 102, 116, 121, 112, 113, 116],
    ),
    ("video/x-msvideo", &[82, 73, 70, 70]),
];

fn detect(data: &UploadData) -> ModelResult<Option<&'static str>> {
    let mut bytes = prefix(data, 18)?;
    if bytes.len() > 10 && bytes.starts_with(b"ID3") {
        let size = bytes[6..10]
            .iter()
            .fold(0usize, |size, byte| (size << 7) | usize::from(byte & 0x7f));
        let expanded = prefix(data, 128 * 1024 + 12)?;
        bytes = expanded.get(size + 10..).unwrap_or_default().to_vec();
    }
    Ok(SIGNATURES.iter().find_map(|(media, pattern)| {
        (bytes.len() >= pattern.len()
            && pattern
                .iter()
                .zip(&bytes)
                .all(|(expected, actual)| *expected < 0 || *expected == i16::from(*actual)))
        .then_some(*media)
    }))
}

pub(super) fn infer(data: &UploadData) -> ModelResult<&'static str> {
    match data {
        UploadData::Text(_) => Ok("text/plain"),
        UploadData::Stream(_) => Ok("application/octet-stream"),
        _ => {
            if let Some(media) = detect(data)? {
                return Ok(media);
            }
            // The source inspects at most 512 bytes and accepts high bytes/DEL.
            // A small extra base64 group keeps the same decoded prefix boundary.
            let bytes = match data {
                UploadData::Base64(value) => {
                    let encoded: String =
                        value.chars().take((512usize + 4).div_ceil(3) * 4).collect();
                    decode(&encoded)?
                }
                UploadData::Bytes(bytes) => bytes[..bytes.len().min(512)].to_vec(),
                _ => unreachable!(),
            };
            let likely_text = !bytes.is_empty()
                && bytes
                    .iter()
                    .take(512)
                    .all(|byte| *byte != 0 && (*byte >= 32 || matches!(byte, 9 | 10 | 13)));
            Ok(if likely_text {
                "text/plain"
            } else {
                "application/octet-stream"
            })
        }
    }
}
