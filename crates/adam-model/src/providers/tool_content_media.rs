//! Bounded provider-utils media resolution for multipart Chat inputs.
use crate::{ModelError, ModelResult};
use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};

pub(super) fn unsupported(detail: &str) -> ModelError {
    ModelError::config(format!("Unsupported multipart Chat content: {detail}."))
}

/// The pinned utility maps base64url and uses WHATWG atob's forgiving padding/bits.
pub(super) fn decode(encoded: &str) -> ModelResult<Vec<u8>> {
    let normalized: String = encoded
        .chars()
        .filter(|c| !matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{c}'))
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    if normalized.contains('=') && !normalized.len().is_multiple_of(4) {
        return Err(unsupported("invalid base64 text padding"));
    }
    let engine = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    );
    engine
        .decode(normalized)
        .map_err(|_| unsupported("invalid base64 text data"))
}

fn prefix(encoded: &str, bytes: usize) -> ModelResult<Vec<u8>> {
    let chars = bytes.div_ceil(3) * 4;
    let prefix: String = encoded.chars().take(chars).collect();
    let mut decoded = decode(&prefix)?;
    decoded.truncate(bytes);
    Ok(decoded)
}

pub(super) fn full_type<'a>(
    media: &'a str,
    inline: Option<&str>,
) -> ModelResult<std::borrow::Cow<'a, str>> {
    if media
        .split_once('/')
        .is_some_and(|(_, sub)| !sub.is_empty() && sub != "*")
    {
        return Ok(media.into());
    }
    let encoded = inline.ok_or_else(|| unsupported("incomplete URL media type"))?;
    let initial = prefix(encoded, 18)?;
    let bytes = if initial.len() > 10 && initial.starts_with(b"ID3") {
        let size = initial[6..10]
            .iter()
            .fold(0usize, |size, byte| (size << 7) | usize::from(byte & 0x7f));
        let expanded = prefix(encoded, 128 * 1024 + 12)?;
        expanded.get(size + 10..).unwrap_or_default().to_vec()
    } else {
        initial
    };
    let top = media.split('/').next().unwrap_or_default();
    let detected = match top {
        "image" => super::mistral::media::detect_image(&bytes),
        "application" => bytes.starts_with(b"%PDF").then_some("application/pdf"),
        "audio" => audio(&bytes),
        "video" => video(&bytes),
        _ => None,
    };
    detected
        .map(Into::into)
        .ok_or_else(|| unsupported("unrecognized incomplete media type"))
}

fn audio(bytes: &[u8]) -> Option<&'static str> {
    match bytes.get(..2) {
        Some([0xff, 0xf0 | 0xf1 | 0xf8 | 0xf9]) => return Some("audio/aac"),
        Some([0xff, 0xfb | 0xfa | 0xf3 | 0xf2 | 0xe3 | 0xe2]) => return Some("audio/mpeg"),
        _ => {}
    }
    if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE") {
        return Some("audio/wav");
    }
    for (prefix, media) in [
        (b"OggS".as_slice(), "audio/ogg"),
        (b"fLaC".as_slice(), "audio/flac"),
        (b"\x40\x15\0\0".as_slice(), "audio/aac"),
        (b"\x1a\x45\xdf\xa3".as_slice(), "audio/webm"),
    ] {
        if bytes.starts_with(prefix) {
            return Some(media);
        }
    }
    mp4(bytes).then_some("audio/mp4")
}

fn mp4(bytes: &[u8]) -> bool {
    bytes.starts_with(b"\0\0\0") && bytes.get(4..8) == Some(b"ftyp")
}
fn video(bytes: &[u8]) -> Option<&'static str> {
    // Ordering intentionally matches the pinned table (MP4 precedes QuickTime).
    if mp4(bytes) {
        Some("video/mp4")
    } else if bytes.starts_with(b"\x1a\x45\xdf\xa3") {
        Some("video/webm")
    } else if bytes.starts_with(b"RIFF") {
        Some("video/x-msvideo")
    } else {
        None
    }
}

pub(super) fn text(encoded: &str) -> ModelResult<String> {
    let bytes = decode(encoded)?;
    let bytes = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&bytes);
    Ok(String::from_utf8_lossy(bytes).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;
    #[test]
    fn pinned_signature_tables_and_bounded_id3_detection() {
        let cases: &[(&str, &[u8], &str)] = &[
            ("audio", &[0xff, 0xf0], "audio/aac"),
            ("audio", &[0xff, 0xf1], "audio/aac"),
            ("audio", &[0xff, 0xf8], "audio/aac"),
            ("audio", &[0xff, 0xf9], "audio/aac"),
            ("audio", &[0xff, 0xfa], "audio/mpeg"),
            ("audio", &[0xff, 0xfb], "audio/mpeg"),
            ("audio", &[0xff, 0xf2], "audio/mpeg"),
            ("audio", &[0xff, 0xf3], "audio/mpeg"),
            ("audio", &[0xff, 0xe2], "audio/mpeg"),
            ("audio", &[0xff, 0xe3], "audio/mpeg"),
            ("audio", b"RIFF\0\0\0\0WAVE", "audio/wav"),
            ("audio", b"OggS", "audio/ogg"),
            ("audio", b"fLaC", "audio/flac"),
            ("audio", b"\x40\x15\0\0", "audio/aac"),
            ("audio", b"\x1a\x45\xdf\xa3", "audio/webm"),
            ("audio", b"\0\0\0\x18ftyp", "audio/mp4"),
            ("video", b"\0\0\0\x18ftyp", "video/mp4"),
            ("video", b"\0\0\0\x14ftypqt", "video/mp4"),
            ("video", b"\x1a\x45\xdf\xa3", "video/webm"),
            ("video", b"RIFF", "video/x-msvideo"),
            ("image", b"GIF87a", "image/gif"),
            ("image", b"GIF89a", "image/gif"),
            ("image", b"\x89PNG", "image/png"),
            ("image", b"\xff\xd8", "image/jpeg"),
            ("image", b"RIFF\0\0\0\0WEBP", "image/webp"),
            ("image", b"BM\0\0\0\0\0\0\0\0", "image/bmp"),
            ("image", b"II*\0", "image/tiff"),
            ("image", b"MM\0*", "image/tiff"),
            ("image", b"\0\0\0\x18ftypavif", "image/avif"),
            ("image", b"\0\0\0\x18ftypheic", "image/heic"),
            ("application", b"%PDF", "application/pdf"),
        ];
        for (media, bytes, expected) in cases {
            assert_eq!(
                full_type(media, Some(&STANDARD.encode(bytes))).unwrap(),
                *expected
            );
        }
        for (top, bytes) in [
            ("video", b"invalid".as_slice()),
            ("audio", b"RIFF".as_slice()),
            ("image", b"BM".as_slice()),
            ("text", b"text".as_slice()),
        ] {
            assert!(full_type(top, Some(&STANDARD.encode(bytes))).is_err());
        }
        let mut tagged = b"ID3\x04\0\0\0\0\0\x04xxxx\xff\xfb".to_vec();
        assert_eq!(
            full_type("audio", Some(&STANDARD.encode(&tagged))).unwrap(),
            "audio/mpeg"
        );
        tagged[6..10].copy_from_slice(&[0x7f, 0x7f, 0x7f, 0x7f]);
        assert!(full_type("audio", Some(&STANDARD.encode(tagged))).is_err());
        assert!(full_type("image", Some("@@")).is_err());
    }
}
