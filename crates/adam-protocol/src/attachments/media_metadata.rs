//! Byte-derived media identity and bounds shared by attachment hydration and file reads.

use std::io::Read;

use serde::{Deserialize, Serialize};

pub const INLINE_IMAGE_MAX_BYTES: u64 = 3 * 1024 * 1024;
pub const INLINE_PDF_MAX_BYTES: u64 = 20 * 1024 * 1024;
pub const INLINE_IMAGE_MAX_DIMENSION: u32 = 8_000;
const MAX_OBJECT_STREAM_BYTES: usize = 16 * 1024 * 1024;
const MAX_OBJECT_STREAMS: usize = 10_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaMetadata {
    pub media_type: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pages: Option<u32>,
}

impl MediaMetadata {
    /// Whether the supported provider-facing file representation can inline these bytes.
    pub fn can_inline(&self) -> bool {
        match self.media_type.as_str() {
            "image/png" | "image/jpeg" | "image/gif" | "image/webp" => {
                self.size <= INLINE_IMAGE_MAX_BYTES
                    && self.width.unwrap_or(0) <= INLINE_IMAGE_MAX_DIMENSION
                    && self.height.unwrap_or(0) <= INLINE_IMAGE_MAX_DIMENSION
            }
            "application/pdf" => self.size <= INLINE_PDF_MAX_BYTES,
            _ => false,
        }
    }
}

pub fn has_pdf_header(bytes: &[u8]) -> bool {
    bytes.starts_with(b"%PDF-")
}

pub fn detect_image_media_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else {
        None
    }
}

/// Corrects checkable image/PDF declarations using the final bytes, preserving other labels.
pub fn verify_media_type<'a>(bytes: &[u8], declared: &'a str) -> &'a str {
    let normalized = declared.to_ascii_lowercase();
    if !normalized.starts_with("image/")
        && normalized != "application/pdf"
        && normalized != "application/octet-stream"
    {
        return declared;
    }
    if let Some(detected) = detect_image_media_type(bytes) {
        return detected;
    }
    if has_pdf_header(bytes) {
        return "application/pdf";
    }
    match normalized.as_str() {
        "image/png" | "image/jpeg" | "image/jpg" | "image/gif" | "image/webp"
        | "application/pdf" => "application/octet-stream",
        _ => declared,
    }
}

pub fn read_media_metadata(bytes: &[u8], media_type: &str) -> MediaMetadata {
    let dimensions = media_type
        .starts_with("image/")
        .then(|| image_dimensions(bytes))
        .flatten();
    MediaMetadata {
        media_type: media_type.into(),
        size: bytes.len() as u64,
        width: dimensions.map(|value| value.0),
        height: dimensions.map(|value| value.1),
        pages: (media_type == "application/pdf")
            .then(|| pdf_pages(bytes))
            .flatten(),
    }
}

fn dimensions(width: u32, height: u32) -> Option<(u32, u32)> {
    (width > 0 && height > 0).then_some((width, height))
}
fn be32(bytes: &[u8], start: usize) -> Option<u32> {
    Some(u32::from_be_bytes(
        bytes.get(start..start + 4)?.try_into().ok()?,
    ))
}
fn be16(bytes: &[u8], start: usize) -> Option<u32> {
    Some(u16::from_be_bytes(bytes.get(start..start + 2)?.try_into().ok()?) as u32)
}
fn le16(bytes: &[u8], start: usize) -> Option<u32> {
    Some(u16::from_le_bytes(bytes.get(start..start + 2)?.try_into().ok()?) as u32)
}
fn le24(bytes: &[u8], start: usize) -> Option<u32> {
    let value = bytes.get(start..start + 3)?;
    Some(value[0] as u32 | (value[1] as u32) << 8 | (value[2] as u32) << 16)
}
fn image_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.starts_with(b"\x89PNG") {
        return dimensions(be32(bytes, 16)?, be32(bytes, 20)?);
    }
    if bytes.starts_with(b"GIF8") {
        return dimensions(le16(bytes, 6)?, le16(bytes, 8)?);
    }
    if bytes.starts_with(b"\xff\xd8") {
        let mut offset = 2;
        while offset + 9 < bytes.len() {
            if bytes[offset] != 0xff {
                return None;
            }
            let marker = bytes[offset + 1];
            if marker == 0xff {
                offset += 1;
                continue;
            }
            if (0xc0..=0xcf).contains(&marker) && ![0xc4, 0xc8, 0xcc].contains(&marker) {
                return dimensions(be16(bytes, offset + 7)?, be16(bytes, offset + 5)?);
            }
            offset = offset.checked_add(2 + be16(bytes, offset + 2)? as usize)?;
        }
    }
    if bytes.len() >= 30 && bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        return match bytes.get(12..16)? {
            b"VP8 " => dimensions(le16(bytes, 26)? & 0x3fff, le16(bytes, 28)? & 0x3fff),
            b"VP8L" => {
                let bits = u32::from_le_bytes(bytes.get(21..25)?.try_into().ok()?);
                dimensions((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1)
            }
            b"VP8X" => dimensions(le24(bytes, 24)? + 1, le24(bytes, 27)? + 1),
            _ => None,
        };
    }
    None
}

fn find(bytes: &[u8], start: usize, needle: &[u8]) -> Option<usize> {
    bytes
        .get(start..)?
        .windows(needle.len())
        .position(|part| part == needle)
        .map(|offset| start + offset)
}
fn type_marker(bytes: &[u8], start: usize, kind: &[u8]) -> Option<usize> {
    let mut offset = start;
    while let Some(position) = find(bytes, offset, b"/Type") {
        let mut value = position + 5;
        while bytes.get(value).is_some_and(u8::is_ascii_whitespace) {
            value += 1;
        }
        if bytes.get(value..value + kind.len()) == Some(kind)
            && !bytes
                .get(value + kind.len())
                .is_some_and(u8::is_ascii_alphabetic)
        {
            return Some(position);
        }
        offset = position + 5;
    }
    None
}
fn page_objects(bytes: &[u8]) -> u32 {
    let mut count = 0;
    let mut offset = 0;
    while let Some(position) = type_marker(bytes, offset, b"/Page") {
        count += 1;
        offset = position + 5;
    }
    count
}
fn pdf_pages(bytes: &[u8]) -> Option<u32> {
    let direct = page_objects(bytes);
    if direct > 0 {
        return Some(direct);
    }
    let mut offset = 0;
    let mut budget = MAX_OBJECT_STREAM_BYTES;
    let mut streams = 0;
    let mut pages = 0;
    while let Some(position) = type_marker(bytes, offset, b"/ObjStm") {
        streams += 1;
        if streams > MAX_OBJECT_STREAMS {
            return None;
        }
        let keyword = find(bytes, position, b"stream")?;
        let end = find(bytes, keyword, b"endstream")?;
        let start = keyword
            + if bytes.get(keyword..keyword + 8) == Some(b"stream\r\n") {
                8
            } else {
                7
            };
        let compressed = bytes.get(start..end)?;
        let mut decoded = Vec::new();
        flate2::read::ZlibDecoder::new(compressed)
            .take(budget as u64 + 1)
            .read_to_end(&mut decoded)
            .ok()?;
        if decoded.len() > budget {
            return None;
        }
        budget -= decoded.len();
        pages += page_objects(&decoded);
        offset = end + 9;
    }
    (pages > 0).then_some(pages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn png(width: u32, height: u32) -> Vec<u8> {
        let mut bytes = vec![0; 24];
        bytes[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        bytes[16..20].copy_from_slice(&width.to_be_bytes());
        bytes[20..24].copy_from_slice(&height.to_be_bytes());
        bytes
    }
    fn compressed(bytes: &[u8]) -> Vec<u8> {
        let mut encoder =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(bytes).unwrap();
        encoder.finish().unwrap()
    }
    fn object_stream(bytes: &[u8]) -> Vec<u8> {
        let mut output = b"\n/Type /ObjStm\nstream\n".to_vec();
        output.extend(compressed(bytes));
        output.extend(b"\nendstream\n");
        output
    }

    #[test]
    fn final_signatures_and_inline_limits_reject_false_labels_and_oversized_dimensions() {
        assert_eq!(
            verify_media_type(b"not a png", "image/png"),
            "application/octet-stream"
        );
        assert_eq!(
            verify_media_type(&png(1, 1), "application/pdf"),
            "image/png"
        );
        let valid = read_media_metadata(&png(2, 3), "image/png");
        assert_eq!((valid.width, valid.height), (Some(2), Some(3)));
        assert!(valid.can_inline());
        assert!(
            !MediaMetadata {
                size: INLINE_IMAGE_MAX_BYTES + 1,
                ..valid.clone()
            }
            .can_inline()
        );
        assert!(!read_media_metadata(&png(8_001, 1), "image/png").can_inline());
        assert!(!read_media_metadata(b"<svg/>", "image/svg+xml").can_inline());
        let pdf = read_media_metadata(b"%PDF-1.7\n/Type /Page", "application/pdf");
        assert!(pdf.can_inline());
        assert!(
            !MediaMetadata {
                size: INLINE_PDF_MAX_BYTES + 1,
                ..pdf
            }
            .can_inline()
        );
    }

    #[test]
    fn reads_gif_jpeg_and_webp_dimensions_without_truncated_header_panics() {
        let gif = b"GIF89a\x02\0\x03\0";
        assert_eq!(image_dimensions(gif), Some((2, 3)));
        let jpeg = [0xff, 0xd8, 0xff, 0xc0, 0, 17, 8, 0, 20, 0, 10, 0, 0, 0];
        assert_eq!(image_dimensions(&jpeg), Some((10, 20)));
        let mut webp = vec![0; 30];
        webp[..4].copy_from_slice(b"RIFF");
        webp[8..12].copy_from_slice(b"WEBP");
        webp[12..16].copy_from_slice(b"VP8X");
        webp[24] = 1;
        webp[27] = 2;
        assert_eq!(image_dimensions(&webp), Some((2, 3)));
        for bytes in [png(1, 1), gif.to_vec(), jpeg.to_vec(), webp] {
            for length in 0..bytes.len() {
                let _ = image_dimensions(&bytes[..length]);
            }
        }
    }

    #[test]
    fn pdf_page_metadata_bounds_decompression_and_object_stream_count() {
        assert_eq!(
            pdf_pages(b"%PDF-1.7 /Type /Pages /Type /Page /Type/Page"),
            Some(2)
        );
        let mut pdf = b"%PDF-1.7".to_vec();
        pdf.extend(object_stream(b"/Type /Page /Type/Page"));
        assert_eq!(pdf_pages(&pdf), Some(2));
        let mut bomb = vec![b' '; MAX_OBJECT_STREAM_BYTES + 1];
        bomb.extend(b"/Type /Page");
        let mut pdf = b"%PDF-1.7".to_vec();
        pdf.extend(object_stream(&bomb));
        assert_eq!(pdf_pages(&pdf), None);
        let empty = object_stream(b"");
        let mut pdf = b"%PDF-1.7".to_vec();
        for _ in 0..MAX_OBJECT_STREAMS {
            pdf.extend(&empty);
        }
        pdf.extend(object_stream(b"/Type /Page"));
        assert_eq!(pdf_pages(&pdf), None);
    }
}
