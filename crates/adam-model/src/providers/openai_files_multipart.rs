//! Owned multipart encoding; streaming inputs are never read before HTTP polls them.
use crate::ModelResult;
use crate::files::{UploadData, decode};
use bytes::Bytes;
use futures::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_BOUNDARY: AtomicU64 = AtomicU64::new(0);

fn escape(value: &str) -> String {
    value
        .replace(['\r', '\n'], "")
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
}

// Buffered uploads follow Blob + FormData rather than streaming quoted-string
// rules: filename CR/LF/quotes are percent encoded and Blob normalizes its type.
fn buffered_filename(value: &str) -> String {
    value
        .replace('\r', "%0D")
        .replace('\n', "%0A")
        .replace('"', "%22")
}

fn buffered_media_type(value: &str) -> String {
    if value.is_empty() || !value.bytes().all(|byte| (0x20..=0x7e).contains(&byte)) {
        "application/octet-stream".into()
    } else {
        value.to_ascii_lowercase()
    }
}

fn field(boundary: &str, name: &str, value: &str) -> String {
    format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n")
}

// String(number) uses decimal notation for [1e-6, 1e21) and a signed
// exponent outside that interval. Retention accepts all finite numbers.
pub(super) fn number(value: f64) -> String {
    if value == 0.0 {
        return "0".into();
    }
    let raw = value.abs().to_string();
    let mut point = raw.find('.').unwrap_or(raw.len()) as i32;
    let mut digits = raw.replace('.', "");
    let leading = digits.bytes().take_while(|b| *b == b'0').count();
    digits.drain(..leading);
    point -= leading as i32;
    while digits.ends_with('0') {
        digits.pop();
    }
    let body = if point > 0 && point <= 21 {
        if point as usize >= digits.len() {
            format!("{digits}{}", "0".repeat(point as usize - digits.len()))
        } else {
            format!(
                "{}.{}",
                &digits[..point as usize],
                &digits[point as usize..]
            )
        }
    } else if point <= 0 && point > -6 {
        format!("0.{}{digits}", "0".repeat((-point) as usize))
    } else {
        let fraction = if digits.len() > 1 {
            format!(".{}", &digits[1..])
        } else {
            String::new()
        };
        format!("{}{fraction}e{:+}", &digits[..1], point - 1)
    };
    format!("{}{body}", if value.is_sign_negative() { "-" } else { "" })
}

pub(super) fn body(
    data: UploadData,
    filename: Option<&str>,
    media_type: &str,
    purpose: &str,
    expiry: Option<f64>,
) -> ModelResult<(reqwest::Body, String)> {
    // Boundary uniqueness is process-local; it is not a credential or durable ID.
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let boundary = format!(
        "adam-multipart-{nonce:x}-{:x}",
        NEXT_BOUNDARY.fetch_add(1, Ordering::Relaxed)
    );
    let streaming = matches!(&data, UploadData::Stream(_));
    let purpose = if streaming {
        purpose.to_owned()
    } else {
        // HTML FormData scalar values normalize line endings; stream fields do not.
        purpose
            .replace("\r\n", "\n")
            .replace('\r', "\n")
            .replace('\n', "\r\n")
    };
    let mut fields = field(&boundary, "purpose", &purpose);
    if let Some(expiry) = expiry {
        fields.push_str(&field(&boundary, "expires_after[anchor]", "created_at"));
        fields.push_str(&field(&boundary, "expires_after[seconds]", &number(expiry)));
    }
    let filename = filename.unwrap_or("blob");
    let filename = if streaming {
        escape(filename)
    } else {
        buffered_filename(filename)
    };
    let media_type = if streaming {
        media_type.replace(['\r', '\n'], "")
    } else {
        buffered_media_type(media_type)
    };
    let header = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{}\"\r\nContent-Type: {}\r\n\r\n",
        filename, media_type
    );
    let close = format!("--{boundary}--\r\n");
    let body = match data {
        UploadData::Stream(stream) => {
            let start = futures::stream::once(async move {
                Ok::<_, std::io::Error>(Bytes::from(fields + &header))
            });
            let source = stream.map(|chunk| {
                chunk.map_err(|_| std::io::Error::other("File upload source failed."))
            });
            let end = futures::stream::once(async move {
                Ok::<_, std::io::Error>(Bytes::from(format!("\r\n{close}")))
            });
            reqwest::Body::wrap_stream(start.chain(source).chain(end))
        }
        inline => {
            let bytes = match inline {
                UploadData::Bytes(bytes) => bytes,
                UploadData::Base64(value) => Bytes::from(decode(&value)?),
                UploadData::Text(value) => Bytes::from(value),
                UploadData::Stream(_) => unreachable!(),
            };
            let mut output = header.into_bytes();
            output.extend_from_slice(&bytes);
            output.extend_from_slice(format!("\r\n{fields}{close}").as_bytes());
            reqwest::Body::from(output)
        }
    };
    Ok((body, format!("multipart/form-data; boundary={boundary}")))
}
