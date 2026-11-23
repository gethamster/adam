//! Attachment reference codecs (`internal/attachments/{url-refs,sandbox-refs,refs}.ts`).
//!
//! These custom-scheme URLs carry file identity across step boundaries without inlining bytes.
//! These markers belong to trusted native attachment routing, so public channels reject them at
//! their input boundary (see [`has_internal_ref_scheme`]).

pub mod media_metadata;

use base64::Engine;
use url::Url;

use crate::json::JsonValue;

pub const EVE_URL_SCHEME: &str = "eve-url:";
pub const SANDBOX_URL_SCHEME: &str = "eve-sandbox:";
pub const ATTACHMENT_REF_SCHEME: &str = "eve-attachment:";
pub const ATTACHMENT_REF_WIRE_VERSION: &str = "1";
/// Native Telegram attachment protocol, reserved from public file data.
pub const TELEGRAM_FILE_URL_PROTOCOL: &str = "telegram-file";

const INTERNAL_REF_SCHEMES: [&str; 3] = [EVE_URL_SCHEME, SANDBOX_URL_SCHEME, ATTACHMENT_REF_SCHEME];

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("{0}")]
pub struct RefError(pub String);

// --- eve-url: ---------------------------------------------------------------------------------

/// Serializes a `URL` file-part datum for the queue boundary (`eve-url:https://...`).
pub fn serialize_url_file_part(url: &Url) -> String {
    format!("{EVE_URL_SCHEME}{}", url.as_str())
}

pub fn is_serialized_url_file_part(data: &str) -> bool {
    data.starts_with(EVE_URL_SCHEME)
}

pub fn deserialize_url_file_part(data: &str) -> Result<Url, url::ParseError> {
    Url::parse(&data[EVE_URL_SCHEME.len()..])
}

/// Whether public file data names a private native attachment protocol.
///
/// Classification ignores leading whitespace (including the URL-facing BOM) and ASCII scheme
/// casing. It does not normalize the datum passed to trusted codecs or ordinary file routing.
pub fn has_internal_ref_scheme(data: &str) -> bool {
    let data = data.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}');
    let Some((protocol, _)) = data.split_once(':') else {
        return false;
    };
    INTERNAL_REF_SCHEMES
        .iter()
        .any(|scheme| protocol.eq_ignore_ascii_case(scheme.trim_end_matches(':')))
        || protocol.eq_ignore_ascii_case(TELEGRAM_FILE_URL_PROTOCOL)
}

// --- eve-sandbox: -----------------------------------------------------------------------------

/// Serializable description of one sandbox-resident file attachment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxRef {
    pub path: String,
    pub size: u64,
    pub media_type: String,
}

/// Encodes a [`SandboxRef`] as `eve-sandbox:?path=..&size=..&type=..`.
pub fn encode_sandbox_ref(reference: &SandboxRef) -> Result<Url, RefError> {
    if reference.path.is_empty() {
        return Err(RefError(
            "SandboxRef.path must be a non-empty string.".into(),
        ));
    }
    if reference.media_type.is_empty() {
        return Err(RefError(
            "SandboxRef.mediaType must be a non-empty string.".into(),
        ));
    }
    let mut url = Url::parse(SANDBOX_URL_SCHEME).expect("static scheme parses");
    url.query_pairs_mut()
        .append_pair("path", &reference.path)
        .append_pair("size", &reference.size.to_string())
        .append_pair("type", &reference.media_type);
    Ok(url)
}

/// Parses a [`SandboxRef`] from its URL form.
pub fn decode_sandbox_ref(url: &Url) -> Result<SandboxRef, RefError> {
    if format!("{}:", url.scheme()) != SANDBOX_URL_SCHEME {
        return Err(RefError(format!(
            "SandboxRef URL must use scheme \"{SANDBOX_URL_SCHEME}\". Got: \"{}:\".",
            url.scheme()
        )));
    }
    let pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let get = |key: &str| {
        pairs
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    };
    let path = match get("path") {
        Some(p) if !p.is_empty() => p.to_string(),
        _ => {
            return Err(RefError(
                "SandboxRef URL is missing the required \"path\" query param.".into(),
            ));
        }
    };
    let size_raw = match get("size") {
        Some(s) if !s.is_empty() => s,
        _ => {
            return Err(RefError(
                "SandboxRef URL is missing the required \"size\" query param.".into(),
            ));
        }
    };
    let size = size_raw.parse::<u64>().map_err(|_| {
        RefError(format!(
            "SandboxRef URL \"size\" must be a non-negative integer. Got: {}.",
            serde_json::to_string(size_raw).unwrap()
        ))
    })?;
    let media_type = match get("type") {
        Some(t) if !t.is_empty() => t.to_string(),
        _ => {
            return Err(RefError(
                "SandboxRef URL is missing the required \"type\" query param.".into(),
            ));
        }
    };
    Ok(SandboxRef {
        path,
        size,
        media_type,
    })
}

pub fn is_sandbox_ref_url(url: &Url) -> bool {
    format!("{}:", url.scheme()) == SANDBOX_URL_SCHEME
}

pub fn decode_sandbox_ref_str(value: &str) -> Result<SandboxRef, RefError> {
    let url = Url::parse(value).map_err(|e| RefError(e.to_string()))?;
    decode_sandbox_ref(&url)
}

// --- eve-attachment: --------------------------------------------------------------------------

/// Serializable description of one inbound file attachment. `params` identifies the upstream file
/// and must not carry credentials.
#[derive(Clone, Debug, PartialEq)]
pub struct AttachmentRef {
    pub params: JsonValue,
    pub size: Option<u64>,
}

pub fn encode_attachment_ref(reference: &AttachmentRef) -> Url {
    let mut payload = serde_json::Map::new();
    payload.insert("params".into(), reference.params.clone());
    if let Some(size) = reference.size {
        payload.insert("size".into(), JsonValue::from(size));
    }
    let json = serde_json::to_string(&JsonValue::Object(payload)).expect("json serializes");
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json.as_bytes());
    let mut url = Url::parse(ATTACHMENT_REF_SCHEME).expect("static scheme parses");
    url.query_pairs_mut()
        .append_pair("v", ATTACHMENT_REF_WIRE_VERSION)
        .append_pair("p", &encoded);
    url
}

pub fn parse_attachment_ref(url: &Url) -> Result<AttachmentRef, RefError> {
    if format!("{}:", url.scheme()) != ATTACHMENT_REF_SCHEME {
        return Err(RefError(format!(
            "AttachmentRef URL must use scheme \"{ATTACHMENT_REF_SCHEME}\". Got: \"{}:\".",
            url.scheme()
        )));
    }
    let pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let get = |key: &str| {
        pairs
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    };
    match get("v") {
        Some(v) if v == ATTACHMENT_REF_WIRE_VERSION => {}
        other => {
            return Err(RefError(format!(
                "AttachmentRef wire format version must be \"{ATTACHMENT_REF_WIRE_VERSION}\". Got: {}.",
                other
                    .map(|v| serde_json::to_string(v).unwrap())
                    .unwrap_or_else(|| "missing".into())
            )));
        }
    }
    let encoded = match get("p") {
        Some(p) if !p.is_empty() => p,
        _ => {
            return Err(RefError(
                "AttachmentRef URL is missing the required \"p\" payload query param.".into(),
            ));
        }
    };
    let payload: JsonValue = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded.trim_end_matches('='))
        .map_err(|e| {
            RefError(format!(
                "AttachmentRef payload is not valid base64url-encoded JSON: {e}"
            ))
        })
        .and_then(|bytes| {
            serde_json::from_slice(&bytes).map_err(|e| {
                RefError(format!(
                    "AttachmentRef payload is not valid base64url-encoded JSON: {e}"
                ))
            })
        })?;
    let Some(record) = payload.as_object() else {
        return Err(RefError(
            "AttachmentRef payload must decode to a JSON object.".into(),
        ));
    };
    let Some(params) = record.get("params") else {
        return Err(RefError(
            "AttachmentRef payload is missing the required \"params\" field.".into(),
        ));
    };
    let size = match record.get("size") {
        None => None,
        Some(size) => match size.as_u64() {
            Some(s) => Some(s),
            None => {
                return Err(RefError(format!(
                    "AttachmentRef payload \"size\" must be a non-negative integer. Got: {size}."
                )));
            }
        },
    };
    Ok(AttachmentRef {
        params: params.clone(),
        size,
    })
}

pub fn is_attachment_ref_url(url: &Url) -> bool {
    format!("{}:", url.scheme()) == ATTACHMENT_REF_SCHEME
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn private_marker_classification_normalizes_only_the_protocol_boundary() {
        for protocol in [
            "eve-url",
            "eve-sandbox",
            "eve-attachment",
            TELEGRAM_FILE_URL_PROTOCOL,
        ] {
            for prefix in [
                "",
                " ",
                "\t\r\n",
                "\u{a0}",
                "\u{2003}",
                "\u{feff}",
                "\u{2028}\u{2029}",
            ] {
                for scheme in [protocol.to_string(), protocol.to_uppercase()] {
                    assert!(has_internal_ref_scheme(&format!("{prefix}{scheme}:opaque")));
                }
            }
        }
        // The trusted codec still consumes its canonical minted representation only.
        assert!(!is_serialized_url_file_part(
            " EVE-URL:https://files.example/document"
        ));
        for data in [
            "",
            "aGk=",
            "https://files.example/eve-url:value",
            "data:text/plain;base64,aGk=",
            "eve-url-other:opaque",
            "eve-url :opaque",
            "literal eve-url:opaque",
            "chat-sdk-file:opaque",
            "linq-file:opaque",
            "💾eve-url:opaque",
        ] {
            assert!(!has_internal_ref_scheme(data), "ordinary data: {data:?}");
        }
    }
    #[test]
    fn sandbox_refs_round_trip() {
        let reference = SandboxRef {
            path: "/workspace/attachments/abc/photo.png".into(),
            size: 2048,
            media_type: "image/png".into(),
        };
        let url = encode_sandbox_ref(&reference).unwrap();
        assert_eq!(
            url.as_str(),
            "eve-sandbox:?path=%2Fworkspace%2Fattachments%2Fabc%2Fphoto.png&size=2048&type=image%2Fpng"
        );
        assert!(is_sandbox_ref_url(&url));
        assert_eq!(decode_sandbox_ref(&url).unwrap(), reference);
        assert!(decode_sandbox_ref_str("eve-sandbox:?path=x&size=-1&type=t").is_err());
        assert!(decode_sandbox_ref_str("https://example.com").is_err());
    }

    #[test]
    fn attachment_refs_round_trip() {
        let reference = AttachmentRef {
            params: json!({"id": "f1"}),
            size: Some(7),
        };
        let url = encode_attachment_ref(&reference);
        assert!(is_attachment_ref_url(&url));
        assert_eq!(parse_attachment_ref(&url).unwrap(), reference);
        let no_size = AttachmentRef {
            params: json!("x"),
            size: None,
        };
        assert_eq!(
            parse_attachment_ref(&encode_attachment_ref(&no_size)).unwrap(),
            no_size
        );
    }

    #[test]
    fn url_file_parts_serialize_with_the_internal_scheme() {
        let url = Url::parse("https://files.example.com/x.pdf").unwrap();
        let serialized = serialize_url_file_part(&url);
        assert_eq!(serialized, "eve-url:https://files.example.com/x.pdf");
        assert!(is_serialized_url_file_part(&serialized));
        assert!(has_internal_ref_scheme(&serialized));
        assert_eq!(deserialize_url_file_part(&serialized).unwrap(), url);
        assert!(!has_internal_ref_scheme("https://x"));
    }
}
