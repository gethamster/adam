//! 1:1 port of eve's `internal/attachments/refs.test.ts` (`eve-attachment:` refs).
//!
//! Adapted by typing, not dropped: eve's `encodeAttachmentRef` rejects a non-integer, negative
//! or non-finite `size` at runtime, and `isAttachmentRefUrl` rejects strings and non-URL values.
//! adam's [`AttachmentRef::size`] is `Option<u64>` and [`is_attachment_ref_url`] takes a `&Url`,
//! so those inputs cannot be constructed; each such case asserts the nearest representable
//! behaviour (the wire-side rejection of the same malformed size, or a string that looks like
//! a ref parsing to a `Url` first).

use adam_protocol::attachments::{
    ATTACHMENT_REF_SCHEME, ATTACHMENT_REF_WIRE_VERSION, AttachmentRef, encode_attachment_ref,
    is_attachment_ref_url, parse_attachment_ref,
};
use base64::Engine;
use serde_json::{Value, json};
use url::Url;

fn b64(value: &Value) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
}

fn decode_payload(url: &Url) -> Value {
    let payload = url
        .query_pairs()
        .find(|(k, _)| k == "p")
        .map(|(_, v)| v.into_owned())
        .expect("payload present");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .expect("base64url");
    serde_json::from_slice(&bytes).expect("json")
}

fn parse_err(url: &str) -> String {
    parse_attachment_ref(&Url::parse(url).expect("url parses"))
        .expect_err("parse fails")
        .to_string()
}

fn size_payload_err(size: Value) -> String {
    parse_err(&format!(
        "eve-attachment:?v=1&p={}",
        b64(&json!({"params": {}, "size": size}))
    ))
}

// encodeAttachmentRef

#[test]
fn builds_an_eve_attachment_url_with_a_v_1_version_and_a_base64url_json_payload() {
    let url = encode_attachment_ref(&AttachmentRef {
        params: json!({"file_id": "F123ABC", "url": "https://files.slack.com/report.csv"}),
        size: Some(13319),
    });
    assert_eq!(format!("{}:", url.scheme()), ATTACHMENT_REF_SCHEME);
    let version = url.query_pairs().find(|(k, _)| k == "v").map(|(_, v)| v);
    assert_eq!(version.as_deref(), Some(ATTACHMENT_REF_WIRE_VERSION));
    assert_eq!(
        decode_payload(&url),
        json!({
            "params": {"file_id": "F123ABC", "url": "https://files.slack.com/report.csv"},
            "size": 13319,
        })
    );
}

#[test]
fn omits_size_from_the_payload_when_unset() {
    let url = encode_attachment_ref(&AttachmentRef {
        params: json!({"url": "u"}),
        size: None,
    });
    let decoded = decode_payload(&url);
    assert_eq!(decoded, json!({"params": {"url": "u"}}));
    assert!(decoded.get("size").is_none());
}

#[test]
fn encodes_typed_params_with_numbers_booleans_and_nested_objects() {
    let params = json!({
        "blob_key": "k",
        "is_private": true,
        "revision": 7,
        "meta": {"author": "alice"},
    });
    let parsed = parse_attachment_ref(&encode_attachment_ref(&AttachmentRef {
        params: params.clone(),
        size: None,
    }))
    .unwrap();
    assert_eq!(parsed.params, params);
}

/// Unrepresentable on encode (`size: Option<u64>`); the same size is rejected on the wire.
#[test]
fn rejects_a_non_integer_size() {
    assert!(size_payload_err(json!(1.5)).contains("non-negative integer"));
}

/// Unrepresentable on encode (`size: Option<u64>`); the same size is rejected on the wire.
#[test]
fn rejects_a_negative_size() {
    assert!(size_payload_err(json!(-1)).contains("non-negative integer"));
}

/// Unrepresentable on encode (`size: Option<u64>`, and JSON has no infinity); a float too large
/// for an integer is the closest wire form and is rejected.
#[test]
fn rejects_a_non_finite_size() {
    assert!(size_payload_err(json!(1e300)).contains("non-negative integer"));
}

// parseAttachmentRef

#[test]
fn round_trips_encode_parse_preserving_params_and_size() {
    let input = AttachmentRef {
        params: json!({"file_id": "F123", "url": "https://files.slack.com/x"}),
        size: Some(42),
    };
    let parsed = parse_attachment_ref(&encode_attachment_ref(&input)).unwrap();
    assert_eq!(
        parsed.params,
        json!({"file_id": "F123", "url": "https://files.slack.com/x"})
    );
    assert_eq!(parsed.size, Some(42));
}

#[test]
fn omits_size_on_the_parsed_ref_when_the_payload_carries_no_size() {
    let parsed = parse_attachment_ref(&encode_attachment_ref(&AttachmentRef {
        params: json!({"url": "u"}),
        size: None,
    }))
    .unwrap();
    assert_eq!(parsed.size, None);
}

#[test]
fn rejects_non_eve_attachment_schemes() {
    assert!(parse_err("https://files.slack.com/x").contains("eve-attachment:"));
    assert!(parse_err("data:,hello").contains("eve-attachment:"));
}

#[test]
fn rejects_a_missing_or_unrecognized_wire_version() {
    assert!(parse_err("eve-attachment:?p=eyJwYXJhbXMiOnt9fQ").contains("wire format version"));
    assert!(parse_err("eve-attachment:?v=2&p=eyJwYXJhbXMiOnt9fQ").contains("wire format version"));
}

#[test]
fn rejects_a_missing_payload() {
    assert!(parse_err("eve-attachment:?v=1").contains("\"p\" payload"));
}

#[test]
fn rejects_a_payload_that_is_not_base64url_encoded_json() {
    assert!(parse_err("eve-attachment:?v=1&p=!!!notjson!!!").contains("base64url-encoded JSON"));
}

#[test]
fn rejects_a_payload_that_decodes_to_a_non_object() {
    let url = format!("eve-attachment:?v=1&p={}", b64(&json!("literal")));
    assert!(parse_err(&url).contains("JSON object"));
}

#[test]
fn rejects_a_payload_missing_the_params_field() {
    let url = format!("eve-attachment:?v=1&p={}", b64(&json!({"size": 1})));
    assert!(parse_err(&url).contains("\"params\" field"));
}

#[test]
fn rejects_a_payload_with_a_malformed_size() {
    for size in [json!(-1), json!(1.5), json!("42")] {
        let error = size_payload_err(size.clone());
        assert!(error.contains("non-negative integer"), "{size}: {error}");
    }
}

// isAttachmentRefUrl

#[test]
fn returns_true_only_for_url_instances_with_the_eve_attachment_scheme() {
    let reference = encode_attachment_ref(&AttachmentRef {
        params: json!({"url": "u"}),
        size: None,
    });
    assert!(is_attachment_ref_url(&reference));
    assert!(!is_attachment_ref_url(
        &Url::parse("https://example.com").unwrap()
    ));
    assert!(!is_attachment_ref_url(&Url::parse("data:,hello").unwrap()));
}

/// adam's predicate takes a `&Url`, so a bare string can never be mistaken for a ref; only an
/// explicit parse promotes it (the staging layer's `data instanceof URL` check in eve).
#[test]
fn rejects_string_inputs_even_when_they_look_like_attachment_refs() {
    let text = "eve-attachment:?v=1&p=eyJwYXJhbXMiOnt9fQ";
    let parsed = Url::parse(text).unwrap();
    assert!(is_attachment_ref_url(&parsed));
    // The string form is only recognized by the boundary scheme check, never as a ref.
    assert!(adam_protocol::attachments::has_internal_ref_scheme(text));
}

/// `null`, `undefined`, `{}` and `42` have no `&Url` form; the type system rejects them.
#[test]
fn rejects_non_url_inputs() {
    let predicate: fn(&Url) -> bool = is_attachment_ref_url;
    assert!(!predicate(&Url::parse("https://example.com/42").unwrap()));
}
