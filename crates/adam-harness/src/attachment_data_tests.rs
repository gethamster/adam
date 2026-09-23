//! Ports of `internal/attachments/data.test.ts` (`fileDataToBytes` half); the
//! `getKnownByteLength` half lives in `adam-channel`'s `upload_policy_data_tests.rs`.

use adam_protocol::attachments::{AttachmentRef, encode_attachment_ref};
use adam_protocol::{FileData, TaggedFileData};
use base64::Engine;
use serde_json::json;

use super::file_data_to_bytes;

fn b64(value: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(value.as_bytes())
}

fn url(value: &str) -> FileData {
    FileData::Url(url::Url::parse(value).expect("url parses"))
}

/// "passes Uint8Array payloads through as Buffer copies"
#[test]
fn passes_uint8array_payloads_through_as_buffer_copies() {
    let bytes = vec![1u8, 2, 3, 4];
    let buffer = file_data_to_bytes(&FileData::Bytes(bytes.clone())).expect("bytes");
    assert_eq!(buffer, vec![1, 2, 3, 4]);
    assert_ne!(buffer.as_ptr(), bytes.as_ptr());
}

/// "wraps ArrayBuffer payloads"
#[test]
fn wraps_arraybuffer_payloads() {
    let buffer = file_data_to_bytes(&FileData::Bytes(vec![0; 3])).expect("bytes");
    assert_eq!(buffer.len(), 3);
}

/// "returns Buffer inputs verbatim"
#[test]
fn returns_buffer_inputs_verbatim() {
    let source = b"direct".to_vec();
    assert_eq!(
        file_data_to_bytes(&FileData::Bytes(source.clone())),
        Some(source)
    );
}

/// "decodes data-URL base64 payloads"
#[test]
fn decodes_data_url_base64_payloads() {
    let payload = "hello-from-data-url";
    let data_url = format!("data:text/plain;base64,{}", b64(payload));
    let buffer = file_data_to_bytes(&FileData::Text(data_url)).expect("bytes");
    assert_eq!(String::from_utf8(buffer).unwrap(), payload);
}

/// "decodes data-URL percent-encoded UTF-8 payloads"
#[test]
fn decodes_data_url_percent_encoded_utf8_payloads() {
    let buffer = file_data_to_bytes(&FileData::Text("data:text/plain,hello%20world".into()))
        .expect("bytes");
    assert_eq!(String::from_utf8(buffer).unwrap(), "hello world");
}

/// "returns null for malformed data URLs with no comma"
#[test]
fn returns_null_for_malformed_data_urls_with_no_comma() {
    assert_eq!(
        file_data_to_bytes(&FileData::Text("data:text/plain;base64".into())),
        None
    );
}

/// "returns null for http/https URLs (provider fetches them)"
#[test]
fn returns_null_for_http_https_urls_provider_fetches_them() {
    assert_eq!(
        file_data_to_bytes(&FileData::Text("https://example.com/file.png".into())),
        None
    );
    assert_eq!(
        file_data_to_bytes(&FileData::Text("http://example.com/file.png".into())),
        None
    );
}

/// "returns null for URL instances that are not data: URLs"
#[test]
fn returns_null_for_url_instances_that_are_not_data_urls() {
    assert_eq!(file_data_to_bytes(&url("https://example.com/a.png")), None);
}

/// "decodes data: URL instances"
#[test]
fn decodes_data_url_instances() {
    let buffer = file_data_to_bytes(&url("data:text/plain;base64,aGVsbG8=")).expect("bytes");
    assert_eq!(String::from_utf8(buffer).unwrap(), "hello");
}

/// "treats bare strings as base64 payloads (AI SDK DataContent contract)"
#[test]
fn treats_bare_strings_as_base64_payloads_ai_sdk_datacontent_contract() {
    let payload = "bare-base64";
    let buffer = file_data_to_bytes(&FileData::Text(b64(payload))).expect("bytes");
    assert_eq!(String::from_utf8(buffer).unwrap(), payload);
}

/// "returns null for unsupported input types": Rust's `FileData` cannot hold a number, `null`
/// or a plain object, so the untyped cases map onto the shape that carries no inline bytes.
#[test]
fn returns_null_for_unsupported_input_types() {
    let number = FileData::Tagged(TaggedFileData::Reference {
        reference: json!(42),
    });
    assert_eq!(file_data_to_bytes(&number), None);
    let null = FileData::Tagged(TaggedFileData::Reference {
        reference: json!(null),
    });
    assert_eq!(file_data_to_bytes(&null), None);
    let empty = FileData::Tagged(TaggedFileData::Reference {
        reference: json!({}),
    });
    assert_eq!(file_data_to_bytes(&empty), None);
}

/// "returns null for eve-attachment: URLs (caller owns the resolver dispatch)"
#[test]
fn returns_null_for_eve_attachment_urls_caller_owns_the_resolver_dispatch() {
    let reference = encode_attachment_ref(&AttachmentRef {
        params: json!({ "url": "https://files.slack.com/x" }),
        size: None,
    });
    assert_eq!(file_data_to_bytes(&FileData::Url(reference)), None);
}
