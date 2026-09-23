//! Ports of `internal/attachments/data.test.ts` (`getKnownByteLength` half); the
//! `fileDataToBytes` half lives in `adam-harness`'s `attachment_data_tests.rs`.

use adam_protocol::attachments::{AttachmentRef, encode_attachment_ref};
use adam_protocol::{FileData, TaggedFileData};
use serde_json::json;

use super::known_byte_length;

fn text(value: &str) -> Option<u64> {
    known_byte_length(&FileData::Text(value.into()))
}

/// "reports byteLength for typed arrays"
#[test]
fn reports_bytelength_for_typed_arrays() {
    assert_eq!(known_byte_length(&FileData::Bytes(vec![0; 8])), Some(8));
    assert_eq!(known_byte_length(&FileData::Bytes(vec![0; 4])), Some(4));
    assert_eq!(
        known_byte_length(&FileData::Bytes(b"hello".to_vec())),
        Some(5)
    );
}

/// "estimates base64 byte length from string length"
#[test]
fn estimates_base64_byte_length_from_string_length() {
    // base64("hello world")
    assert_eq!(text("aGVsbG8gd29ybGQ="), Some(11));
}

/// "estimates base64 byte length for data URLs"
#[test]
fn estimates_base64_byte_length_for_data_urls() {
    assert_eq!(text("data:text/plain;base64,aGVsbG8="), Some(5));
}

/// "handles padded base64 strings accurately"
#[test]
fn handles_padded_base64_strings_accurately() {
    assert_eq!(text("YQ=="), Some(1));
    assert_eq!(text("YWI="), Some(2));
    assert_eq!(text("YWJj"), Some(3));
}

/// "returns 0 for empty strings"
#[test]
fn returns_0_for_empty_strings() {
    assert_eq!(text(""), Some(0));
}

/// "returns null for http/https URLs"
#[test]
fn returns_null_for_http_https_urls() {
    assert_eq!(text("https://example.com/file"), None);
    let parsed = url::Url::parse("https://example.com/file").unwrap();
    assert_eq!(known_byte_length(&FileData::Url(parsed)), None);
}

/// "returns null for unsupported input types": the untyped JS inputs map onto the `FileData`
/// shape that carries no measurable payload.
#[test]
fn returns_null_for_unsupported_input_types() {
    for reference in [json!(42), json!(null), json!({})] {
        let data = FileData::Tagged(TaggedFileData::Reference { reference });
        assert_eq!(known_byte_length(&data), None);
    }
}

/// "returns null for malformed data URLs"
#[test]
fn returns_null_for_malformed_data_urls() {
    assert_eq!(text("data:text/plain;base64"), None);
}

/// "computes byte length for percent-encoded data URLs by UTF-8 octet count"
#[test]
fn computes_byte_length_for_percent_encoded_data_urls_by_utf8_octet_count() {
    assert_eq!(text("data:text/plain,h%C3%A9llo"), Some(6));
}

/// "returns ref.size for eve-attachment: URLs when the adapter populated it"
#[test]
fn returns_ref_size_for_eve_attachment_urls_when_the_adapter_populated_it() {
    let reference = encode_attachment_ref(&AttachmentRef {
        params: json!({ "url": "https://files.slack.com/x" }),
        size: Some(13319),
    });
    assert_eq!(known_byte_length(&FileData::Url(reference)), Some(13319));
}

/// "returns null for eve-attachment: URLs without a size in the payload"
#[test]
fn returns_null_for_eve_attachment_urls_without_a_size_in_the_payload() {
    let reference = encode_attachment_ref(&AttachmentRef {
        params: json!({ "url": "u" }),
        size: None,
    });
    assert_eq!(known_byte_length(&FileData::Url(reference)), None);
}
