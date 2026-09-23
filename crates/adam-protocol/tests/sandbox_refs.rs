//! 1:1 port of eve's `internal/attachments/sandbox-refs.test.ts` (`eve-sandbox:` refs).
//!
//! eve's `RangeError`s are adam's [`RefError`]s. Adapted by typing: [`SandboxRef::size`] is a
//! `u64`, so eve's negative / non-integer encode cases are asserted on the decode side with the
//! same wire value; [`is_sandbox_ref_url`] takes a `&Url`, so eve's "strings and non-URL values
//! are not refs" cases assert that a string is only recognized after an explicit parse.

use adam_protocol::attachments::{
    RefError, SANDBOX_URL_SCHEME, SandboxRef, decode_sandbox_ref, decode_sandbox_ref_str,
    encode_sandbox_ref, is_sandbox_ref_url,
};
use url::Url;

fn reference(media_type: &str, path: &str, size: u64) -> SandboxRef {
    SandboxRef {
        path: path.into(),
        size,
        media_type: media_type.into(),
    }
}

fn param(url: &Url, key: &str) -> Option<String> {
    url.query_pairs()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.into_owned())
}

fn bare_url(pairs: &[(&str, &str)]) -> Url {
    let mut url = Url::parse(SANDBOX_URL_SCHEME).unwrap();
    for (key, value) in pairs {
        url.query_pairs_mut().append_pair(key, value);
    }
    url
}

fn decode_err(url: &Url) -> String {
    decode_sandbox_ref(url)
        .expect_err("decode fails")
        .to_string()
}

// encodeSandboxRef

#[test]
fn builds_an_eve_sandbox_url_carrying_path_size_and_media_type_as_query_params() {
    let url = encode_sandbox_ref(&reference(
        "image/png",
        "/workspace/attachments/abcdef0123456789/chart.png",
        1024,
    ))
    .unwrap();
    assert_eq!(format!("{}:", url.scheme()), SANDBOX_URL_SCHEME);
    assert_eq!(
        param(&url, "path").as_deref(),
        Some("/workspace/attachments/abcdef0123456789/chart.png")
    );
    assert_eq!(param(&url, "size").as_deref(), Some("1024"));
    assert_eq!(param(&url, "type").as_deref(), Some("image/png"));
}

#[test]
fn percent_encodes_path_and_media_type_so_the_url_round_trips_through_new_url() {
    let url = encode_sandbox_ref(&reference(
        "application/json; charset=utf-8",
        "/workspace/attachments/abc/weird name & symbols.txt",
        7,
    ))
    .unwrap();
    let round_tripped = Url::parse(url.as_str()).unwrap();
    assert_eq!(
        param(&round_tripped, "path").as_deref(),
        Some("/workspace/attachments/abc/weird name & symbols.txt")
    );
    assert_eq!(
        param(&round_tripped, "type").as_deref(),
        Some("application/json; charset=utf-8")
    );
}

#[test]
fn accepts_size_0_empty_file() {
    let url = encode_sandbox_ref(&reference(
        "text/plain",
        "/workspace/attachments/empty/zero.txt",
        0,
    ))
    .unwrap();
    assert_eq!(param(&url, "size").as_deref(), Some("0"));
}

#[test]
fn throws_range_error_when_path_is_empty() {
    let error: RefError = encode_sandbox_ref(&reference("text/plain", "", 1)).unwrap_err();
    assert!(
        error.0.contains("path must be a non-empty string"),
        "{error}"
    );
}

/// `size: u64` cannot be negative; the same wire value is rejected on decode.
#[test]
fn throws_range_error_when_size_is_negative() {
    let url = bare_url(&[("path", "/a"), ("size", "-1"), ("type", "text/plain")]);
    assert!(decode_err(&url).contains("must be a non-negative integer"));
}

/// `size: u64` cannot be fractional; the same wire value is rejected on decode.
#[test]
fn throws_range_error_when_size_is_not_an_integer() {
    let url = bare_url(&[("path", "/a"), ("size", "1.5"), ("type", "text/plain")]);
    assert!(decode_err(&url).contains("must be a non-negative integer"));
}

#[test]
fn throws_range_error_when_media_type_is_empty() {
    let error = encode_sandbox_ref(&reference("", "/a", 1)).unwrap_err();
    assert!(
        error.0.contains("mediaType must be a non-empty string"),
        "{error}"
    );
}

// decodeSandboxRef

#[test]
fn round_trips_every_field_end_to_end_via_a_url_instance() {
    let original = reference(
        "image/png",
        "/vercel/sandbox/workspace/attachments/abc123/diagram.png",
        524288,
    );
    let decoded = decode_sandbox_ref(&encode_sandbox_ref(&original).unwrap()).unwrap();
    assert_eq!(decoded, original);
}

#[test]
fn round_trips_via_a_string_representation() {
    let original = reference("text/csv", "/workspace/attachments/abc/report.csv", 4096);
    let decoded = decode_sandbox_ref_str(encode_sandbox_ref(&original).unwrap().as_str()).unwrap();
    assert_eq!(decoded, original);
}

#[test]
fn throws_when_the_url_scheme_is_not_eve_sandbox() {
    let url = Url::parse("https://example.com/?path=/a&size=1&type=text/plain").unwrap();
    assert!(decode_err(&url).contains("must use scheme \"eve-sandbox:\""));
}

#[test]
fn throws_when_path_is_missing() {
    let url = bare_url(&[("size", "1"), ("type", "text/plain")]);
    assert!(decode_err(&url).contains("missing the required \"path\""));
}

#[test]
fn throws_when_size_is_missing() {
    let url = bare_url(&[("path", "/a"), ("type", "text/plain")]);
    assert!(decode_err(&url).contains("missing the required \"size\""));
}

#[test]
fn throws_when_type_is_missing() {
    let url = bare_url(&[("path", "/a"), ("size", "1")]);
    assert!(decode_err(&url).contains("missing the required \"type\""));
}

#[test]
fn throws_when_size_is_not_a_non_negative_integer() {
    let url = bare_url(&[("path", "/a"), ("size", "nope"), ("type", "text/plain")]);
    assert!(decode_err(&url).contains("must be a non-negative integer"));
}

// isSandboxRefUrl

#[test]
fn returns_true_for_a_url_with_the_eve_sandbox_scheme() {
    let url = encode_sandbox_ref(&reference("text/plain", "/a", 1)).unwrap();
    assert!(is_sandbox_ref_url(&url));
}

#[test]
fn returns_false_for_a_url_with_a_different_scheme() {
    for other in [
        "eve-attachment:?v=1&p=e30",
        "https://example.com/a",
        "data:text/plain;base64,Zm9v",
    ] {
        assert!(!is_sandbox_ref_url(&Url::parse(other).unwrap()), "{other}");
    }
}

/// Only `Url` values are refs (eve checks `data instanceof URL` before dispatching); a string
/// becomes one only through an explicit parse.
#[test]
fn returns_false_for_strings_even_valid_eve_sandbox_strings() {
    let text = "eve-sandbox:?path=/a&size=1&type=text/plain";
    assert!(adam_protocol::attachments::has_internal_ref_scheme(text));
    assert!(is_sandbox_ref_url(&Url::parse(text).unwrap()));
}

/// `null`, `undefined`, `{}` and a `Buffer` have no `&Url` form; the type system rejects them.
#[test]
fn returns_false_for_null_and_non_url_objects() {
    let predicate: fn(&Url) -> bool = is_sandbox_ref_url;
    assert!(!predicate(&Url::parse("https://example.com/x").unwrap()));
}
