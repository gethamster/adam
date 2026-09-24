//! Port of eve's `internal/nitro/dev-client-address.test.ts`.
//!
//! eve's suite has 7 cases against a single `Headers`/`IncomingHttpHeaders` stamping function.
//! 6 of them exercise pure header data and are ported here against
//! [`super::read_trusted_development_client_address`] and [`super::timing_safe_equal_strings`],
//! through a local [`stamp`] helper that mirrors
//! `stampDevelopmentClientAddress` over a `HashMap`. The 7th, "stamps Node request headers used
//! by WebSocket upgrades", is ported in `adam-cli/src/dev/proxy.rs` against
//! `stamp_client_address`, the real mutate-in-place stamping adam's dev proxy runs on every
//! forwarded request, including WebSocket upgrades, before it is reached from here. No case is
//! adapted.

use std::collections::HashMap;

use adam_protocol::dev_client_address::development_client_address_headers;

use super::{
    DEVELOPMENT_CLIENT_ADDRESS_HEADER, DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
    read_trusted_development_client_address, timing_safe_equal_strings,
};

const SECRET: &str = "test-transport-secret";

/// eve's `stampDevelopmentClientAddress`: drops any client-supplied copies unconditionally, then
/// inserts a freshly signed pair when both `address` and `secret` are present.
fn stamp(headers: &mut HashMap<String, String>, address: Option<&str>, secret: Option<&str>) {
    headers.remove(DEVELOPMENT_CLIENT_ADDRESS_HEADER);
    headers.remove(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER);
    for (name, value) in development_client_address_headers(address, secret)
        .into_iter()
        .flatten()
    {
        headers.insert(name.to_string(), value);
    }
}

fn read(headers: &HashMap<String, String>, secret: Option<&str>) -> Option<String> {
    read_trusted_development_client_address(
        headers
            .get(DEVELOPMENT_CLIENT_ADDRESS_HEADER)
            .map(String::as_str),
        headers
            .get(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER)
            .map(String::as_str),
        secret,
    )
}

/// eve: "round-trips a stamped address through signature verification".
#[test]
fn round_trips_a_stamped_address_through_signature_verification() {
    let mut headers = HashMap::new();
    stamp(&mut headers, Some("192.168.1.5"), Some(SECRET));
    assert_eq!(read(&headers, Some(SECRET)).as_deref(), Some("192.168.1.5"));
}

/// eve: "strips forged public copies before stamping".
#[test]
fn strips_forged_public_copies_before_stamping() {
    let mut headers = HashMap::from([
        (
            DEVELOPMENT_CLIENT_ADDRESS_HEADER.to_string(),
            "203.0.113.7".to_string(),
        ),
        (
            DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER.to_string(),
            "forged".to_string(),
        ),
    ]);
    stamp(&mut headers, Some("10.0.0.9"), Some(SECRET));
    assert_eq!(
        headers
            .get(DEVELOPMENT_CLIENT_ADDRESS_HEADER)
            .map(String::as_str),
        Some("10.0.0.9")
    );
    assert_eq!(read(&headers, Some(SECRET)).as_deref(), Some("10.0.0.9"));
}

/// eve: "drops the metadata entirely when no secret or address is available".
#[test]
fn drops_the_metadata_entirely_when_no_secret_or_address_is_available() {
    let mut headers = HashMap::from([
        (
            DEVELOPMENT_CLIENT_ADDRESS_HEADER.to_string(),
            "203.0.113.7".to_string(),
        ),
        (
            DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER.to_string(),
            "forged".to_string(),
        ),
    ]);
    stamp(&mut headers, None, Some(SECRET));
    assert!(!headers.contains_key(DEVELOPMENT_CLIENT_ADDRESS_HEADER));
    assert!(!headers.contains_key(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER));
}

/// eve: "rejects a tampered address or signature".
#[test]
fn rejects_a_tampered_address_or_signature() {
    let mut headers = HashMap::new();
    stamp(&mut headers, Some("192.168.1.5"), Some(SECRET));
    headers.insert(
        DEVELOPMENT_CLIENT_ADDRESS_HEADER.to_string(),
        "203.0.113.7".to_string(),
    );
    assert_eq!(read(&headers, Some(SECRET)), None);

    let forged = HashMap::from([
        (
            DEVELOPMENT_CLIENT_ADDRESS_HEADER.to_string(),
            "203.0.113.7".to_string(),
        ),
        (
            DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER.to_string(),
            "not-a-signature".to_string(),
        ),
    ]);
    assert_eq!(read(&forged, Some(SECRET)), None);
}

/// eve: "rejects verification without a secret".
#[test]
fn rejects_verification_without_a_secret() {
    let mut headers = HashMap::new();
    stamp(&mut headers, Some("192.168.1.5"), Some(SECRET));
    assert_eq!(read(&headers, None), None);
    assert_eq!(read(&headers, Some("")), None);
}

/// eve: "compares strings without length leakage".
#[test]
fn compares_strings_without_length_leakage() {
    assert!(timing_safe_equal_strings("abc", "abc"));
    assert!(!timing_safe_equal_strings("abc", "abcd"));
    assert!(!timing_safe_equal_strings("", "x"));
}
