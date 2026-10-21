use super::*;
use base64::Engine;
use http::{HeaderMap, HeaderValue};

// Synthetic deterministic key bytes 0..31, independently signed with Python's hmac module.
const SECRET: &str = "whsec_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
const BODY: &[u8] = b"{\"type\":\"verification\",\"challenge\":\"native-round-trip\"}";
const SIGNATURE: &str = "v1,xmXNAtcus8OJx6h/GB9yK/IjHr+/RJfOMiXeIoWce1o=";
const NOW: u64 = 1_792_540_800_000;

fn headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("webhook-id", HeaderValue::from_static("message-1"));
    headers.insert("webhook-timestamp", HeaderValue::from_static("1792540800"));
    headers.insert("webhook-signature", HeaderValue::from_static(SIGNATURE));
    headers
}

#[test]
fn authenticates_exact_standard_webhook_bytes_and_clock_boundaries() {
    for now in [NOW, NOW - 300_000, NOW + 300_000] {
        assert!(verify_mcp_event_signature(&headers(), BODY, SECRET, now).unwrap());
    }
    for now in [NOW - 300_001, NOW + 300_001] {
        assert!(!verify_mcp_event_signature(&headers(), BODY, SECRET, now).unwrap());
    }
    assert!(!verify_mcp_event_signature(&headers(), b"changed body", SECRET, NOW).unwrap());
    let other = format!(
        "whsec_{}",
        base64::engine::general_purpose::STANDARD.encode([42; 32])
    );
    assert!(!verify_mcp_event_signature(&headers(), BODY, &other, NOW).unwrap());
}

#[test]
fn invalid_rotation_entries_do_not_hide_a_later_valid_signature() {
    for prefix in ["v2,unknown", "v1,%%%", "v1,AA==", "bad-format"] {
        let mut headers = headers();
        headers.insert(
            "webhook-signature",
            HeaderValue::from_str(&format!("{prefix} {SIGNATURE}")).unwrap(),
        );
        assert!(
            verify_mcp_event_signature(&headers, BODY, SECRET, NOW).unwrap(),
            "{prefix}"
        );
    }
    let mut headers = headers();
    headers.insert("webhook-signature", HeaderValue::from_static("v1,%%%"));
    headers.append("webhook-signature", HeaderValue::from_static(SIGNATURE));
    assert!(verify_mcp_event_signature(&headers, BODY, SECRET, NOW).unwrap());
}

#[test]
fn accepts_source_base64url_signature_encoding_without_weakening_secret_validation() {
    let mut headers = headers();
    let signature = SIGNATURE.replace('+', "-").replace('/', "_");
    headers.insert(
        "webhook-signature",
        HeaderValue::from_str(&signature).unwrap(),
    );
    assert!(verify_mcp_event_signature(&headers, BODY, SECRET, NOW).unwrap());
    let invalid_secret = format!(
        "whsec_{}",
        base64::engine::general_purpose::STANDARD
            .encode([255u8; 32])
            .replace('/', "_")
    );
    assert!(decode_mcp_event_secret(&invalid_secret).is_err());
}

#[test]
fn unsigned_requests_do_not_decode_configuration_and_ambiguous_identity_is_rejected() {
    let mut empty_signature = headers();
    empty_signature.insert("webhook-signature", HeaderValue::from_static(""));
    assert_eq!(
        verify_mcp_event_signature(&empty_signature, BODY, "invalid-configuration", NOW),
        Ok(false)
    );
    for name in ["webhook-id", "webhook-timestamp"] {
        let mut ambiguous = headers();
        ambiguous.append(name, ambiguous.get(name).unwrap().clone());
        assert!(!verify_mcp_event_signature(&ambiguous, BODY, SECRET, NOW).unwrap());
    }
}

#[test]
fn rejects_missing_headers_malformed_timestamps_and_wrong_message_identity() {
    for name in ["webhook-id", "webhook-timestamp", "webhook-signature"] {
        let mut headers = headers();
        headers.remove(name);
        assert!(!verify_mcp_event_signature(&headers, BODY, SECRET, NOW).unwrap());
    }
    for timestamp in [
        "",
        "-1",
        "+1792540800",
        "1792540800.0",
        "1792540800x",
        "18446744073709551615",
        "999999999999999999999999999",
    ] {
        let mut headers = headers();
        headers.insert(
            "webhook-timestamp",
            HeaderValue::from_str(timestamp).unwrap(),
        );
        assert!(
            !verify_mcp_event_signature(&headers, BODY, SECRET, NOW).unwrap(),
            "{timestamp}"
        );
    }
    let mut headers = headers();
    headers.insert("webhook-id", HeaderValue::from_static("different-message"));
    assert!(!verify_mcp_event_signature(&headers, BODY, SECRET, NOW).unwrap());
}

#[test]
fn signing_key_decode_checks_prefix_base64_and_entropy_length_without_echoing_input() {
    assert_eq!(
        decode_mcp_event_secret(SECRET).unwrap(),
        (0..32).collect::<Vec<_>>()
    );
    assert_eq!(
        decode_mcp_event_secret(SECRET.trim_end_matches('=')).unwrap(),
        (0..32).collect::<Vec<_>>()
    );
    for length in [24, 64] {
        let secret = format!(
            "whsec_{}",
            base64::engine::general_purpose::STANDARD.encode(vec![1; length])
        );
        assert_eq!(decode_mcp_event_secret(&secret).unwrap().len(), length);
    }
    for length in [23, 65] {
        let secret = format!(
            "whsec_{}",
            base64::engine::general_purpose::STANDARD.encode(vec![1; length])
        );
        assert_eq!(
            decode_mcp_event_secret(&secret),
            Err(McpEventError::InvalidSigningSecret)
        );
    }
    for secret in [
        "synthetic-invalid-sensitive-key",
        "whsec_%%%",
        "whsec_",
        "whsec_AA==",
        &format!("whsec_{}", "A".repeat(92)),
    ] {
        let error = decode_mcp_event_secret(secret).unwrap_err();
        assert_eq!(error, McpEventError::InvalidSigningSecret);
        assert!(!error.to_string().contains(secret));
    }
}

#[test]
fn generated_secrets_have_32_random_bytes_and_do_not_repeat() {
    let first = create_mcp_event_secret();
    let second = create_mcp_event_secret();
    assert_ne!(first, second);
    assert_eq!(decode_mcp_event_secret(&first).unwrap().len(), 32);
    assert_eq!(decode_mcp_event_secret(&second).unwrap().len(), 32);
}
