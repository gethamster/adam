//! Bounded MCP forwarded-principal header. Decoding data never authorizes an assertion.
use crate::BoxError;
use crate::forwarded_principal::ForwardedPrincipal;
use adam_protocol::JsonValue;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

pub const FORWARDED_PRINCIPAL_HEADER: &str = "eve-forwarded-principal";
pub const FORWARDED_PRINCIPAL_HEADER_MAX_BYTES: usize = 16 * 1024;

/// Encodes the current caller without adding any approval capability or credential.
pub fn encode_forwarded_principal_header(
    principal: &ForwardedPrincipal,
    connection_name: &str,
) -> Result<String, BoxError> {
    let mut value = serde_json::json!({"current":principal.current});
    if let Some(initiator) = &principal.initiator {
        value["initiator"] = serde_json::to_value(initiator)?;
    }
    let encoded = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&value)?);
    if encoded.len() > FORWARDED_PRINCIPAL_HEADER_MAX_BYTES {
        return Err(format!("Connection \"{connection_name}\" cannot forward the caller's principal: the {FORWARDED_PRINCIPAL_HEADER} header would be {} bytes, over the {FORWARDED_PRINCIPAL_HEADER_MAX_BYTES}-byte limit. Trim the principal's attributes.",encoded.len()).into());
    }
    Ok(encoded)
}

/// Only unwraps the bounded transport encoding. The existing principal parser and receiver's
/// verified-forwarder trust gate must still validate and authorize the decoded value.
pub fn decode_forwarded_principal_header(value: &str) -> Result<JsonValue, String> {
    if value.len() > FORWARDED_PRINCIPAL_HEADER_MAX_BYTES {
        return Err(format!(
            "The {FORWARDED_PRINCIPAL_HEADER} header must be at most {FORWARDED_PRINCIPAL_HEADER_MAX_BYTES} bytes."
        ));
    }
    if value.is_empty()
        || value.len() % 4 == 1
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(format!(
            "The {FORWARDED_PRINCIPAL_HEADER} header must be unpadded base64url."
        ));
    }
    let invalid = || format!("The {FORWARDED_PRINCIPAL_HEADER} header must encode UTF-8 JSON.");
    let bytes = URL_SAFE_NO_PAD.decode(value).map_err(|_| invalid())?;
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
    serde_json::from_str(text).map_err(|_| invalid())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forwarded_principal::{ForwardedPrincipalParseResult, parse_forwarded_principal};
    use serde_json::json;
    fn principal() -> ForwardedPrincipal {
        let value = json!({"current":{"attributes":{},"authenticator":"fixture","principalId":"alice","principalType":"user"},"initiator":{"attributes":{},"authenticator":"fixture","principalId":"bob","principalType":"user"}});
        let ForwardedPrincipalParseResult::Ok(value) = parse_forwarded_principal(&value) else {
            panic!("valid principals")
        };
        value
    }
    #[test]
    fn roundtrips_current_and_distinct_initiator() {
        let expected = principal();
        let encoded = encode_forwarded_principal_header(&expected, "private").unwrap();
        assert!(!encoded.contains('='));
        let decoded = decode_forwarded_principal_header(&encoded).unwrap();
        let ForwardedPrincipalParseResult::Ok(actual) = parse_forwarded_principal(&decoded) else {
            panic!("native principal")
        };
        assert_eq!(actual, expected);
    }
    #[test]
    fn exact_encoded_ceiling_is_allowed_and_oversize_refuses_before_a_send() {
        // A complete JSON object followed by JSON whitespace can hit the exact encoded cap.
        let mut bytes = serde_json::to_vec(&json!({"current":principal().current})).unwrap();
        bytes.resize(12_288, b' ');
        let at = URL_SAFE_NO_PAD.encode(&bytes);
        assert_eq!(at.len(), FORWARDED_PRINCIPAL_HEADER_MAX_BYTES);
        assert!(decode_forwarded_principal_header(&at).is_ok());
        bytes.push(b' ');
        assert!(
            decode_forwarded_principal_header(&URL_SAFE_NO_PAD.encode(bytes))
                .unwrap_err()
                .contains("at most 16384")
        );
        let mut large = principal();
        large.current.attributes.insert(
            "blob".into(),
            adam_protocol::AuthAttributeValue::One("x".repeat(16 * 1024)),
        );
        assert!(
            encode_forwarded_principal_header(&large, "large")
                .unwrap_err()
                .to_string()
                .contains("over the 16384-byte limit")
        );
    }
    #[test]
    fn rejects_padding_alphabet_length_utf8_and_json_without_exporting_contents() {
        for input in [
            "".to_string(),
            "a".into(),
            "e30=".into(),
            "e30 ".into(),
            "e30,e30".into(),
            URL_SAFE_NO_PAD.encode([0xff]),
            URL_SAFE_NO_PAD.encode(b"not-json"),
        ] {
            let error = decode_forwarded_principal_header(&input).unwrap_err();
            assert!(
                error
                    == format!(
                        "The {FORWARDED_PRINCIPAL_HEADER} header must be unpadded base64url."
                    )
                    || error
                        == format!(
                            "The {FORWARDED_PRINCIPAL_HEADER} header must encode UTF-8 JSON."
                        )
            );
        }
        // Structural principal validation remains the existing parser's responsibility.
        assert_eq!(decode_forwarded_principal_header("e30").unwrap(), json!({}));
    }
}
