use super::McpEventError;
use base64::Engine;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::Sha256;

fn base64() -> GeneralPurpose {
    GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    )
}

/// Generates a Standard Webhooks signing secret. Store it privately before subscribing.
pub fn create_mcp_event_secret() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    format!("whsec_{}", base64().encode(bytes))
}

/// Decodes the private signing key without retaining it in an error or diagnostic.
pub fn decode_mcp_event_secret(secret: &str) -> Result<Vec<u8>, McpEventError> {
    let encoded = secret
        .strip_prefix("whsec_")
        .filter(|encoded| (32..=88).contains(&encoded.len()))
        .ok_or(McpEventError::InvalidSigningSecret)?;
    let data = encoded.trim_end_matches('=');
    if encoded.len() - data.len() > 2
        || !data
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/'))
    {
        return Err(McpEventError::InvalidSigningSecret);
    }
    let bytes = base64()
        .decode(encoded)
        .map_err(|_| McpEventError::InvalidSigningSecret)?;
    if !(24..=64).contains(&bytes.len()) {
        return Err(McpEventError::InvalidSigningSecret);
    }
    Ok(bytes)
}

/// Verifies Standard Webhooks v1 against the exact body bytes and a five-minute clock window.
/// The application supplies its clock so this has no global time override or agent effects.
pub fn verify_mcp_event_signature(
    headers: &http::HeaderMap,
    body: &[u8],
    secret: &str,
    now_ms: u64,
) -> Result<bool, McpEventError> {
    let (Some(id), Some(timestamp)) = (
        single_header(headers, "webhook-id"),
        single_header(headers, "webhook-timestamp"),
    ) else {
        return Ok(false);
    };
    if id.is_empty() || timestamp.is_empty() || !timestamp.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Ok(false);
    }
    let Some(sent_ms) = timestamp
        .parse::<u64>()
        .ok()
        .and_then(|seconds| seconds.checked_mul(1000))
    else {
        return Ok(false);
    };
    if now_ms.abs_diff(sent_ms) > 300_000
        || !headers
            .get_all("webhook-signature")
            .iter()
            .any(|value| value.to_str().is_ok_and(|value| !value.is_empty()))
    {
        return Ok(false);
    }
    let key = decode_mcp_event_secret(secret)?;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(&key).map_err(|_| McpEventError::InvalidSigningSecret)?;
    mac.update(id.as_bytes());
    mac.update(b".");
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(body);
    Ok(matches_signature(headers, &mac))
}

fn matches_signature(headers: &http::HeaderMap, mac: &Hmac<Sha256>) -> bool {
    for signatures in headers.get_all("webhook-signature") {
        let Ok(signatures) = signatures.to_str() else {
            continue;
        };
        for signature in signatures.split(' ') {
            let Some(("v1", encoded)) = signature.split_once(',') else {
                continue;
            };
            if let Some(signature) = decode_signature(encoded)
                && mac.clone().verify_slice(&signature).is_ok()
            {
                return true;
            }
        }
    }
    false
}

fn decode_signature(encoded: &str) -> Option<Vec<u8>> {
    if encoded.len() > 88 {
        return None;
    }
    // provider-utils' atob conversion also permits base64url and ASCII whitespace.
    // Retain that signature compatibility without allowing URL-safe secret encodings.
    let mut normalized = [0u8; 88];
    let mut length = 0;
    for byte in encoded.bytes() {
        if matches!(byte, b'\t' | b'\n' | b'\x0c' | b'\r' | b' ') {
            continue;
        }
        normalized[length] = match byte {
            b'-' => b'+',
            b'_' => b'/',
            byte => byte,
        };
        length += 1;
    }
    base64().decode(&normalized[..length]).ok()
}

fn single_header<'a>(headers: &'a http::HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

#[cfg(test)]
#[path = "signature_tests.rs"]
mod tests;
