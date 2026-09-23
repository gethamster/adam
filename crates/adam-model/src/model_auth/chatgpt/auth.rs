//! Reading Codex/ChatGPT JWT claims without verifying or retaining the token
//! (`public/models/openai/chatgpt/auth.ts`).

use adam_protocol::JsonValue;
use base64::Engine;
use serde_json::Map;

fn parse_claims(token: Option<&str>) -> Option<Map<String, JsonValue>> {
    let payload = token?.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    match serde_json::from_slice(&bytes).ok()? {
        JsonValue::Object(claims) => Some(claims),
        _ => None,
    }
}

fn non_empty(value: Option<&JsonValue>) -> Option<String> {
    value
        .and_then(JsonValue::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_string)
}

fn email(value: Option<&JsonValue>) -> Option<String> {
    let candidate = non_empty(value)?;
    let (local, domain) = candidate.split_once('@')?;
    let valid = !local.is_empty()
        && !local.chars().any(char::is_whitespace)
        && !domain.contains('@')
        && !domain.chars().any(char::is_whitespace)
        && domain.split_once('.').is_some_and(|(host, tld)| {
            !host.is_empty() && !tld.is_empty() && !tld.starts_with('.')
        })
        && !domain.ends_with('.');
    valid.then_some(candidate)
}

/// `readCodexJwtExpirationMs`.
pub fn read_codex_jwt_expiration_ms(token: Option<&str>) -> Option<u64> {
    let exp = parse_claims(token)?.get("exp")?.as_f64()?;
    (exp.is_finite() && exp >= 0.0).then_some((exp * 1000.0) as u64)
}

/// `extractCodexAccountIdFromToken`.
pub fn extract_codex_account_id_from_token(token: Option<&str>) -> Option<String> {
    let claims = parse_claims(token)?;
    let auth = claims
        .get("https://api.openai.com/auth")
        .and_then(JsonValue::as_object);
    non_empty(claims.get("chatgpt_account_id"))
        .or_else(|| non_empty(auth.and_then(|auth| auth.get("chatgpt_account_id"))))
        .or_else(|| {
            non_empty(
                claims
                    .get("organizations")
                    .and_then(JsonValue::as_array)
                    .and_then(|organizations| organizations.first())
                    .and_then(|organization| organization.get("id")),
            )
        })
}

/// `extractCodexAccountLabelFromToken`: an explicit email claim, else an email-shaped subject
/// suffix.
pub fn extract_codex_account_label_from_token(token: Option<&str>) -> Option<String> {
    let claims = parse_claims(token)?;
    let auth = claims
        .get("https://api.openai.com/auth")
        .and_then(JsonValue::as_object);
    if let Some(explicit) =
        email(claims.get("email")).or_else(|| email(auth.and_then(|auth| auth.get("email"))))
    {
        return Some(explicit);
    }
    let subject = non_empty(claims.get("sub"))?;
    let last = subject.rsplit('|').next()?;
    email(Some(&JsonValue::String(last.to_string())))
}

/// `createUnsignedJwt`: an `alg: none` JWT whose payload the helpers can decode (test fixture).
pub fn create_unsigned_jwt(payload: &JsonValue) -> String {
    let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    format!(
        "{}.{}.sig",
        engine.encode(r#"{"alg":"none"}"#),
        engine.encode(payload.to_string())
    )
}

#[cfg(test)]
mod tests {
    //! Port of `public/models/openai/chatgpt/auth.test.ts`.

    use serde_json::json;

    use super::*;

    /// "reads JWT expiry without exposing token contents"
    #[test]
    fn reads_jwt_expiry_without_exposing_token_contents() {
        let token = create_unsigned_jwt(&json!({ "exp": 1_783_405_980u64 }));
        assert_eq!(
            read_codex_jwt_expiration_ms(Some(&token)),
            Some(1_783_405_980_000)
        );
        assert_eq!(read_codex_jwt_expiration_ms(Some("not.jwt")), None);
    }

    /// "reads a human account label from explicit email or an email-shaped subject suffix"
    #[test]
    fn reads_a_human_account_label_from_explicit_email_or_an_email_shaped_subject_suffix() {
        assert_eq!(
            extract_codex_account_label_from_token(Some(&create_unsigned_jwt(
                &json!({ "email": "user@example.com" })
            ))),
            Some("user@example.com".into())
        );
        assert_eq!(
            extract_codex_account_label_from_token(Some(&create_unsigned_jwt(
                &json!({ "sub": "samlp|profile-id|person@example.com" })
            ))),
            Some("person@example.com".into())
        );
        assert_eq!(
            extract_codex_account_label_from_token(Some(&create_unsigned_jwt(
                &json!({ "sub": "opaque-user-id" })
            ))),
            None
        );
    }

    /// "reads the ChatGPT account from supported claim shapes"
    #[test]
    fn reads_the_chatgpt_account_from_supported_claim_shapes() {
        assert_eq!(
            extract_codex_account_id_from_token(Some(&create_unsigned_jwt(
                &json!({ "chatgpt_account_id": "acct-direct" })
            ))),
            Some("acct-direct".into())
        );
        assert_eq!(
            extract_codex_account_id_from_token(Some(&create_unsigned_jwt(
                &json!({ "https://api.openai.com/auth": { "chatgpt_account_id": "acct-auth" } })
            ))),
            Some("acct-auth".into())
        );
        assert_eq!(
            extract_codex_account_id_from_token(Some(&create_unsigned_jwt(
                &json!({ "organizations": [{ "id": "acct-organization" }] })
            ))),
            Some("acct-organization".into())
        );
    }
}
