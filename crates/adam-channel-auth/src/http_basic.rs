//! HTTP Basic verification (`channel/auth/http-basic.ts`).

use adam_protocol::{AuthAttributes, RuntimeSessionAuthenticator, RuntimeSessionPrincipalType};
use base64::Engine;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use unicode_normalization::UnicodeNormalization;

use crate::types::{
    AuthenticatedCallerPrincipal, ResolvedHttpBasicAuthStrategy, RouteStrategyAuthenticationResult,
};

/// Verifies one HTTP Basic credential against a resolved eve strategy.
pub fn authenticate_http_basic_strategy(
    authorization: &str,
    strategy: &ResolvedHttpBasicAuthStrategy,
) -> RouteStrategyAuthenticationResult {
    let Some((username, password)) = parse_basic_authorization_header(authorization) else {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    };
    let username_matches = timing_safe_string_equals(
        &normalize_credential(&username),
        &normalize_credential(&strategy.username),
    );
    let password_matches = timing_safe_string_equals(
        &normalize_credential(&password),
        &normalize_credential(&strategy.password),
    );
    // Evaluate both fixed-size comparisons before deciding whether either credential failed.
    if !(username_matches & password_matches) {
        return RouteStrategyAuthenticationResult::NotAuthenticated;
    }
    RouteStrategyAuthenticationResult::Authenticated(AuthenticatedCallerPrincipal {
        attributes: AuthAttributes::new(),
        authenticator: RuntimeSessionAuthenticator::HttpBasic,
        claims: AuthAttributes::new(),
        issuer: None,
        principal_id: strategy.username.clone(),
        principal_type: RuntimeSessionPrincipalType::User,
        subject: None,
    })
}

fn parse_basic_authorization_header(value: &str) -> Option<(String, String)> {
    let rest = value
        .get(..5)
        .filter(|scheme| scheme.eq_ignore_ascii_case("basic"))?;
    let _ = rest;
    let encoded = value[5..].trim_start();
    if encoded.is_empty() || !value[5..].starts_with(char::is_whitespace) {
        return None;
    }
    let decoded = decode_base64_lenient(encoded)?;
    let decoded = String::from_utf8_lossy(&decoded).into_owned();
    let separator = decoded.find(':')?;
    Some((
        decoded[..separator].to_string(),
        decoded[separator + 1..].to_string(),
    ))
}

/// Node's `Buffer.from(value, "base64")` ignores whitespace and accepts missing padding.
fn decode_base64_lenient(value: &str) -> Option<Vec<u8>> {
    let cleaned: String = value.chars().filter(|c| !c.is_whitespace()).collect();
    let trimmed = cleaned.trim_end_matches('=');
    let normalized: String = trimmed
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(normalized.as_bytes())
        .ok()
        .or_else(|| normalized.is_empty().then(Vec::new))
}

fn normalize_credential(value: &str) -> String {
    value.nfc().collect()
}

fn timing_safe_string_equals(left: &str, right: &str) -> bool {
    let left = Sha256::digest(left.as_bytes());
    let right = Sha256::digest(right.as_bytes());
    left.ct_eq(&right).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strategy() -> ResolvedHttpBasicAuthStrategy {
        ResolvedHttpBasicAuthStrategy {
            username: "agent".into(),
            password: "s3cret".into(),
        }
    }

    fn header(credentials: &str) -> String {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(credentials)
        )
    }

    #[test]
    fn verifies_credentials() {
        let ok = authenticate_http_basic_strategy(&header("agent:s3cret"), &strategy());
        let RouteStrategyAuthenticationResult::Authenticated(principal) = ok else {
            panic!("expected authenticated");
        };
        assert_eq!(principal.principal_id, "agent");
        assert_eq!(principal.principal_type, RuntimeSessionPrincipalType::User);
        assert_eq!(
            authenticate_http_basic_strategy(&header("agent:wrong"), &strategy()),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        assert_eq!(
            authenticate_http_basic_strategy(&header("other:s3cret"), &strategy()),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        assert_eq!(
            authenticate_http_basic_strategy("Bearer x", &strategy()),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        assert_eq!(
            authenticate_http_basic_strategy(&header("nocolon"), &strategy()),
            RouteStrategyAuthenticationResult::NotAuthenticated
        );
        assert!(matches!(
            authenticate_http_basic_strategy(
                &header("agent:s3cret").replacen("Basic", "BASIC", 1),
                &strategy()
            ),
            RouteStrategyAuthenticationResult::Authenticated(_)
        ));
    }

    #[test]
    fn normalizes_unicode_before_comparing() {
        let composed = "caf\u{e9}";
        let decomposed = "cafe\u{301}";
        let strategy = ResolvedHttpBasicAuthStrategy {
            username: composed.into(),
            password: composed.into(),
        };
        assert!(matches!(
            authenticate_http_basic_strategy(
                &header(&format!("{decomposed}:{decomposed}")),
                &strategy,
            ),
            RouteStrategyAuthenticationResult::Authenticated(_)
        ));
        for credentials in [
            format!("{decomposed}:wrong"),
            format!("wrong:{decomposed}"),
            "wrong:wrong".into(),
        ] {
            assert_eq!(
                authenticate_http_basic_strategy(&header(&credentials), &strategy),
                RouteStrategyAuthenticationResult::NotAuthenticated,
            );
        }
    }
}
