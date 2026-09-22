//! Vercel project identity visible to this process (`shared/vercel-project.ts`).
//!
//! OIDC tokens are decoded locally without signature verification: callers use the values as
//! stable identifiers (sandbox key derivation, credential routing), never to make
//! authentication decisions.

use base64::Engine;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};

/// Claims read from a Vercel OIDC token payload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VercelOidcTokenClaims {
    pub owner_id: Option<String>,
    pub project_id: Option<String>,
}

const VERCEL_OIDC_ISSUER: &str = "https://oidc.vercel.com";

/// Node's `base64url` decoder accepts padded and unpadded input alike.
const BASE64URL: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::URL_SAFE,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Whether `issuer` is Vercel's OIDC issuer (or a team-scoped issuer beneath it).
pub fn is_vercel_oidc_issuer(issuer: Option<&str>) -> bool {
    issuer.is_some_and(|issuer| {
        issuer == VERCEL_OIDC_ISSUER || issuer.starts_with(&format!("{VERCEL_OIDC_ISSUER}/"))
    })
}

/// Decodes the payload claims of a Vercel OIDC token. Values that are not decodable JWTs, or
/// that carry no recognized claims, decode to empty claims.
pub fn decode_vercel_oidc_token_claims(token: &str) -> VercelOidcTokenClaims {
    let Some(payload_segment) = token.split('.').nth(1).filter(|s| !s.is_empty()) else {
        return VercelOidcTokenClaims::default();
    };
    let Ok(bytes) = BASE64URL.decode(payload_segment) else {
        return VercelOidcTokenClaims::default();
    };
    let Ok(serde_json::Value::Object(payload)) = serde_json::from_slice(&bytes) else {
        return VercelOidcTokenClaims::default();
    };
    let string_claim = |name: &str| {
        payload
            .get(name)
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
    };
    VercelOidcTokenClaims {
        owner_id: string_claim("owner_id"),
        project_id: string_claim("project_id"),
    }
}

/// Resolves the Vercel project id visible to this process: `VERCEL_PROJECT_ID` when exposed,
/// otherwise the `project_id` claim of `VERCEL_OIDC_TOKEN`. Both exist at build time and at
/// deployed runtime and name the same project, so identifiers derived from this value agree
/// across the two phases.
pub fn resolve_vercel_project_id_from_environment() -> Option<String> {
    resolve_vercel_project_id_from(|name| std::env::var(name).ok())
}

/// [`resolve_vercel_project_id_from_environment`] over an injected environment lookup.
pub fn resolve_vercel_project_id_from(env: impl Fn(&str) -> Option<String>) -> Option<String> {
    if let Some(project_id) = env("VERCEL_PROJECT_ID")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    {
        return Some(project_id);
    }
    let token = env("VERCEL_OIDC_TOKEN")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())?;
    decode_vercel_oidc_token_claims(&token).project_id
}

/// Builds a syntactically valid, unsigned Vercel OIDC token for tests
/// (`internal/testing/vercel-oidc-token.ts`).
#[cfg(test)]
pub(crate) fn create_fake_vercel_oidc_token(claims: serde_json::Value) -> String {
    let encode = |value: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
    };
    format!(
        "{}.{}.signature",
        encode(&serde_json::json!({ "alg": "none" })),
        encode(&claims)
    )
}

/// eve `shared/vercel-project.test.ts`.
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| {
            pairs
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        }
    }

    #[test]
    fn decodes_owner_and_project_claims() {
        let claims = decode_vercel_oidc_token_claims(&create_fake_vercel_oidc_token(
            json!({ "owner_id": "team_1", "project_id": "prj_123" }),
        ));
        assert_eq!(
            claims,
            VercelOidcTokenClaims {
                owner_id: Some("team_1".into()),
                project_id: Some("prj_123".into()),
            }
        );
    }

    #[test]
    fn decodes_missing_or_non_string_claims_as_undefined_fields() {
        assert_eq!(
            decode_vercel_oidc_token_claims(&create_fake_vercel_oidc_token(
                json!({ "project_id": 42 })
            )),
            VercelOidcTokenClaims::default()
        );
    }

    #[test]
    fn decodes_values_that_are_not_jwts_to_empty_claims() {
        let b64 = |s: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(s);
        for token in [
            "not-a-jwt".to_string(),
            "a.!!!.c".to_string(),
            format!("a.{}.c", b64("[]")),
            format!("a.{}.c", b64("null")),
        ] {
            assert_eq!(
                decode_vercel_oidc_token_claims(&token),
                VercelOidcTokenClaims::default(),
                "{token}"
            );
        }
    }

    #[test]
    fn prefers_the_vercel_project_id_env_var() {
        let token = create_fake_vercel_oidc_token(json!({ "project_id": "prj_token" }));
        let env = env_of(&[
            ("VERCEL_PROJECT_ID", "prj_env"),
            ("VERCEL_OIDC_TOKEN", &token),
        ]);
        assert_eq!(
            resolve_vercel_project_id_from(env).as_deref(),
            Some("prj_env")
        );
    }

    #[test]
    fn falls_back_to_the_oidc_token_project_claim() {
        let token = create_fake_vercel_oidc_token(json!({ "project_id": "prj_token" }));
        let env = env_of(&[("VERCEL_PROJECT_ID", ""), ("VERCEL_OIDC_TOKEN", &token)]);
        assert_eq!(
            resolve_vercel_project_id_from(env).as_deref(),
            Some("prj_token")
        );
    }

    #[test]
    fn returns_undefined_when_neither_source_names_a_project() {
        let env = env_of(&[("VERCEL_PROJECT_ID", ""), ("VERCEL_OIDC_TOKEN", "")]);
        assert_eq!(resolve_vercel_project_id_from(env), None);
    }

    #[test]
    fn recognizes_the_vercel_oidc_issuer_and_team_issuers() {
        assert!(is_vercel_oidc_issuer(Some("https://oidc.vercel.com")));
        assert!(is_vercel_oidc_issuer(Some("https://oidc.vercel.com/team")));
        assert!(!is_vercel_oidc_issuer(Some("https://oidc.vercel.com.evil")));
        assert!(!is_vercel_oidc_issuer(None));
    }
}
