//! Authenticated application-to-agent requests. This never grants browser or Run API access.
use crate::auth::AuthError;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceClaims {
    pub iss: String,
    pub aud: String,
    pub sub: String,
    pub exp: u64,
    pub iat: u64,
    pub organization_id: String,
    pub conversation_id: String,
    pub actor_id: String,
    pub tenant_id: String,
    pub project_id: String,
    /// External delegation remains bounded by its originating Foundry grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_grant_id: Option<String>,
}

fn bounded_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b':'))
}

pub fn verify_service_assertion(
    token: &str,
    secret: &str,
    audience: &str,
) -> Result<ServiceClaims, AuthError> {
    if secret.len() < 32 || token.len() > 4096 || audience.is_empty() {
        return Err(AuthError::Unauthenticated);
    }
    let mut validation = Validation::new(Algorithm::HS256);
    validation.set_issuer(&["foundry"]);
    validation.set_audience(&[audience]);
    validation.leeway = 0;
    let claims = decode::<ServiceClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .map_err(|_| AuthError::Unauthenticated)?
    .claims;
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    if claims
        .external_grant_id
        .as_ref()
        .is_some_and(|id| !bounded_identity(id))
        || claims.iat > now
        || claims.exp <= claims.iat
        || claims.exp - claims.iat > 90
        || ![
            &claims.organization_id,
            &claims.conversation_id,
            &claims.actor_id,
            &claims.tenant_id,
            &claims.project_id,
        ]
        .into_iter()
        .all(|s| bounded_identity(s))
        || claims.sub
            != format!(
                "foundry:{}:{}",
                claims.organization_id, claims.conversation_id
            )
    {
        return Err(AuthError::Unauthenticated);
    }
    Ok(claims)
}

pub fn sign_tool_assertion(
    secret: &str,
    organization: &str,
    conversation: &str,
    actor: &str,
    session: &str,
) -> Result<String, AuthError> {
    sign_tool_assertion_with_grant(secret, organization, conversation, actor, session, None)
}

/// Preserve the originating external grant for Foundry's live per-tool authorization.
pub fn sign_tool_assertion_with_grant(
    secret: &str,
    organization: &str,
    conversation: &str,
    actor: &str,
    session: &str,
    external_grant_id: Option<&str>,
) -> Result<String, AuthError> {
    if secret.len() < 32
        || ![organization, conversation, actor, session]
            .into_iter()
            .all(bounded_identity)
        || external_grant_id.is_some_and(|id| !bounded_identity(id))
    {
        return Err(AuthError::Unauthenticated);
    }
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    jsonwebtoken::encode(&jsonwebtoken::Header::new(Algorithm::HS256),&serde_json::json!({
        "iss":"adam","aud":"foundry-tools","sub":format!("foundry:{organization}:{conversation}"),"iat":now,"exp":now+60,
        "organization_id":organization,"conversation_id":conversation,"actor_id":actor,"session_id":session,"external_grant_id":external_grant_id
    }),&jsonwebtoken::EncodingKey::from_secret(secret.as_bytes())).map_err(|_|AuthError::Unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    #[test]
    fn tool_assertions_reject_invalid_identity_before_signing() {
        let key = "private-test-secret-at-least-32-bytes";
        for invalid in ["", "unsafe/identity", "identity\n", &"a".repeat(129)] {
            assert!(
                sign_tool_assertion_with_grant(
                    key,
                    invalid,
                    "conversation",
                    "actor",
                    "session",
                    None
                )
                .is_err()
            );
            assert!(
                sign_tool_assertion_with_grant(
                    key,
                    "org",
                    "conversation",
                    "actor",
                    "session",
                    Some(invalid)
                )
                .is_err()
            );
        }
        assert!(sign_tool_assertion(key, "org", "conversation", "actor", "").is_err());
    }

    #[test]
    fn authenticates_scoped_identity_and_rejects_wrong_scope_or_key() {
        let key = "private-test-secret-at-least-32-bytes";
        let now = chrono::Utc::now().timestamp() as u64;
        let claims = ServiceClaims {
            iss: "foundry".into(),
            aud: "adam-foundry".into(),
            sub: "foundry:org:conversation".into(),
            exp: now + 60,
            iat: now,
            organization_id: "org".into(),
            conversation_id: "conversation".into(),
            actor_id: "person".into(),
            tenant_id: "tenant".into(),
            project_id: "project".into(),
            external_grant_id: None,
        };
        let token = encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(key.as_bytes()),
        )
        .unwrap();
        assert_eq!(
            verify_service_assertion(&token, key, "adam-foundry")
                .unwrap()
                .actor_id,
            "person"
        );
        assert!(verify_service_assertion(&token, key, "adam-other").is_err());
        assert!(
            verify_service_assertion(
                &token,
                "another-private-test-secret-at-least-32",
                "adam-foundry"
            )
            .is_err()
        );
        let delegated = ServiceClaims {
            external_grant_id: Some("grant-uuid".into()),
            ..claims.clone()
        };
        let token = encode(
            &Header::new(Algorithm::HS256),
            &delegated,
            &EncodingKey::from_secret(key.as_bytes()),
        )
        .unwrap();
        assert_eq!(
            verify_service_assertion(&token, key, "adam-foundry")
                .unwrap()
                .external_grant_id
                .as_deref(),
            Some("grant-uuid")
        );
        let invalid_grant = ServiceClaims {
            external_grant_id: Some("unsafe/identity".into()),
            ..claims.clone()
        };
        let token = encode(
            &Header::new(Algorithm::HS256),
            &invalid_grant,
            &EncodingKey::from_secret(key.as_bytes()),
        )
        .unwrap();
        assert!(verify_service_assertion(&token, key, "adam-foundry").is_err());
        let token = sign_tool_assertion_with_grant(
            key,
            "org",
            "conversation",
            "person",
            "session",
            Some("grant-uuid"),
        )
        .unwrap();
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_audience(&["foundry-tools"]);
        validation.set_issuer(&["adam"]);
        let tool = decode::<serde_json::Value>(
            &token,
            &DecodingKey::from_secret(key.as_bytes()),
            &validation,
        )
        .unwrap();
        assert_eq!(tool.claims["external_grant_id"], "grant-uuid");
        let unsafe_claims = ServiceClaims {
            sub: "someone-else".into(),
            ..claims
        };
        let token = encode(
            &Header::new(Algorithm::HS256),
            &unsafe_claims,
            &EncodingKey::from_secret(key.as_bytes()),
        )
        .unwrap();
        assert!(verify_service_assertion(&token, key, "adam-foundry").is_err());
    }
}
