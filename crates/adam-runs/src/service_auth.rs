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
    let bounded = |s: &str| {
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':'))
    };
    if claims.iat > now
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
        .all(|s| bounded(s))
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
    if secret.len() < 32 {
        return Err(AuthError::Unauthenticated);
    }
    let now = chrono::Utc::now().timestamp().max(0) as u64;
    jsonwebtoken::encode(&jsonwebtoken::Header::new(Algorithm::HS256),&serde_json::json!({
        "iss":"adam","aud":"foundry-tools","sub":format!("foundry:{organization}:{conversation}"),"iat":now,"exp":now+60,
        "organization_id":organization,"conversation_id":conversation,"actor_id":actor,"session_id":session
    }),&jsonwebtoken::EncodingKey::from_secret(secret.as_bytes())).map_err(|_|AuthError::Unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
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
