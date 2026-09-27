use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::http::{HeaderMap, header};
use jsonwebtoken::jwk::{Jwk, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::Deserialize;
use thiserror::Error;
use tokio::sync::RwLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Read,
    Feedback,
    Submit,
    Update,
    Release,
    Accept,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub actor_id: String,
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("authentication required")]
    Unauthenticated,
    #[error("project access denied")]
    Forbidden,
    #[error("identity provider unavailable")]
    Unavailable,
}

#[async_trait]
pub trait Authorizer: Send + Sync {
    async fn authorize(
        &self,
        headers: &HeaderMap,
        tenant_id: &str,
        project_id: &str,
        action: Action,
    ) -> Result<Principal, AuthError>;

    async fn authorize_subject(
        &self,
        _subject: &str,
        _tenant_id: &str,
        _project_id: &str,
        _action: Action,
    ) -> Result<(), AuthError> {
        Err(AuthError::Forbidden)
    }
}

/// An explicit invite list. A valid OIDC token alone grants no project access.
#[derive(Clone, Debug, Deserialize)]
pub struct Grant {
    pub subject: String,
    pub tenant_id: String,
    pub project_id: String,
    pub roles: Vec<String>,
}

#[derive(Deserialize)]
struct Claims {
    sub: String,
    #[serde(default)]
    nonce: Option<String>,
    exp: u64,
    aud: serde_json::Value,
    #[serde(default)]
    azp: Option<String>,
}

struct CachedKeys {
    fetched_at: Option<Instant>,
    keys: HashMap<String, Jwk>,
}

#[derive(Clone)]
pub struct JwksAuthorizer {
    issuer: String,
    audience: String,
    jwks_url: String,
    grants: Arc<Vec<Grant>>,
    keys: Arc<RwLock<CachedKeys>>,
    client: reqwest::Client,
}

impl JwksAuthorizer {
    pub fn new(
        issuer: String,
        audience: String,
        jwks_url: String,
        grants: Vec<Grant>,
    ) -> Result<Self, &'static str> {
        let url = url::Url::parse(&jwks_url).map_err(|_| "invalid JWKS URL")?;
        if url.scheme() != "https" || url.host_str().is_none() {
            return Err("JWKS URL must use HTTPS");
        }
        let issuer_url = url::Url::parse(&issuer).map_err(|_| "invalid OIDC issuer URL")?;
        if issuer_url.scheme() != "https"
            || issuer_url.host_str().is_none()
            || issuer_url.username() != ""
            || issuer_url.password().is_some()
            || issuer_url.query().is_some()
            || issuer_url.fragment().is_some()
            || audience.is_empty()
        {
            return Err("OIDC issuer must be HTTPS and audience must be set");
        }
        if grants.iter().any(|g| {
            g.subject.is_empty()
                || g.tenant_id.is_empty()
                || g.project_id.is_empty()
                || g.roles.iter().any(|role| {
                    !matches!(
                        role.as_str(),
                        "reader"
                            | "contributor"
                            | "operator"
                            | "release"
                            | "approver"
                            | "routine-policy"
                    )
                })
        }) {
            return Err("invalid grant");
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "cannot build JWKS client")?;
        Ok(Self {
            issuer,
            audience,
            jwks_url,
            grants: Arc::new(grants),
            keys: Arc::new(RwLock::new(CachedKeys {
                fetched_at: None,
                keys: HashMap::new(),
            })),
            client,
        })
    }

    /// Fails startup if the configured identity provider cannot supply usable keys.
    pub async fn preflight(&self) -> Result<(), AuthError> {
        let mut cache = self.keys.write().await;
        self.refresh_keys(&mut cache).await
    }

    // This is HTTP authentication cache lifetime, outside deterministic workflow execution.
    #[allow(clippy::disallowed_methods)]
    async fn refresh_keys(&self, cache: &mut CachedKeys) -> Result<(), AuthError> {
        let response = self
            .client
            .get(&self.jwks_url)
            .send()
            .await
            .map_err(|_| AuthError::Unavailable)?;
        if !response.status().is_success() {
            return Err(AuthError::Unavailable);
        }
        let bytes = response.bytes().await.map_err(|_| AuthError::Unavailable)?;
        if bytes.len() > 256 * 1024 {
            return Err(AuthError::Unavailable);
        }
        let set: JwkSet = serde_json::from_slice(&bytes).map_err(|_| AuthError::Unavailable)?;
        let keys: HashMap<String, Jwk> = set
            .keys
            .into_iter()
            .filter_map(|key| key.common.key_id.clone().map(|kid| (kid, key)))
            .collect();
        if keys.is_empty() {
            return Err(AuthError::Unavailable);
        }
        cache.keys = keys;
        cache.fetched_at = Some(Instant::now());
        Ok(())
    }

    // This is HTTP authentication cache lifetime, outside deterministic workflow execution.
    #[allow(clippy::disallowed_methods)]
    async fn key(&self, kid: &str) -> Result<Jwk, AuthError> {
        {
            let cache = self.keys.read().await;
            if cache
                .fetched_at
                .is_some_and(|at| at.elapsed() < Duration::from_secs(300))
                && let Some(key) = cache.keys.get(kid)
            {
                return Ok(key.clone());
            }
        }
        let mut cache = self.keys.write().await;
        if cache
            .fetched_at
            .is_some_and(|at| at.elapsed() < Duration::from_secs(300))
            && let Some(key) = cache.keys.get(kid)
        {
            return Ok(key.clone());
        }
        self.refresh_keys(&mut cache).await?;
        cache
            .keys
            .get(kid)
            .cloned()
            .ok_or(AuthError::Unauthenticated)
    }

    /// Verifies a conversational caller and checks that someone explicitly invited
    /// this subject to at least one project. No project action is granted by this method.
    pub async fn authenticate_invited(&self, headers: &HeaderMap) -> Result<Principal, AuthError> {
        let actor_id = self.verified_subject(headers).await?;
        if !self.grants.iter().any(|grant| grant.subject == actor_id) {
            return Err(AuthError::Forbidden);
        }
        Ok(Principal { actor_id })
    }

    #[cfg(test)]
    #[allow(clippy::disallowed_methods)] // Authentication cache time, not a workflow clock.
    pub(crate) async fn seed_key(&self, key: Jwk) {
        let mut cache = self.keys.write().await;
        cache.keys.insert(key.common.key_id.clone().unwrap(), key);
        cache.fetched_at = Some(Instant::now());
    }

    pub fn is_invited(&self, subject: &str) -> bool {
        self.grants.iter().any(|grant| grant.subject == subject)
    }

    pub fn is_google_client(&self, client_id: &str) -> bool {
        self.issuer == "https://accounts.google.com"
            && self.audience == client_id
            && self.jwks_url == "https://www.googleapis.com/oauth2/v3/certs"
    }

    pub async fn validate_login(
        &self,
        token: &str,
        nonce: &str,
    ) -> Result<(String, u64), AuthError> {
        let claims = self.verified_claims(token, true).await?;
        let audience_matches = claims.aud == serde_json::Value::String(self.audience.clone())
            || claims.aud == serde_json::json!([self.audience]);
        if claims.nonce.as_deref() != Some(nonce)
            || !self.is_invited(&claims.sub)
            || !audience_matches
            || claims
                .azp
                .as_deref()
                .is_some_and(|azp| azp != self.audience)
        {
            return Err(AuthError::Unauthenticated);
        }
        Ok((claims.sub, claims.exp))
    }

    async fn verified_subject(&self, headers: &HeaderMap) -> Result<String, AuthError> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .filter(|value| !value.is_empty())
            .ok_or(AuthError::Unauthenticated)?;
        Ok(self.verified_claims(token, false).await?.sub)
    }

    async fn verified_claims(&self, token: &str, strict_time: bool) -> Result<Claims, AuthError> {
        let header = decode_header(token).map_err(|_| AuthError::Unauthenticated)?;
        if !matches!(header.alg, Algorithm::RS256 | Algorithm::ES256) {
            return Err(AuthError::Unauthenticated);
        }
        let kid = header.kid.ok_or(AuthError::Unauthenticated)?;
        let key = self.key(&kid).await?;
        let decoding_key = DecodingKey::from_jwk(&key).map_err(|_| AuthError::Unauthenticated)?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[&self.audience]);
        validation.validate_nbf = true;
        if strict_time {
            validation.leeway = 0;
        }
        validation.required_spec_claims.insert("sub".to_string());
        let claims = decode::<Claims>(token, &decoding_key, &validation)
            .map_err(|_| AuthError::Unauthenticated)?
            .claims;
        if claims.sub.is_empty() {
            return Err(AuthError::Unauthenticated);
        }
        Ok(claims)
    }
}

#[async_trait]
impl Authorizer for JwksAuthorizer {
    async fn authorize_subject(
        &self,
        subject: &str,
        tenant_id: &str,
        project_id: &str,
        action: Action,
    ) -> Result<(), AuthError> {
        if grant_allows(&self.grants, subject, tenant_id, project_id, action) {
            Ok(())
        } else {
            Err(AuthError::Forbidden)
        }
    }
    async fn authorize(
        &self,
        headers: &HeaderMap,
        tenant_id: &str,
        project_id: &str,
        action: Action,
    ) -> Result<Principal, AuthError> {
        let actor_id = self.verified_subject(headers).await?;
        let allowed = grant_allows(&self.grants, &actor_id, tenant_id, project_id, action);
        if !allowed {
            return Err(AuthError::Forbidden);
        }
        Ok(Principal { actor_id })
    }
}

pub(crate) fn grant_allows(
    grants: &[Grant],
    subject: &str,
    tenant: &str,
    project: &str,
    action: Action,
) -> bool {
    grants.iter().any(|grant| {
        grant.subject == subject
            && grant.tenant_id == tenant
            && grant.project_id == project
            && grant.roles.iter().any(|role| match action {
                Action::Read => matches!(
                    role.as_str(),
                    "reader"
                        | "contributor"
                        | "operator"
                        | "release"
                        | "approver"
                        | "routine-policy"
                ),
                Action::Feedback | Action::Submit => {
                    matches!(role.as_str(), "contributor" | "operator")
                }
                Action::Update => role == "operator",
                Action::Release => role == "release",
                Action::Accept => matches!(role.as_str(), "approver" | "routine-policy"),
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn submission_requires_a_contributor_or_operator_in_the_same_project() {
        for role in [
            "reader",
            "release",
            "approver",
            "routine-policy",
            "contributor",
            "operator",
        ] {
            let grants = vec![Grant {
                subject: "alice".into(),
                tenant_id: "tenant".into(),
                project_id: "project".into(),
                roles: vec![role.into()],
            }];
            assert_eq!(
                grant_allows(&grants, "alice", "tenant", "project", Action::Submit),
                matches!(role, "contributor" | "operator")
            );
            assert!(!grant_allows(
                &grants,
                "alice",
                "tenant",
                "other",
                Action::Submit
            ));
        }
    }

    #[test]
    fn grants_are_invite_only_and_project_scoped() {
        let grants = vec![Grant {
            subject: "alice".into(),
            tenant_id: "tenant-a".into(),
            project_id: "project-a".into(),
            roles: vec!["contributor".into()],
        }];
        assert!(grant_allows(
            &grants,
            "alice",
            "tenant-a",
            "project-a",
            Action::Read
        ));
        assert!(grant_allows(
            &grants,
            "alice",
            "tenant-a",
            "project-a",
            Action::Feedback
        ));
        assert!(!grant_allows(
            &grants,
            "alice",
            "tenant-a",
            "project-a",
            Action::Update
        ));
        assert!(!grant_allows(
            &grants,
            "alice",
            "tenant-b",
            "project-a",
            Action::Feedback
        ));
        assert!(!grant_allows(
            &grants,
            "bob",
            "tenant-a",
            "project-a",
            Action::Read
        ));
    }

    #[test]
    fn oidc_issuer_must_be_https_without_url_credentials_or_query() {
        for issuer in [
            "http://issuer.example",
            "https://user@issuer.example",
            "https://issuer.example/?mode=dev",
            "https://issuer.example/#x",
        ] {
            assert!(
                JwksAuthorizer::new(
                    issuer.into(),
                    "aud".into(),
                    "https://issuer.example/jwks".into(),
                    vec![]
                )
                .is_err()
            );
        }
        assert!(
            JwksAuthorizer::new(
                "https://issuer.example".into(),
                "aud".into(),
                "https://issuer.example/jwks".into(),
                vec![]
            )
            .is_ok()
        );
    }
}
