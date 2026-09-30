//! Explicit trusted Compose identity. Never enabled implicitly by a missing OIDC config.
use crate::auth::{Action, AuthError, Authorizer, Grant, Principal, grant_allows};
use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqlitePool};
use subtle::ConstantTimeEq;

#[derive(Clone)]
pub struct LocalAuthorizer {
    subject: String,
    token: String,
    grants: Vec<Grant>,
}
impl LocalAuthorizer {
    pub fn new(subject: String, token: String, grants: Vec<Grant>) -> Result<Self, &'static str> {
        if subject.is_empty()
            || token.len() < 32
            || !grants.iter().any(|g| g.subject == subject)
            || grants.iter().any(|g| {
                g.subject.is_empty()
                    || g.tenant_id.is_empty()
                    || g.project_id.is_empty()
                    || g.roles.iter().any(|r| {
                        !matches!(
                            r.as_str(),
                            "reader"
                                | "contributor"
                                | "operator"
                                | "release"
                                | "approver"
                                | "routine-policy"
                        )
                    })
            })
        {
            return Err("local identity requires an invited subject and a 32-byte token");
        }
        Ok(Self {
            subject,
            token,
            grants,
        })
    }
    pub fn authenticate(&self, headers: &HeaderMap) -> Result<Principal, AuthError> {
        let supplied = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or(AuthError::Unauthenticated)?;
        if !equal(supplied, &self.token) {
            return Err(AuthError::Unauthenticated);
        }
        Ok(Principal {
            actor_id: self.subject.clone(),
        })
    }
}
#[async_trait]
impl Authorizer for LocalAuthorizer {
    async fn authorize(
        &self,
        headers: &HeaderMap,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<Principal, AuthError> {
        let principal = self.authenticate(headers)?;
        self.authorize_subject(&principal.actor_id, tenant, project, action)
            .await?;
        Ok(principal)
    }
    async fn authorize_subject(
        &self,
        subject: &str,
        tenant: &str,
        project: &str,
        action: Action,
    ) -> Result<(), AuthError> {
        if subject == self.subject && grant_allows(&self.grants, subject, tenant, project, action) {
            Ok(())
        } else {
            Err(AuthError::Forbidden)
        }
    }
}
pub fn validate_origin(value: &str) -> Result<(), &'static str> {
    let url = url::Url::parse(value).map_err(|_| "invalid local origin")?;
    if url.scheme() != "http"
        || !matches!(
            url.host_str(),
            Some("foundry.localhost" | "local.localhost")
        )
        || url.origin().ascii_serialization() != value
    {
        return Err("local identity requires an isolated Foundry or Local HTTP origin");
    }
    Ok(())
}
fn hash(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}
fn equal(a: &str, b: &str) -> bool {
    hash(a).as_bytes().ct_eq(hash(b).as_bytes()).unwrap_u8() == 1
}
fn random() -> Result<String, StatusCode> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}
fn cookie(headers: &HeaderMap, name: &str) -> Result<String, StatusCode> {
    let mut values = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|v| v.trim().strip_prefix(&format!("{name}=")));
    let value = values
        .next()
        .filter(|v| v.len() == 43)
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if values.next().is_some() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(value.into())
}
#[derive(Clone)]
pub struct LocalBrowser {
    identity: LocalAuthorizer,
    origin: String,
    internal: String,
    pool: SqlitePool,
    cookie_name: String,
    session_ttl: u32,
}
impl LocalBrowser {
    pub async fn new(
        identity: LocalAuthorizer,
        origin: String,
        internal: String,
        pool: SqlitePool,
    ) -> Result<Self, &'static str> {
        validate_origin(&origin)?;
        if internal.len() < 32 || equal(&internal, &identity.token) {
            return Err("local browser requires a distinct service token");
        }
        sqlx::query("CREATE TABLE IF NOT EXISTS local_browser_sessions (hash TEXT PRIMARY KEY, csrf TEXT NOT NULL, expires INTEGER NOT NULL)").execute(&pool).await.map_err(|_| "local session initialization failed")?;
        let cookie_name = format!("adam-local-{}", &hash(&origin)[..12]);
        Ok(Self {
            cookie_name,
            session_ttl: 3600,
            identity,
            origin,
            internal,
            pool,
        })
    }
    /// Trusted installation setting, primarily for disposable expiry conformance fixtures.
    pub fn with_session_ttl(mut self, seconds: u32) -> Result<Self, &'static str> {
        if !(30..=3600).contains(&seconds) {
            return Err("local session TTL must be 30..3600 seconds");
        }
        self.session_ttl = seconds;
        Ok(self)
    }
    pub(crate) async fn browser_subject(
        &self,
        headers: &HeaderMap,
        method: String,
        origin: Option<String>,
        csrf_token: Option<String>,
    ) -> Result<String, StatusCode> {
        verified(
            self,
            headers,
            &Session {
                method,
                origin,
                csrf_token,
            },
        )
        .await?;
        Ok(self.identity.subject.clone())
    }

    fn internal(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let supplied = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or(StatusCode::UNAUTHORIZED)?;
        if !equal(supplied, &self.internal) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(())
    }
}
pub fn router(auth: LocalBrowser) -> Router {
    Router::new()
        .route("/internal/browser/login", post(login))
        .route("/internal/browser/session", post(session))
        .route("/internal/browser/logout", post(logout))
        .with_state(auth)
}
fn reply(value: Value) -> Response {
    let mut response = Json(value).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}
fn session_cookie(response: &mut Response, name: &str, value: &str, age: u32) {
    response.headers_mut().insert(
        header::SET_COOKIE,
        format!("{name}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={age}")
            .parse()
            .unwrap(),
    );
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    token: String,
    origin: String,
}
async fn login(
    State(auth): State<LocalBrowser>,
    headers: HeaderMap,
    Json(input): Json<Login>,
) -> Result<Response, StatusCode> {
    auth.internal(&headers)?;
    if input.origin != auth.origin || !equal(&input.token, &auth.identity.token) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let session = random()?;
    let csrf = random()?;
    sqlx::query("DELETE FROM local_browser_sessions WHERE expires<=?")
        .bind(chrono::Utc::now().timestamp())
        .execute(&auth.pool)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    sqlx::query("INSERT INTO local_browser_sessions VALUES (?,?,?)")
        .bind(hash(&session))
        .bind(&csrf)
        .bind(chrono::Utc::now().timestamp() + i64::from(auth.session_ttl))
        .execute(&auth.pool)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let mut response = reply(json!({"subject": auth.identity.subject, "csrf_token":csrf}));
    session_cookie(&mut response, &auth.cookie_name, &session, auth.session_ttl);
    Ok(response)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Session {
    method: String,
    origin: Option<String>,
    csrf_token: Option<String>,
}
async fn verified(
    auth: &LocalBrowser,
    headers: &HeaderMap,
    input: &Session,
) -> Result<String, StatusCode> {
    auth.internal(headers)?;
    let row = sqlx::query("SELECT csrf FROM local_browser_sessions WHERE hash=? AND expires>?")
        .bind(hash(&cookie(headers, &auth.cookie_name)?))
        .bind(chrono::Utc::now().timestamp())
        .fetch_optional(&auth.pool)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let csrf: String = row.get("csrf");
    if input.origin.as_deref().is_some_and(|v| v != auth.origin)
        || (!matches!(input.method.as_str(), "GET" | "HEAD")
            && (input.origin.as_deref() != Some(&auth.origin)
                || input.csrf_token.as_deref().is_none_or(|v| !equal(v, &csrf))))
    {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(csrf)
}
async fn session(
    State(auth): State<LocalBrowser>,
    headers: HeaderMap,
    Json(input): Json<Session>,
) -> Result<Response, StatusCode> {
    let csrf = verified(&auth, &headers, &input).await?;
    Ok(reply(
        json!({"subject":auth.identity.subject,"csrf_token":csrf}),
    ))
}
async fn logout(
    State(auth): State<LocalBrowser>,
    headers: HeaderMap,
    Json(input): Json<Session>,
) -> Result<Response, StatusCode> {
    if input.method != "POST" {
        return Err(StatusCode::FORBIDDEN);
    }
    verified(&auth, &headers, &input).await?;
    sqlx::query("DELETE FROM local_browser_sessions WHERE hash=?")
        .bind(hash(&cookie(&headers, &auth.cookie_name)?))
        .execute(&auth.pool)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let mut response = reply(json!({}));
    session_cookie(&mut response, &auth.cookie_name, "", 0);
    Ok(response)
}
