//! Google login uses explicit subject invitations and server-held, hashed sessions.
use crate::auth::JwksAuthorizer;
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::{path::Path, sync::Arc};
use subtle::ConstantTimeEq;

const LOGIN_COOKIE: &str = "__Host-adam-login";
const SESSION_COOKIE: &str = "__Host-adam-session";
#[derive(Clone)]
pub struct BrowserConfig {
    pub public_origin: String,
    pub client_id: String,
    pub client_secret: String,
}
#[derive(Clone)]
pub struct BrowserAuth {
    config: BrowserConfig,
    authorizer: Arc<JwksAuthorizer>,
    internal_token: String,
    pool: SqlitePool,
    client: reqwest::Client,
    login_attempts: Arc<tokio::sync::Mutex<std::collections::VecDeque<i64>>>,
    #[cfg(test)]
    token_endpoint: String,
}
#[derive(Debug)]
struct Failure(StatusCode);
impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        response(self.0, json!({"error":"browser authentication failed"}))
    }
}
type Result<T> = std::result::Result<T, Failure>;
fn denied() -> Failure {
    Failure(StatusCode::UNAUTHORIZED)
}
fn unavailable() -> Failure {
    Failure(StatusCode::SERVICE_UNAVAILABLE)
}
fn now() -> i64 {
    chrono::Utc::now().timestamp()
}
fn hash(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}
fn random() -> Result<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| unavailable())?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}
fn response(status: StatusCode, value: serde_json::Value) -> Response {
    let mut response = (status, Json(value)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}
fn cookie(headers: &HeaderMap, name: &str) -> Result<String> {
    let mut found = None;
    for raw in headers.get_all(header::COOKIE) {
        for part in raw.to_str().map_err(|_| denied())?.split(';') {
            if let Some((key, value)) = part.trim().split_once('=')
                && key == name
            {
                if found.is_some() || value.len() != 43 {
                    return Err(denied());
                }
                found = Some(value.to_owned());
            }
        }
    }
    found.ok_or_else(denied)
}
fn set_cookie(response: &mut Response, name: &str, value: &str, age: i64) {
    let value = format!("{name}={value}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age={age}");
    response
        .headers_mut()
        .append(header::SET_COOKIE, value.parse().unwrap());
}
impl BrowserAuth {
    pub async fn new(
        path: impl AsRef<Path>,
        config: BrowserConfig,
        authorizer: Arc<JwksAuthorizer>,
        internal_token: String,
    ) -> std::result::Result<Self, String> {
        let origin =
            url::Url::parse(&config.public_origin).map_err(|_| "invalid browser origin")?;
        if origin.scheme() != "https"
            || origin.host_str().is_none()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.query().is_some()
            || origin.fragment().is_some()
            || origin.path() != "/"
            || origin.origin().ascii_serialization() != config.public_origin
            || config.client_secret.is_empty()
            || internal_token.len() < 32
            || !authorizer.is_google_client(&config.client_id)
        {
            return Err(
                "browser login requires a canonical HTTPS origin, Google client and internal token"
                    .into(),
            );
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .busy_timeout(std::time::Duration::from_secs(5)),
            )
            .await
            .map_err(|_| "cannot open browser session store")?;
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS browser_logins (state_hash TEXT PRIMARY KEY, binding_hash TEXT NOT NULL, nonce TEXT NOT NULL, verifier TEXT NOT NULL, expires INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS browser_sessions (session_hash TEXT PRIMARY KEY, subject TEXT NOT NULL, csrf_token TEXT NOT NULL, expires INTEGER NOT NULL);").execute(&pool).await.map_err(|_| "cannot initialize browser session store")?;
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "cannot initialize browser client")?;
        Ok(Self {
            config,
            authorizer,
            internal_token,
            pool,
            client,
            login_attempts: Arc::new(tokio::sync::Mutex::new(std::collections::VecDeque::new())),
            #[cfg(test)]
            token_endpoint: "https://oauth2.googleapis.com/token".into(),
        })
    }
    pub(crate) async fn browser_subject(
        &self,
        headers: &HeaderMap,
        method: String,
        origin: Option<String>,
        csrf_token: Option<String>,
    ) -> std::result::Result<String, StatusCode> {
        self.session(
            headers,
            &SessionRequest {
                method,
                origin,
                csrf_token,
            },
        )
        .await
        .map(|v| v.0)
        .map_err(|e| e.0)
    }

    fn internal(&self, headers: &HeaderMap) -> Result<()> {
        let supplied = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(denied)?;
        if hash(supplied)
            .as_bytes()
            .ct_eq(hash(&self.internal_token).as_bytes())
            .unwrap_u8()
            != 1
        {
            return Err(denied());
        }
        Ok(())
    }
    async fn session(
        &self,
        headers: &HeaderMap,
        request: &SessionRequest,
    ) -> Result<(String, String)> {
        self.internal(headers)?;
        let token = cookie(headers, SESSION_COOKIE)?;
        let row = sqlx::query(
            "SELECT subject, csrf_token, expires FROM browser_sessions WHERE session_hash=?",
        )
        .bind(hash(&token))
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| unavailable())?
        .ok_or_else(denied)?;
        let subject: String = row.get("subject");
        let csrf: String = row.get("csrf_token");
        if row.get::<i64, _>("expires") <= now() || !self.authorizer.is_invited(&subject) {
            return Err(denied());
        }
        let safe = matches!(request.method.as_str(), "GET" | "HEAD" | "OPTIONS");
        if request
            .origin
            .as_deref()
            .is_some_and(|v| v != self.config.public_origin)
            || (!safe
                && (request.origin.as_deref() != Some(&self.config.public_origin)
                    || request.csrf_token.as_deref().is_none_or(|v| {
                        hash(v).as_bytes().ct_eq(hash(&csrf).as_bytes()).unwrap_u8() != 1
                    })))
        {
            return Err(Failure(StatusCode::FORBIDDEN));
        }
        Ok((subject, csrf))
    }
}
pub fn router(auth: BrowserAuth) -> Router {
    Router::new()
        .route("/internal/browser/login", post(login))
        .route("/internal/browser/callback", post(callback))
        .route("/internal/browser/session", post(session))
        .route("/internal/browser/logout", post(logout))
        .layer(axum::middleware::from_fn_with_state(
            auth.clone(),
            internal_guard,
        ))
        .with_state(auth)
}
async fn internal_guard(
    State(auth): State<BrowserAuth>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if let Err(error) = auth.internal(request.headers()) {
        return error.into_response();
    }
    let mut response = next.run(request).await;
    if response.status().is_client_error() || response.status().is_server_error() {
        response = Failure(response.status()).into_response();
    }
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}
async fn login(
    State(auth): State<BrowserAuth>,
    headers: HeaderMap,
    Json(_): Json<serde_json::Value>,
) -> Result<Response> {
    auth.internal(&headers)?;
    // A small deployment needs bounded anonymous login writes even before ingress limits.
    let mut attempts = auth.login_attempts.lock().await;
    while attempts
        .front()
        .is_some_and(|timestamp| *timestamp <= now() - 60)
    {
        attempts.pop_front();
    }
    if attempts.len() >= 60 {
        return Err(Failure(StatusCode::TOO_MANY_REQUESTS));
    }
    attempts.push_back(now());
    drop(attempts);
    let state = random()?;
    let binding = random()?;
    let nonce = random()?;
    let verifier = random()?;
    sqlx::query("DELETE FROM browser_logins WHERE expires<=?")
        .bind(now())
        .execute(&auth.pool)
        .await
        .map_err(|_| unavailable())?;
    sqlx::query("INSERT INTO browser_logins VALUES (?,?,?,?,?)")
        .bind(hash(&state))
        .bind(hash(&binding))
        .bind(&nonce)
        .bind(&verifier)
        .bind(now() + 600)
        .execute(&auth.pool)
        .await
        .map_err(|_| unavailable())?;
    let mut url = url::Url::parse("https://accounts.google.com/o/oauth2/v2/auth").unwrap();
    url.query_pairs_mut().extend_pairs([
        ("client_id", auth.config.client_id.as_str()),
        (
            "redirect_uri",
            &format!("{}/auth/callback", auth.config.public_origin),
        ),
        ("response_type", "code"),
        ("scope", "openid"),
        ("state", &state),
        ("nonce", &nonce),
        (
            "code_challenge",
            &URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
        ),
        ("code_challenge_method", "S256"),
    ]);
    let mut result = response(StatusCode::SEE_OTHER, json!({}));
    result
        .headers_mut()
        .insert(header::LOCATION, url.as_str().parse().unwrap());
    set_cookie(&mut result, LOGIN_COOKIE, &binding, 600);
    Ok(result)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Callback {
    code: String,
    state: String,
}
#[derive(Deserialize)]
struct TokenResponse {
    id_token: String,
}
async fn callback(
    State(auth): State<BrowserAuth>,
    headers: HeaderMap,
    Json(input): Json<Callback>,
) -> Result<Response> {
    auth.internal(&headers)?;
    let binding = cookie(&headers, LOGIN_COOKIE)?;
    if input.state.len() != 43 || input.code.is_empty() || input.code.len() > 4096 {
        return Err(denied());
    }
    // Atomic consumption precedes the provider exchange, so lost responses cannot replay codes.
    let row=sqlx::query("DELETE FROM browser_logins WHERE state_hash=? AND binding_hash=? AND expires>? RETURNING nonce,verifier").bind(hash(&input.state)).bind(hash(&binding)).bind(now()).fetch_optional(&auth.pool).await.map_err(|_| unavailable())?.ok_or_else(denied)?;
    let nonce: String = row.get("nonce");
    let verifier: String = row.get("verifier");
    #[cfg(test)]
    let endpoint = &auth.token_endpoint;
    #[cfg(not(test))]
    let endpoint = "https://oauth2.googleapis.com/token";
    let token = auth
        .client
        .post(endpoint)
        .form(&[
            ("client_id", auth.config.client_id.as_str()),
            ("client_secret", auth.config.client_secret.as_str()),
            ("code", &input.code),
            ("code_verifier", &verifier),
            ("grant_type", "authorization_code"),
            (
                "redirect_uri",
                &format!("{}/auth/callback", auth.config.public_origin),
            ),
        ])
        .send()
        .await
        .map_err(|_| unavailable())?;
    if !token.status().is_success() {
        return Err(denied());
    }
    let mut token = token;
    let mut bytes = Vec::new();
    while let Some(chunk) = token.chunk().await.map_err(|_| unavailable())? {
        if bytes.len() + chunk.len() > 65536 {
            return Err(denied());
        }
        bytes.extend_from_slice(&chunk);
    }
    let token: TokenResponse = serde_json::from_slice(&bytes).map_err(|_| denied())?;
    let (subject, expiry) = auth
        .authorizer
        .validate_login(&token.id_token, &nonce)
        .await
        .map_err(|_| denied())?;
    let expires = i64::try_from(expiry)
        .map_err(|_| denied())?
        .min(now() + 3600);
    if expires <= now() {
        return Err(denied());
    }
    let session = random()?;
    let csrf = random()?;
    sqlx::query("DELETE FROM browser_sessions WHERE expires<=?")
        .bind(now())
        .execute(&auth.pool)
        .await
        .map_err(|_| unavailable())?;
    sqlx::query("INSERT INTO browser_sessions VALUES (?,?,?,?)")
        .bind(hash(&session))
        .bind(subject)
        .bind(csrf)
        .bind(expires)
        .execute(&auth.pool)
        .await
        .map_err(|_| unavailable())?;
    let mut result = response(StatusCode::SEE_OTHER, json!({}));
    result
        .headers_mut()
        .insert(header::LOCATION, "/".parse().unwrap());
    set_cookie(&mut result, LOGIN_COOKIE, "", 0);
    set_cookie(&mut result, SESSION_COOKIE, &session, expires - now());
    Ok(result)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRequest {
    method: String,
    origin: Option<String>,
    csrf_token: Option<String>,
}
async fn session(
    State(auth): State<BrowserAuth>,
    headers: HeaderMap,
    Json(input): Json<SessionRequest>,
) -> Result<Response> {
    let (subject, csrf_token) = auth.session(&headers, &input).await?;
    Ok(response(
        StatusCode::OK,
        json!({"subject":subject,"csrf_token":csrf_token}),
    ))
}
async fn logout(
    State(auth): State<BrowserAuth>,
    headers: HeaderMap,
    Json(input): Json<SessionRequest>,
) -> Result<Response> {
    if input.method != "POST" {
        return Err(Failure(StatusCode::FORBIDDEN));
    }
    auth.session(&headers, &input).await?;
    sqlx::query("DELETE FROM browser_sessions WHERE session_hash=?")
        .bind(hash(&cookie(&headers, SESSION_COOKIE)?))
        .execute(&auth.pool)
        .await
        .map_err(|_| unavailable())?;
    let mut result = response(StatusCode::OK, json!({}));
    set_cookie(&mut result, SESSION_COOKIE, "", 0);
    Ok(result)
}

#[cfg(test)]
#[path = "browser_auth/tests.rs"]
mod tests;
