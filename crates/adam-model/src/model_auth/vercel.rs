//! Vercel account sessions for AI Gateway access (`internal/model-auth/vercel.ts`).

use std::path::Path;
use std::time::Duration;

use adam_protocol::JsonValue;
use serde_json::Map;

use super::http_json::{AUTH_JSON_MAX_BYTES, AUTH_JSON_TIMEOUT, auth_client, auth_json};
use super::store::{ModelSecrets, VercelSession};
use super::{ModelAuthError, ModelAuthResult};

/// eve's Vercel OAuth client for model access.
pub const VERCEL_MODEL_CLIENT_ID: &str = "cl_HYyOPBNtFMfHhaUn9L4QPfTZz6TP47bp";
/// The Vercel OAuth issuer.
pub const VERCEL_OAUTH_ISSUER: &str = "https://vercel.com";
/// Selects the AI Gateway team an account credential bills.
pub const VERCEL_TEAM_HEADER: &str = "x-vercel-ai-gateway-team";
/// Larger cap for Vercel REST responses (`VERCEL_API_MAX_BYTES`).
pub const VERCEL_API_MAX_BYTES: usize = 8 * 1024 * 1024;

/// Milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

/// The device and token endpoints (`vercelOAuthEndpoints`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VercelOAuthEndpoints {
    pub device: String,
    pub token: String,
}

fn origin(url: &reqwest::Url) -> String {
    url.origin().ascii_serialization()
}

/// `vercelOAuthEndpoints`: discovers the endpoints from `issuer`, accepting only the issuer's
/// own origin or `https://api.vercel.com`, and never embedded credentials.
pub async fn vercel_oauth_endpoints(issuer: &str) -> ModelAuthResult<VercelOAuthEndpoints> {
    let metadata = auth_json(
        auth_client().get(format!("{issuer}/.well-known/openid-configuration")),
        AUTH_JSON_MAX_BYTES,
        AUTH_JSON_TIMEOUT,
        None,
    )
    .await?;
    let issuer_origin = reqwest::Url::parse(issuer)
        .map(|url| origin(&url))
        .unwrap_or_default();
    let endpoint = |value: Option<&JsonValue>| -> ModelAuthResult<String> {
        let url = value
            .and_then(JsonValue::as_str)
            .and_then(|value| reqwest::Url::parse(value).ok());
        match url {
            Some(url)
                if (origin(&url) == issuer_origin || origin(&url) == "https://api.vercel.com")
                    && url.username().is_empty()
                    && url.password().is_none() =>
            {
                Ok(url.to_string())
            }
            _ => Err(ModelAuthError::message(
                "Vercel returned an unexpected OAuth endpoint. Retry /login.",
            )),
        }
    };
    Ok(VercelOAuthEndpoints {
        device: endpoint(metadata.get("device_authorization_endpoint"))?,
        token: endpoint(metadata.get("token_endpoint"))?,
    })
}

/// `sessionFromToken`: a session from a token response, keeping the previous refresh token and
/// team when the provider does not rotate them.
pub fn session_from_token(
    value: &Map<String, JsonValue>,
    previous: Option<&VercelSession>,
    now_ms: u64,
) -> ModelAuthResult<VercelSession> {
    if value.get("error").is_some_and(JsonValue::is_string) {
        return Err(ModelAuthError::message(
            "Vercel login expired. Retry /login.",
        ));
    }
    let access_token = value.get("access_token").and_then(JsonValue::as_str);
    let expires_in = value
        .get("expires_in")
        .and_then(JsonValue::as_f64)
        .filter(|seconds| seconds.is_finite() && *seconds > 0.0);
    let (Some(access_token), Some(expires_in)) = (access_token, expires_in) else {
        return Err(ModelAuthError::message(
            "Vercel did not return a usable token. Retry /login.",
        ));
    };
    let refresh_token = value
        .get("refresh_token")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .or_else(|| previous.map(|previous| previous.refresh_token.clone()))
        .ok_or_else(|| {
            ModelAuthError::message("Vercel did not return a refresh token. Retry /login.")
        })?;
    Ok(VercelSession {
        access_token: access_token.to_string(),
        refresh_token,
        expires_at: now_ms + (expires_in * 1000.0) as u64,
        team_id: previous.map(|p| p.team_id.clone()).unwrap_or_default(),
        team_name: previous.map(|p| p.team_name.clone()).unwrap_or_default(),
    })
}

/// A cross-process lock held as a directory (eve's `mkdir` lock), removed on drop.
pub(crate) struct DirectoryLock(std::path::PathBuf);

impl DirectoryLock {
    /// Acquires `path`, breaking a lock older than `stale` and giving up after `wait`.
    pub(crate) async fn acquire(
        path: &Path,
        stale: Duration,
        wait: Duration,
        busy: &str,
    ) -> ModelAuthResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|_| ModelAuthError::message(busy.to_string()))?;
        }
        let deadline = std::time::Instant::now() + wait;
        loop {
            match std::fs::create_dir(path) {
                Ok(()) => return Ok(Self(path.to_path_buf())),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let age = std::fs::metadata(path)
                        .and_then(|meta| meta.modified())
                        .ok()
                        .and_then(|modified| modified.elapsed().ok());
                    if age.is_some_and(|age| age > stale) {
                        let _ = std::fs::remove_dir_all(path);
                        continue;
                    }
                    if std::time::Instant::now() >= deadline {
                        return Err(ModelAuthError::message(busy.to_string()));
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(_) => return Err(ModelAuthError::message(busy.to_string())),
            }
        }
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `resolveVercelSession`: the stored session, refreshed under a cross-process lock when it is
/// within a minute of expiry or its access token was just rejected.
pub async fn resolve_vercel_session(
    secrets: &ModelSecrets,
    home: Option<&Path>,
    issuer: &str,
    rejected_token: Option<&str>,
) -> ModelAuthResult<VercelSession> {
    let usable = |session: &VercelSession| {
        session.expires_at > now_ms() + 60_000
            && Some(session.access_token.as_str()) != rejected_token
    };
    let signed_out = || ModelAuthError::message("Sign in to Vercel with /login.");
    let session = secrets
        .read_vercel_session(VERCEL_MODEL_CLIENT_ID)
        .await?
        .ok_or_else(signed_out)?;
    if usable(&session) {
        return Ok(session);
    }
    let home = home.ok_or_else(|| {
        ModelAuthError::message(
            "Vercel credentials are busy. Close other adam sessions and retry /login.",
        )
    })?;
    let _lock = DirectoryLock::acquire(
        &home.join(".adam").join("auth").join("vercel-refresh.lock"),
        Duration::from_secs(300),
        Duration::from_secs(35),
        "Vercel credentials are busy. Close other adam sessions and retry /login.",
    )
    .await?;
    let session = secrets
        .read_vercel_session(VERCEL_MODEL_CLIENT_ID)
        .await?
        .ok_or_else(signed_out)?;
    if usable(&session) {
        return Ok(session);
    }
    let endpoints = vercel_oauth_endpoints(issuer).await?;
    let token = auth_json(
        auth_client().post(&endpoints.token).form(&[
            ("client_id", VERCEL_MODEL_CLIENT_ID),
            ("grant_type", "refresh_token"),
            ("refresh_token", session.refresh_token.as_str()),
        ]),
        AUTH_JSON_MAX_BYTES,
        AUTH_JSON_TIMEOUT,
        None,
    )
    .await?;
    let session = session_from_token(&token, Some(&session), now_ms())?;
    secrets
        .write_vercel_session(&session, VERCEL_MODEL_CLIENT_ID)
        .await?;
    Ok(session)
}

/// `validateVercelAccess`: confirms the account can use AI Gateway for `team_id`.
pub async fn validate_vercel_access(token: &str, team_id: &str) -> ModelAuthResult<()> {
    let url = reqwest::Url::parse_with_params(
        "https://ai-gateway.vercel.sh/coding-agent/v1/credits",
        &[("teamId", team_id)],
    )
    .map_err(|_| ModelAuthError::message("Invalid Vercel team."))?;
    let value = auth_json(
        auth_client().get(url).bearer_auth(token),
        AUTH_JSON_MAX_BYTES,
        AUTH_JSON_TIMEOUT,
        None,
    )
    .await?;
    if value.get("error").is_some_and(|error| !error.is_null()) {
        return Err(ModelAuthError::message(
            "Vercel could not authorize AI Gateway for this team. Choose another team or connection in /login.",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    //! Port of `internal/model-auth/vercel.test.ts`.

    use std::sync::Arc;

    use serde_json::json;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::model_auth::store::MemoryModelSecretStore;

    async fn issuer() -> MockServer {
        let server = MockServer::start().await;
        let token = format!("{}/login/oauth/token", server.uri());
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "device_authorization_endpoint": format!("{}/login/oauth/device-authorization", server.uri()),
                "token_endpoint": token,
            })))
            .mount(&server)
            .await;
        server
    }

    fn home() -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "adam-vercel-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    async fn stored(secrets: &ModelSecrets, access: &str, expires_at: u64) {
        secrets
            .write_vercel_session(
                &VercelSession {
                    access_token: access.into(),
                    refresh_token: "refresh".into(),
                    expires_at,
                    team_id: "team_a".into(),
                    team_name: "Alice".into(),
                },
                VERCEL_MODEL_CLIENT_ID,
            )
            .await
            .unwrap();
    }

    /// "refreshes expired OAuth access and saves rotation before releasing the lock"
    #[tokio::test]
    async fn refreshes_expired_oauth_access_and_saves_rotation_before_releasing_the_lock() {
        let server = issuer().await;
        Mock::given(method("POST"))
            .and(path("/login/oauth/token"))
            .and(body_string_contains("refresh_token=refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({ "access_token": "new", "refresh_token": "rotated", "expires_in": 3600 }),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let store = Arc::new(MemoryModelSecretStore::new());
        let secrets = ModelSecrets::new(store.clone());
        stored(&secrets, "old", 0).await;
        let home = home();
        let session = resolve_vercel_session(&secrets, Some(&home), &server.uri(), None)
            .await
            .unwrap();
        assert_eq!(session.access_token, "new");
        assert_eq!(session.refresh_token, "rotated");
        assert_eq!(session.team_id, "team_a");
        assert!(store.raw("vercel").unwrap().contains("rotated"));
        assert!(!home.join(".adam/auth/vercel-refresh.lock").exists());
        let _ = std::fs::remove_dir_all(home);
    }

    /// "reuses a fresh token without refreshing or writing credentials"
    #[tokio::test]
    async fn reuses_a_fresh_token_without_refreshing_or_writing_credentials() {
        let store = Arc::new(MemoryModelSecretStore::new());
        let secrets = ModelSecrets::new(store.clone());
        stored(&secrets, "fresh", now_ms() + 3_600_000).await;
        let session = resolve_vercel_session(&secrets, None, "http://127.0.0.1:9", None)
            .await
            .unwrap();
        assert_eq!(session.access_token, "fresh");
    }

    /// "releases the lock after a failed refresh without replacing the session"
    #[tokio::test]
    async fn releases_the_lock_after_a_failed_refresh_without_replacing_the_session() {
        let server = issuer().await;
        Mock::given(method("POST"))
            .and(path("/login/oauth/token"))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(json!({ "error": "invalid_grant" })),
            )
            .mount(&server)
            .await;
        let store = Arc::new(MemoryModelSecretStore::new());
        let secrets = ModelSecrets::new(store.clone());
        stored(&secrets, "old", 0).await;
        let before = store.raw("vercel");
        let home = home();
        let error = resolve_vercel_session(&secrets, Some(&home), &server.uri(), None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Retry /login"), "{error}");
        assert_eq!(store.raw("vercel"), before);
        assert!(!home.join(".adam/auth/vercel-refresh.lock").exists());
        let _ = std::fs::remove_dir_all(home);
    }

    /// "uses the published OAuth endpoints"
    #[tokio::test]
    async fn uses_the_published_oauth_endpoints() {
        let server = issuer().await;
        assert_eq!(
            vercel_oauth_endpoints(&server.uri()).await.unwrap(),
            VercelOAuthEndpoints {
                device: format!("{}/login/oauth/device-authorization", server.uri()),
                token: format!("{}/login/oauth/token", server.uri()),
            }
        );
    }

    /// "rejects discovery endpoints outside Vercel"
    #[tokio::test]
    async fn rejects_discovery_endpoints_outside_vercel() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "device_authorization_endpoint": "https://untrusted.example/device",
                "token_endpoint": "https://api.vercel.com/login/oauth/token",
            })))
            .mount(&server)
            .await;
        let error = vercel_oauth_endpoints(&server.uri()).await.unwrap_err();
        assert!(error.to_string().contains("unexpected OAuth endpoint"));
    }

    /// "allows bounded model catalogs larger than OAuth responses"
    #[tokio::test]
    async fn allows_bounded_model_catalogs_larger_than_oauth_responses() {
        let server = MockServer::start().await;
        let catalog =
            json!({ "models": [{ "slug": "test", "instructions": "x".repeat(300_000) }] });
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(catalog.clone()))
            .mount(&server)
            .await;
        let large = auth_json(
            auth_client().get(server.uri()),
            VERCEL_API_MAX_BYTES,
            AUTH_JSON_TIMEOUT,
            None,
        )
        .await
        .unwrap();
        assert_eq!(JsonValue::Object(large), catalog);
        let error = auth_json(
            auth_client().get(server.uri()),
            AUTH_JSON_MAX_BYTES,
            AUTH_JSON_TIMEOUT,
            None,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("too large"));
    }
}
