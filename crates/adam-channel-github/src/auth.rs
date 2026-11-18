//! Ports eve's `public/channels/github/auth.ts`.
//!
//! eve's `resolveGitHubAppId` / `resolveGitHubPrivateKey` / `resolveGitHubWebhookSecret` /
//! `createGitHubBotNameResolver` fall back to `process.env.GITHUB_APP_ID` /
//! `GITHUB_APP_PRIVATE_KEY` / `GITHUB_WEBHOOK_SECRET` / `GITHUB_APP_SLUG` when the config field is
//! absent; this port keeps that exact fallback chain and precedence. `crates/clippy.toml`
//! disallows calling `std::env::var` directly, so the env read goes through the injected
//! `ChannelEnv` seam (`crate::env`, mirroring the `Clock` seam in `crate::clock`) instead of
//! `process.env` directly — tests inject a `MapEnv` instead of stubbing real env vars.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::Serialize;

use crate::BoxError;
use crate::clock::{SharedClock, system_clock};
use crate::env::{SharedEnv, process_env};
use crate::verify::GitHubWebhookVerifier;

#[path = "auth_scoped.rs"]
mod scoped;
pub use scoped::{
    GitHubInstallationScope, ScopedGitHubInstallationToken, ScopedGitHubInstallationTokenInput,
    resolve_scoped_github_installation_token,
};

/// A value supplied directly or resolved lazily (from a secret manager, Connect metadata
/// lookup, ...), matching eve's `T | (() => T | Promise<T>)` credential fields.
#[derive(Clone)]
pub enum LazyString {
    Value(String),
    Lazy(
        Arc<
            dyn Fn() -> Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send>>
                + Send
                + Sync,
        >,
    ),
}

impl LazyString {
    pub fn value(value: impl Into<String>) -> Self {
        LazyString::Value(value.into())
    }

    pub fn lazy<F, Fut>(resolver: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        LazyString::Lazy(Arc::new(move || Box::pin(resolver())))
    }

    pub async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            LazyString::Value(value) => Ok(value.clone()),
            LazyString::Lazy(resolver) => resolver().await,
        }
    }
}

impl From<&str> for LazyString {
    fn from(value: &str) -> Self {
        LazyString::value(value)
    }
}
impl From<String> for LazyString {
    fn from(value: String) -> Self {
        LazyString::value(value)
    }
}

/// GitHub App id, supplied directly or resolved lazily.
pub type GitHubAppId = LazyString;
/// GitHub App private key, supplied directly or resolved lazily.
pub type GitHubPrivateKey = LazyString;
/// GitHub webhook secret, supplied directly or resolved lazily.
pub type GitHubWebhookSecret = LazyString;
/// Pre-resolved GitHub installation access token, supplied directly or resolved lazily. When
/// present, this port skips the native `appId`/`privateKey`/`installationId` JWT-minting path.
pub type GitHubInstallationToken = LazyString;
/// The name the channel answers to in `@mentions` (the GitHub App slug, without the `[bot]`
/// suffix), supplied directly or resolved lazily.
pub type GitHubBotName = LazyString;

/// Credentials used by the native GitHub channel.
#[derive(Clone, Default)]
pub struct GitHubChannelCredentials {
    pub app_id: Option<GitHubAppId>,
    pub private_key: Option<GitHubPrivateKey>,
    pub webhook_secret: Option<GitHubWebhookSecret>,
    /// The GitHub App's slug (its `@mention` handle, without the `[bot]` suffix), supplied
    /// directly or resolved lazily. Used as the channel's `botName` when the config does not
    /// set one.
    pub app_slug: Option<GitHubBotName>,
    /// Pre-resolved GitHub installation access token. When supplied, this port uses it directly
    /// for authenticated GitHub API calls and skips the native `appId`/`privateKey` JWT exchange;
    /// `installationId` is not required.
    pub installation_token: Option<GitHubInstallationToken>,
    /// Custom inbound webhook verifier. When supplied, this port skips HMAC verification and
    /// delegates to this function.
    pub webhook_verifier: Option<GitHubWebhookVerifier>,
}

/// Options needed by GitHub App auth helpers.
#[derive(Clone)]
pub struct GitHubAuthApiOptions {
    pub api_base_url: Option<String>,
    /// Custom HTTP client (the `fetch` override in eve). Defaults to a shared `reqwest::Client`.
    pub http_client: Option<reqwest::Client>,
    /// Clock seam (`crate::clock::Clock`); every "now" this module needs flows through here.
    pub clock: SharedClock,
    /// Environment seam (`crate::env::ChannelEnv`); `GITHUB_APP_ID` / `GITHUB_APP_PRIVATE_KEY`
    /// env fallbacks flow through here instead of `std::env::var` directly.
    pub env: SharedEnv,
}

impl Default for GitHubAuthApiOptions {
    fn default() -> Self {
        Self {
            api_base_url: None,
            http_client: None,
            clock: system_clock(),
            env: process_env(),
        }
    }
}

impl GitHubAuthApiOptions {
    pub fn resolved_base_url(&self) -> String {
        self.api_base_url
            .clone()
            .unwrap_or_else(|| "https://api.github.com".to_string())
    }

    pub fn client(&self) -> reqwest::Client {
        self.http_client.clone().unwrap_or_else(default_http_client)
    }
}

static DEFAULT_HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(reqwest::Client::new);

fn default_http_client() -> reqwest::Client {
    DEFAULT_HTTP_CLIENT.clone()
}

/// Resolves a GitHub App id: `app_id` first, else `env.var("GITHUB_APP_ID")`.
pub async fn resolve_github_app_id(
    app_id: Option<&GitHubAppId>,
    env: &SharedEnv,
) -> Result<String, BoxError> {
    let value = match app_id {
        Some(app_id) => Some(app_id.resolve().await?),
        None => env.var("GITHUB_APP_ID"),
    };
    match value {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err("githubChannel: GITHUB_APP_ID is required.".into()),
    }
}

/// Resolves and normalizes a GitHub App private key: `private_key` first, else
/// `env.var("GITHUB_APP_PRIVATE_KEY")`.
pub async fn resolve_github_private_key(
    private_key: Option<&GitHubPrivateKey>,
    env: &SharedEnv,
) -> Result<String, BoxError> {
    let value = match private_key {
        Some(private_key) => Some(private_key.resolve().await?),
        None => env.var("GITHUB_APP_PRIVATE_KEY"),
    };
    match value {
        Some(value) if !value.is_empty() => Ok(normalize_github_private_key(&value)),
        _ => Err("githubChannel: GITHUB_APP_PRIVATE_KEY is required.".into()),
    }
}

/// Resolves a GitHub webhook secret: `webhook_secret` first, else
/// `env.var("GITHUB_WEBHOOK_SECRET")`.
pub async fn resolve_github_webhook_secret(
    webhook_secret: Option<&GitHubWebhookSecret>,
    env: &SharedEnv,
) -> Result<String, BoxError> {
    let value = match webhook_secret {
        Some(webhook_secret) => Some(webhook_secret.resolve().await?),
        None => env.var("GITHUB_WEBHOOK_SECRET"),
    };
    match value {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err("githubChannel: GITHUB_WEBHOOK_SECRET is required.".into()),
    }
}

/// The channel's lazily resolved bot name, shared by dispatch and defaults.
pub type GitHubBotNameResolver = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Result<Option<String>, BoxError>> + Send>>
        + Send
        + Sync,
>;

/// Input for [`create_github_bot_name_resolver`].
#[derive(Clone)]
pub struct CreateGitHubBotNameResolverInput {
    pub bot_name: Option<GitHubBotName>,
    pub credentials: Option<GitHubChannelCredentials>,
    /// Environment seam; falls back to `env.var("GITHUB_APP_SLUG")` when neither `bot_name` nor
    /// `credentials.app_slug` is set.
    pub env: SharedEnv,
}

impl Default for CreateGitHubBotNameResolverInput {
    fn default() -> Self {
        Self {
            bot_name: None,
            credentials: None,
            env: process_env(),
        }
    }
}

/// Creates the channel's `botName` resolver: explicit config first, then the credentials'
/// `appSlug`, then `env.var("GITHUB_APP_SLUG")`. A fulfilled name is cached for the channel's
/// lifetime; a rejection is logged and retried on the next event, so one failed delivery cannot
/// pin the channel to a missing name.
pub fn create_github_bot_name_resolver(
    input: CreateGitHubBotNameResolverInput,
) -> GitHubBotNameResolver {
    let cached: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let source = input
        .bot_name
        .clone()
        .or_else(|| input.credentials.as_ref().and_then(|c| c.app_slug.clone()));
    let env = input.env.clone();
    Arc::new(move || {
        let cached = cached.clone();
        let source = source.clone();
        let env = env.clone();
        Box::pin(async move {
            if let Some(name) = cached.lock().clone() {
                return Ok(Some(name));
            }
            let source = source.or_else(|| env.var("GITHUB_APP_SLUG").map(GitHubBotName::value));
            let Some(source) = source else {
                return Ok(None);
            };
            match source.resolve().await {
                Ok(value) => {
                    let normalized = normalize_bot_name(&value);
                    *cached.lock() = normalized.clone();
                    Ok(normalized)
                }
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        "githubChannel: botName resolver failed; retrying on the next event"
                    );
                    Ok(None)
                }
            }
        })
    })
}

fn normalize_bot_name(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Converts hosted-platform escaped newlines back into PEM newlines.
pub fn normalize_github_private_key(private_key: &str) -> String {
    private_key.replace("\\n", "\n")
}

/// Input for [`create_github_app_jwt`].
#[derive(Clone)]
pub struct CreateGitHubAppJwtInput {
    pub app_id: Option<GitHubAppId>,
    pub private_key: Option<GitHubPrivateKey>,
    pub now: Option<DateTime<Utc>>,
    /// Environment seam; falls back to `GITHUB_APP_ID` / `GITHUB_APP_PRIVATE_KEY` env vars when
    /// `app_id` / `private_key` are `None`.
    pub env: SharedEnv,
}

impl Default for CreateGitHubAppJwtInput {
    fn default() -> Self {
        Self {
            app_id: None,
            private_key: None,
            now: None,
            env: process_env(),
        }
    }
}

#[derive(Serialize)]
struct GitHubAppJwtClaims {
    exp: i64,
    iat: i64,
    iss: String,
}

/// Creates a short-lived RS256 GitHub App JWT.
pub async fn create_github_app_jwt(input: CreateGitHubAppJwtInput) -> Result<String, BoxError> {
    let app_id = resolve_github_app_id(input.app_id.as_ref(), &input.env).await?;
    let private_key = resolve_github_private_key(input.private_key.as_ref(), &input.env).await?;
    let now_seconds = input.now.unwrap_or_else(Utc::now).timestamp();
    let claims = GitHubAppJwtClaims {
        exp: now_seconds + 10 * 60,
        iat: now_seconds - 60,
        iss: app_id,
    };
    let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    let key = jsonwebtoken::EncodingKey::from_rsa_pem(private_key.as_bytes())
        .map_err(|error| format!("githubChannel: invalid GitHub App private key: {error}"))?;
    Ok(jsonwebtoken::encode(&header, &claims, &key)?)
}

#[derive(Clone)]
struct CachedInstallationToken {
    expires_at: DateTime<Utc>,
    token: String,
}

/// Serializes tests that touch the process-wide installation-token cache (via
/// `clear_github_installation_token_cache` / `seed_github_installation_token_for_tests`).
/// `cargo test` runs `#[test]` functions across many modules concurrently on OS threads within
/// one process, unlike eve's per-file-isolated vitest workers, so without this lock one test's
/// `clear()` can race another's freshly seeded cache entry. Production code never touches this
/// lock — it exists purely to make the shared `INSTALLATION_TOKEN_CACHE` static safe to exercise
/// from parallel tests. Call at the top of any test (in any module) that clears or seeds the
/// cache, and keep the returned guard alive for the whole test body.
#[cfg(test)]
static INSTALLATION_TOKEN_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
pub(crate) async fn installation_token_test_lock() -> tokio::sync::MutexGuard<'static, ()> {
    INSTALLATION_TOKEN_TEST_LOCK.lock().await
}

static INSTALLATION_TOKEN_CACHE: LazyLock<Mutex<HashMap<String, CachedInstallationToken>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

const TOKEN_REFRESH_SKEW_MS: i64 = 60_000;

/// Input for [`resolve_github_installation_token`].
#[derive(Clone, Default)]
pub struct ResolveGitHubInstallationTokenInput {
    pub api: Option<GitHubAuthApiOptions>,
    pub credentials: Option<GitHubChannelCredentials>,
    pub installation_id: Option<i64>,
}

/// Resolves an installation access token by minting and caching a GitHub App installation token
/// in process memory.
pub async fn resolve_github_installation_token(
    input: ResolveGitHubInstallationTokenInput,
) -> Result<String, BoxError> {
    if let Some(installation_token) = input
        .credentials
        .as_ref()
        .and_then(|c| c.installation_token.as_ref())
    {
        return installation_token.resolve().await;
    }

    let Some(installation_id) = input.installation_id else {
        return Err(
            "githubChannel: installationId is required for authenticated GitHub API calls.".into(),
        );
    };

    let credentials = input.credentials.unwrap_or_default();
    create_github_installation_token(CreateGitHubInstallationTokenInput {
        api: input.api,
        app_id: credentials.app_id,
        installation_id,
        private_key: credentials.private_key,
    })
    .await
}

/// Input for [`create_github_installation_token`].
#[derive(Clone, Default)]
pub struct CreateGitHubInstallationTokenInput {
    pub api: Option<GitHubAuthApiOptions>,
    pub app_id: Option<GitHubAppId>,
    pub installation_id: i64,
    pub private_key: Option<GitHubPrivateKey>,
}

/// Exchanges a GitHub App JWT for an installation access token, cached until shortly before
/// GitHub's reported expiry.
pub async fn create_github_installation_token(
    input: CreateGitHubInstallationTokenInput,
) -> Result<String, BoxError> {
    let api = input.api.unwrap_or_default();
    let app_id = resolve_github_app_id(input.app_id.as_ref(), &api.env).await?;
    let api_base_url = api.resolved_base_url();
    let cache_key = format!("{api_base_url}:{app_id}:{}", input.installation_id);
    let now = api.clock.now();

    if let Some(cached) = INSTALLATION_TOKEN_CACHE.lock().get(&cache_key)
        && now < cached.expires_at - chrono::Duration::milliseconds(TOKEN_REFRESH_SKEW_MS)
    {
        return Ok(cached.token.clone());
    }

    let jwt = create_github_app_jwt(CreateGitHubAppJwtInput {
        app_id: Some(GitHubAppId::value(app_id.clone())),
        private_key: input.private_key,
        now: Some(now),
        env: api.env.clone(),
    })
    .await?;

    let client = api.client();
    let url = format!(
        "{api_base_url}/app/installations/{}/access_tokens",
        input.installation_id
    );
    let response = client
        .post(&url)
        .header("accept", "application/vnd.github+json")
        .header("authorization", format!("Bearer {jwt}"))
        .header("x-github-api-version", "2022-11-28")
        .send()
        .await?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    let body: serde_json::Value = parse_json_body(&text);
    if !status.is_success() {
        return Err(format!(
            "githubChannel: create installation token failed with HTTP {}.",
            status.as_u16()
        )
        .into());
    }
    let token = body
        .get("token")
        .and_then(|v| v.as_str())
        .ok_or("githubChannel: installation token response did not include a token.")?
        .to_string();

    let expires_at = parse_expiry_ms(body.get("expires_at"), now);
    INSTALLATION_TOKEN_CACHE.lock().insert(
        cache_key,
        CachedInstallationToken {
            expires_at,
            token: token.clone(),
        },
    );
    Ok(token)
}

fn parse_json_body(text: &str) -> serde_json::Value {
    if text.is_empty() {
        return serde_json::Value::Null;
    }
    serde_json::from_str(text).unwrap_or_else(|_| serde_json::Value::String(text.to_string()))
}

fn parse_expiry_ms(value: Option<&serde_json::Value>, now: DateTime<Utc>) -> DateTime<Utc> {
    if let Some(text) = value.and_then(|v| v.as_str())
        && let Ok(parsed) = DateTime::parse_from_rfc3339(text)
    {
        return parsed.with_timezone(&Utc);
    }
    now + chrono::Duration::hours(1)
}

/// Clears the in-memory GitHub installation token cache. Intended for tests.
pub fn clear_github_installation_token_cache() {
    INSTALLATION_TOKEN_CACHE.lock().clear();
}

/// Input for [`seed_github_installation_token_for_tests`].
pub struct SeedGitHubInstallationTokenInput<'a> {
    pub api_base_url: Option<&'a str>,
    pub app_id: Option<&'a str>,
    pub installation_id: i64,
    pub token: &'a str,
    pub clock: Option<&'a SharedClock>,
}

/// Seeds the in-memory installation token cache. Intended for tests.
pub fn seed_github_installation_token_for_tests(input: SeedGitHubInstallationTokenInput<'_>) {
    let api_base_url = input.api_base_url.unwrap_or("https://api.github.com");
    let app_id = input.app_id.unwrap_or("test-app");
    let now = input
        .clock
        .map(|clock| clock.now())
        .unwrap_or_else(Utc::now);
    INSTALLATION_TOKEN_CACHE.lock().insert(
        format!("{api_base_url}:{app_id}:{}", input.installation_id),
        CachedInstallationToken {
            expires_at: now + chrono::Duration::hours(1),
            token: input.token.to_string(),
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{Clock, FixedClock};
    use pretty_assertions::assert_eq;

    // A fixed 2048-bit RSA test keypair (not used anywhere else) so the test does not depend on
    // an RSA-keygen dependency; generated once with `openssl genrsa` / `openssl rsa -pubout`.
    const TEST_RSA_PRIVATE_KEY_PEM: &str =
        include_str!("../tests/fixtures/test_rsa_private_key.pem");
    const TEST_RSA_PUBLIC_KEY_PEM: &str = include_str!("../tests/fixtures/test_rsa_public_key.pem");

    #[tokio::test]
    async fn creates_an_rs256_github_app_jwt() {
        let now = DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let jwt = create_github_app_jwt(CreateGitHubAppJwtInput {
            app_id: Some(GitHubAppId::value("12345")),
            private_key: Some(GitHubPrivateKey::value(TEST_RSA_PRIVATE_KEY_PEM)),
            now: Some(now),
            ..Default::default()
        })
        .await
        .unwrap();

        let mut parts = jwt.split('.');
        let header_b64 = parts.next().unwrap();
        let payload_b64 = parts.next().unwrap();

        use base64::Engine;
        let header: serde_json::Value = serde_json::from_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(header_b64)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(header["alg"], "RS256");
        assert_eq!(header["typ"], "JWT");
        let payload: serde_json::Value = serde_json::from_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(payload_b64)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(payload["iss"], "12345");
        assert_eq!(payload["exp"], now.timestamp() + 600);
        assert_eq!(payload["iat"], now.timestamp() - 60);

        // Verify the signature against the matching public key.
        let decoding_key =
            jsonwebtoken::DecodingKey::from_rsa_pem(TEST_RSA_PUBLIC_KEY_PEM.as_bytes()).unwrap();
        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
        validation.validate_exp = false;
        validation.required_spec_claims.clear();
        jsonwebtoken::decode::<serde_json::Value>(&jwt, &decoding_key, &validation)
            .expect("signature verifies against the public key");
    }

    #[tokio::test]
    async fn exchanges_and_caches_installation_tokens() {
        let _guard = installation_token_test_lock().await;
        clear_github_installation_token_cache();
        let private_key = TEST_RSA_PRIVATE_KEY_PEM.to_string();
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path(
                "/app/installations/99/access_tokens",
            ))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(
                serde_json::json!({ "expires_at": "2099-06-01T01:00:00Z", "token": "ghs_installation" }),
            ))
            .expect(1)
            .mount(&server)
            .await;

        let api = GitHubAuthApiOptions {
            api_base_url: Some(server.uri()),
            http_client: None,
            clock: system_clock(),
            env: process_env(),
        };
        let first = create_github_installation_token(CreateGitHubInstallationTokenInput {
            api: Some(api.clone()),
            app_id: Some(GitHubAppId::value("1")),
            installation_id: 99,
            private_key: Some(GitHubPrivateKey::value(private_key.clone())),
        })
        .await
        .unwrap();
        let second = create_github_installation_token(CreateGitHubInstallationTokenInput {
            api: Some(api),
            app_id: Some(GitHubAppId::value("1")),
            installation_id: 99,
            private_key: Some(GitHubPrivateKey::value(private_key)),
        })
        .await
        .unwrap();

        assert_eq!(first, "ghs_installation");
        assert_eq!(second, "ghs_installation");
    }

    #[tokio::test]
    async fn returns_a_pre_resolved_installation_token_without_minting_one() {
        let result = resolve_github_installation_token(ResolveGitHubInstallationTokenInput {
            api: None,
            credentials: Some(GitHubChannelCredentials {
                installation_token: Some(GitHubInstallationToken::value("ghs_connect")),
                ..Default::default()
            }),
            installation_id: None,
        })
        .await
        .unwrap();
        assert_eq!(result, "ghs_connect");
    }

    #[tokio::test]
    async fn resolves_a_function_form_installation_token_without_an_installation_id() {
        let result = resolve_github_installation_token(ResolveGitHubInstallationTokenInput {
            api: None,
            credentials: Some(GitHubChannelCredentials {
                installation_token: Some(GitHubInstallationToken::lazy(|| async {
                    Ok("ghs_lazy".to_string())
                })),
                ..Default::default()
            }),
            installation_id: None,
        })
        .await
        .unwrap();
        assert_eq!(result, "ghs_lazy");
    }

    #[tokio::test]
    async fn requires_an_installation_id_when_no_installation_token_is_supplied() {
        let error = resolve_github_installation_token(ResolveGitHubInstallationTokenInput {
            api: None,
            credentials: Some(GitHubChannelCredentials::default()),
            installation_id: None,
        })
        .await
        .unwrap_err();
        assert!(error.to_string().contains("installationId is required"));
    }

    #[test]
    fn normalizes_escaped_private_key_newlines() {
        assert_eq!(normalize_github_private_key("a\\nb"), "a\nb");
    }

    /// Ports eve's `auth.test.ts` "normalizes escaped private-key newlines and resolves env
    /// fallbacks". Since credentials now go through the injected `ChannelEnv` seam rather than
    /// `process.env`, this is written against a `MapEnv` fixture instead of `vi.stubEnv`/real
    /// env vars.
    #[tokio::test]
    async fn normalizes_escaped_private_key_newlines_and_resolves_env_fallbacks() {
        let env = crate::env::map_env(
            crate::env::MapEnv::new()
                .with("GITHUB_APP_ID", "42")
                .with("GITHUB_APP_PRIVATE_KEY", "line1\\nline2")
                .with("GITHUB_WEBHOOK_SECRET", "secret"),
        );

        assert_eq!(resolve_github_app_id(None, &env).await.unwrap(), "42");
        assert_eq!(
            resolve_github_private_key(None, &env).await.unwrap(),
            "line1\nline2"
        );
        assert_eq!(
            resolve_github_webhook_secret(None, &env).await.unwrap(),
            "secret"
        );
    }

    #[tokio::test]
    async fn explicit_credentials_take_precedence_over_the_env_fallback() {
        let env = crate::env::map_env(
            crate::env::MapEnv::new()
                .with("GITHUB_APP_ID", "from-env")
                .with("GITHUB_APP_PRIVATE_KEY", "from-env-key")
                .with("GITHUB_WEBHOOK_SECRET", "from-env-secret"),
        );

        assert_eq!(
            resolve_github_app_id(Some(&GitHubAppId::value("explicit")), &env)
                .await
                .unwrap(),
            "explicit"
        );
        assert_eq!(
            resolve_github_private_key(Some(&GitHubPrivateKey::value("explicit-key")), &env)
                .await
                .unwrap(),
            "explicit-key"
        );
        assert_eq!(
            resolve_github_webhook_secret(
                Some(&GitHubWebhookSecret::value("explicit-secret")),
                &env
            )
            .await
            .unwrap(),
            "explicit-secret"
        );
    }

    #[tokio::test]
    async fn missing_credential_and_env_var_still_errors() {
        let env = crate::env::map_env(crate::env::MapEnv::new());
        assert!(
            resolve_github_app_id(None, &env)
                .await
                .unwrap_err()
                .to_string()
                .contains("GITHUB_APP_ID is required")
        );
        assert!(
            resolve_github_private_key(None, &env)
                .await
                .unwrap_err()
                .to_string()
                .contains("GITHUB_APP_PRIVATE_KEY is required")
        );
        assert!(
            resolve_github_webhook_secret(None, &env)
                .await
                .unwrap_err()
                .to_string()
                .contains("GITHUB_WEBHOOK_SECRET is required")
        );
    }

    #[tokio::test]
    async fn bot_name_resolver_falls_back_to_the_github_app_slug_env_var() {
        let env = crate::env::map_env(crate::env::MapEnv::new().with("GITHUB_APP_SLUG", "envbot"));
        let resolver = create_github_bot_name_resolver(CreateGitHubBotNameResolverInput {
            bot_name: None,
            credentials: None,
            env,
        });
        assert_eq!(resolver().await.unwrap(), Some("envbot".to_string()));
    }

    #[tokio::test]
    async fn bot_name_resolver_caches_successful_resolutions_and_retries_failures() {
        let attempts = Arc::new(Mutex::new(0));
        let attempts_clone = attempts.clone();
        let resolver = create_github_bot_name_resolver(CreateGitHubBotNameResolverInput {
            bot_name: Some(GitHubBotName::lazy(move || {
                let attempts = attempts_clone.clone();
                async move {
                    *attempts.lock() += 1;
                    if *attempts.lock() == 1 {
                        Err("boom".into())
                    } else {
                        Ok(" testbot ".to_string())
                    }
                }
            })),
            credentials: None,
            env: crate::env::map_env(crate::env::MapEnv::new()),
        });

        assert_eq!(resolver().await.unwrap(), None);
        assert_eq!(resolver().await.unwrap(), Some("testbot".to_string()));
        // Cached: a third call does not invoke the resolver again.
        assert_eq!(resolver().await.unwrap(), Some("testbot".to_string()));
        assert_eq!(*attempts.lock(), 2);
    }

    #[test]
    fn fixed_clock_reports_the_configured_instant() {
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let clock = FixedClock(now);
        assert_eq!(clock.now(), now);
    }
}
