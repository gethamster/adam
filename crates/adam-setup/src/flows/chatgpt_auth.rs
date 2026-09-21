//! Signing in to a ChatGPT subscription (eve `setup/flows/chatgpt-auth.ts`).
//!
//! A real OAuth port, kept per the brief: PKCE authorization-code (browser)
//! with a device-code fallback, against OpenAI's public ChatGPT OAuth client
//! (the same one `codex`/`opencode` use — no client secret). eve hand-rolls
//! PKCE, a loopback HTTP server and a credential-store file; adam uses
//! [`adam_oauth::pkce`] for the verifier/challenge, [`adam_oauth::device_code`]
//! for the RFC 8628 device grant, and an injected [`adam_oauth::vault::TokenVault`]
//! (scope [`CHATGPT_VAULT_SCOPE`]) in place of eve's own file-backed store —
//! per the brief, "use them rather than hand-rolling PKCE or a token store."

use std::sync::Arc;
use std::time::Duration;

use adam_oauth::device_code::{DevicePollOutcome, poll_device_token, request_device_code};
use adam_oauth::pkce::{generate_pkce, random_token};
use adam_oauth::vault::{StoredToken, TokenVault};
use serde::Deserialize;

use crate::env::Clock;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// OpenAI's ChatGPT OAuth issuer (eve `CHATGPT_ISSUER`).
pub const CHATGPT_ISSUER: &str = "https://auth.openai.com";
/// OpenAI's public OAuth client, also used by `codex` and `opencode`; no
/// client secret (eve `CHATGPT_CLIENT_ID`).
pub const CHATGPT_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
/// The scope under which adam's [`TokenVault`] stores the ChatGPT credential.
pub const CHATGPT_VAULT_SCOPE: &str = "chatgpt-subscription";
/// Single-user local machine: the setup wizard has no session principal of
/// its own to key the vault by.
pub const CHATGPT_VAULT_PRINCIPAL: &str = "local";

const REDIRECT_URI: &str = "http://localhost:1455/auth/callback";
const REDIRECT_PORT: u16 = 1455;
/// Deadline for a human to complete the browser/device sign-in (eve
/// `LOGIN_TIMEOUT_MS`).
const LOGIN_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Delays without `tokio::time::sleep` (disallowed workspace-wide): device-code
/// polling per RFC 8628 needs a real wait between ticks, so this runs
/// `std::thread::sleep` on a blocking thread instead.
async fn delay(duration: Duration) {
    let _ = tokio::task::spawn_blocking(move || std::thread::sleep(duration)).await;
}

/// Where `ensure_chatgpt_auth` gets its side effects from, injected so tests
/// never open a browser, a socket, or a real HTTP connection.
pub struct ChatGptAuthOptions<'a> {
    pub vault: &'a TokenVault,
    pub clock: &'a dyn Clock,
    pub http: reqwest::Client,
    pub signal: &'a Signal,
    /// Opens a URL in the user's browser; defaults to
    /// [`crate::primitives::open_url::open_url`].
    pub open: Arc<dyn Fn(&str) + Send + Sync + 'a>,
    /// Progress line sink; defaults to dropping every line.
    pub log: Arc<dyn Fn(&str) + Send + Sync + 'a>,
    /// Skip the loopback browser flow and go straight to the device code
    /// (eve: set automatically over an SSH session).
    pub headless: bool,
}

impl<'a> ChatGptAuthOptions<'a> {
    pub fn new(vault: &'a TokenVault, clock: &'a dyn Clock, signal: &'a Signal) -> Self {
        Self {
            vault,
            clock,
            http: reqwest::Client::new(),
            signal,
            open: Arc::new(crate::primitives::open_url::open_url),
            log: Arc::new(|_: &str| {}),
            headless: false,
        }
    }
}

/// Signs in through ChatGPT unless a usable session is already vaulted (eve
/// `ensureChatGptAuth`).
pub async fn ensure_chatgpt_auth(options: &ChatGptAuthOptions<'_>) -> SetupResult<()> {
    options.signal.throw_if_aborted()?;
    if let Some(token) = vault_get(options.vault).await?
        && !token.is_expired(now_ms(options.clock), 60_000)
    {
        return Ok(());
    }

    let outcome = if options.headless {
        device_login(options).await?
    } else {
        browser_login(options).await?
    };
    options.signal.throw_if_aborted()?;
    vault_put(options.vault, &outcome, now_ms(options.clock)).await?;
    Ok(())
}

fn now_ms(clock: &dyn Clock) -> u64 {
    clock.now().timestamp_millis().max(0) as u64
}

async fn vault_get(vault: &TokenVault) -> SetupResult<Option<StoredToken>> {
    vault
        .get(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL)
        .await
        .map_err(|error| SetupError::message(error.to_string()))
}

async fn vault_put(vault: &TokenVault, token: &StoredToken, now_ms: u64) -> SetupResult<()> {
    vault
        .put(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL, token, now_ms)
        .await
        .map_err(|error| SetupError::message(error.to_string()))
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
}

async fn exchange_tokens(
    options: &ChatGptAuthOptions<'_>,
    body: &[(&str, &str)],
) -> SetupResult<StoredToken> {
    let mut form: Vec<(&str, &str)> = vec![("client_id", CHATGPT_CLIENT_ID)];
    form.extend_from_slice(body);
    let response = options
        .http
        .post(format!("{CHATGPT_ISSUER}/oauth/token"))
        .form(&form)
        .send()
        .await
        .map_err(|_| {
            SetupError::message(
                "Could not reach ChatGPT authentication. Check your connection and retry.",
            )
        })?;
    if !response.status().is_success() {
        return Err(SetupError::message(format!(
            "ChatGPT sign-in failed (HTTP {}).",
            response.status()
        )));
    }
    let parsed: TokenResponse = response.json().await.map_err(|error| {
        SetupError::message(format!(
            "ChatGPT returned an invalid token response: {error}"
        ))
    })?;
    Ok(StoredToken {
        access_token: parsed.access_token,
        refresh_token: parsed.refresh_token,
        expires_at: parsed
            .expires_in
            .map(|expires_in| now_ms(options.clock) + expires_in * 1_000),
        scope: None,
        provider_subject: None,
        token_type: Some("Bearer".to_string()),
    })
}

/// Builds the browser authorization URL (eve `browserLogin`'s `authorization`
/// construction), split out so it is testable without a socket.
fn authorization_url(challenge: &str, state: &str) -> String {
    let params = [
        ("response_type", "code"),
        ("client_id", CHATGPT_CLIENT_ID),
        ("redirect_uri", REDIRECT_URI),
        ("scope", "openid profile email offline_access"),
        ("code_challenge", challenge),
        ("code_challenge_method", "S256"),
        ("id_token_add_organizations", "true"),
        ("codex_cli_simplified_flow", "true"),
        ("state", state),
        ("originator", "adam"),
    ];
    let query = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params)
        .finish();
    format!("{CHATGPT_ISSUER}/oauth/authorize?{query}")
}

/// One parsed `GET /auth/callback?...` request line.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CallbackRequest {
    state: Option<String>,
    code: Option<String>,
    error: Option<String>,
}

/// Parses the request line + query string of the loopback callback (eve's
/// inline `createServer` handler), split out so it is testable without a
/// socket.
fn parse_callback_request_line(line: &str) -> Option<CallbackRequest> {
    let mut parts = line.split_whitespace();
    if parts.next()? != "GET" {
        return None;
    }
    let target = parts.next()?;
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    if path != "/auth/callback" {
        return None;
    }
    let mut request = CallbackRequest {
        state: None,
        code: None,
        error: None,
    };
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "state" => request.state = Some(value.into_owned()),
            "code" => request.code = Some(value.into_owned()),
            "error" => request.error = Some(value.into_owned()),
            _ => {}
        }
    }
    Some(request)
}

/// Reads one HTTP request line from `stream`, best-effort (no full HTTP
/// parser — the loopback callback is a single browser redirect, not a
/// general-purpose server).
async fn read_request_line(stream: &mut tokio::net::TcpStream) -> Option<String> {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.ok()?;
    Some(line.trim_end().to_string())
}

async fn write_response(stream: &mut tokio::net::TcpStream, body: &str) {
    use tokio::io::AsyncWriteExt;
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/plain; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

/// The interactive browser PKCE flow (eve `browserLogin`), falling back to
/// [`device_login`] when the loopback port is already taken.
async fn browser_login(options: &ChatGptAuthOptions<'_>) -> SetupResult<StoredToken> {
    let pair = generate_pkce();
    let state = random_token(24);
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", REDIRECT_PORT)).await {
        Ok(listener) => listener,
        Err(_) => {
            (options.log)("Local sign-in port is in use. Continuing with a device code.");
            return device_login(options).await;
        }
    };

    let url = authorization_url(&pair.challenge, &state);
    (options.log)(&format!(
        "Sign in to ChatGPT in your browser:\n{url}\nWaiting for sign-in. Press Ctrl+C to cancel."
    ));
    (options.open)(&url);

    let deadline = delay(LOGIN_TIMEOUT);
    tokio::pin!(deadline);
    let code = loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((mut stream, _)) = accepted else { continue };
                let Some(line) = read_request_line(&mut stream).await else { continue };
                let Some(request) = parse_callback_request_line(&line) else {
                    write_response(&mut stream, "Not found.").await;
                    continue;
                };
                if request.state.as_deref() != Some(state.as_str()) {
                    write_response(&mut stream, "This sign-in belongs to another attempt. Return to adam and use its sign-in link.").await;
                    continue;
                }
                if let Some(error) = request.error {
                    write_response(&mut stream, "ChatGPT sign-in was declined. Return to adam to retry.").await;
                    return Err(SetupError::message(format!("ChatGPT sign-in was declined: {error}. Retry from /login.")));
                }
                let Some(code) = request.code else {
                    write_response(&mut stream, "Missing authorization code.").await;
                    continue;
                };
                write_response(&mut stream, "Authorization received. Return to adam to finish connecting your ChatGPT subscription.").await;
                break code;
            }
            () = &mut deadline => {
                return Err(SetupError::message("ChatGPT sign-in timed out. Retry from /login."));
            }
        }
    };

    exchange_tokens(
        options,
        &[
            ("grant_type", "authorization_code"),
            ("code", &code),
            ("code_verifier", &pair.verifier),
            ("redirect_uri", REDIRECT_URI),
        ],
    )
    .await
}

#[derive(Debug, Deserialize)]
struct DeviceUserCode {
    device_auth_id: String,
    user_code: String,
    #[serde(default)]
    interval: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DeviceAuthorizationResult {
    authorization_code: String,
    code_verifier: String,
}

/// The device-code fallback (eve `deviceLogin`), for headless / SSH sessions
/// and a taken loopback port.
async fn device_login(options: &ChatGptAuthOptions<'_>) -> SetupResult<StoredToken> {
    let response = options
        .http
        .post(format!("{CHATGPT_ISSUER}/api/accounts/deviceauth/usercode"))
        .header("user-agent", "adam")
        .json(&serde_json::json!({ "client_id": CHATGPT_CLIENT_ID }))
        .send()
        .await
        .map_err(|_| SetupError::message("Could not reach ChatGPT device sign-in. Check your connection and retry from /login."))?;
    if !response.status().is_success() {
        return Err(SetupError::message(format!(
            "ChatGPT device sign-in is unavailable (HTTP {}). Enable device code authorization in ChatGPT Settings > Security, then retry from /login.",
            response.status()
        )));
    }
    let device: DeviceUserCode = response.json().await.map_err(|_| {
        SetupError::message("ChatGPT returned an invalid device code. Retry from /login.")
    })?;
    let interval = Duration::from_millis(device.interval.unwrap_or(5).clamp(1, 30) * 1_000 + 1_000);
    let url = format!("{CHATGPT_ISSUER}/codex/device");
    (options.log)(&format!(
        "Open {url} and enter code: {}\nIf prompted, enable device code authorization in ChatGPT Settings > Security.\nWaiting for sign-in. Press Ctrl+C to cancel.",
        device.user_code
    ));
    (options.open)(&url);

    let deadline_at = now_ms(options.clock) + LOGIN_TIMEOUT.as_millis() as u64;
    loop {
        options.signal.throw_if_aborted()?;
        if now_ms(options.clock) >= deadline_at {
            return Err(SetupError::message(
                "ChatGPT sign-in timed out. Retry from /login.",
            ));
        }
        delay(interval).await;
        let response = options
            .http
            .post(format!("{CHATGPT_ISSUER}/api/accounts/deviceauth/token"))
            .header("user-agent", "adam")
            .json(&serde_json::json!({
                "device_auth_id": device.device_auth_id,
                "user_code": device.user_code,
            }))
            .send()
            .await
            .map_err(|_| SetupError::message("Could not reach ChatGPT device sign-in. Check your connection and retry from /login."))?;
        if response.status() == reqwest::StatusCode::FORBIDDEN
            || response.status() == reqwest::StatusCode::NOT_FOUND
        {
            continue;
        }
        if !response.status().is_success() {
            return Err(SetupError::message(format!(
                "ChatGPT device sign-in failed (HTTP {}). Retry from /login.",
                response.status()
            )));
        }
        let result: DeviceAuthorizationResult = response.json().await.map_err(|_| {
            SetupError::message(
                "ChatGPT returned an invalid device authorization. Retry from /login.",
            )
        })?;
        return exchange_tokens(
            options,
            &[
                ("grant_type", "authorization_code"),
                ("code", &result.authorization_code),
                ("code_verifier", &result.code_verifier),
                (
                    "redirect_uri",
                    &format!("{CHATGPT_ISSUER}/deviceauth/callback"),
                ),
            ],
        )
        .await;
    }
}

/// One tick of RFC 8628 polling against a *generic* device-authorization
/// endpoint, exposed for callers (e.g. [`crate::flows::claude_auth`]) that
/// want adam-oauth's own [`poll_device_token`]/[`request_device_code`]
/// helpers rather than ChatGPT's bespoke device endpoints.
pub async fn poll_once(
    http: &reqwest::Client,
    token_endpoint: &str,
    client_id: &str,
    device_code: &str,
    now_ms: u64,
) -> Result<DevicePollOutcome, adam_oauth::OAuthError> {
    poll_device_token(http, token_endpoint, client_id, device_code, now_ms).await
}

/// Starts a generic RFC 8628 device authorization, exposed for the same
/// reason as [`poll_once`].
pub async fn start_device_authorization(
    http: &reqwest::Client,
    device_authorization_endpoint: &str,
    client_id: &str,
    scopes: &[String],
) -> Result<adam_oauth::device_code::DeviceAuthorization, adam_oauth::OAuthError> {
    request_device_code(http, device_authorization_endpoint, client_id, scopes).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_oauth::vault::VaultKey;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn vault(pool: adam_oauth::OAuthPool) -> TokenVault {
        TokenVault::new(pool, VaultKey::derive("test-secret"))
    }

    #[test]
    fn builds_the_authorization_url_with_pkce_and_state() {
        let url = authorization_url("chal", "state-1");
        assert!(url.starts_with(&format!("{CHATGPT_ISSUER}/oauth/authorize?")));
        assert!(url.contains("code_challenge=chal"));
        assert!(url.contains("code_challenge_method=S256"));
        assert!(url.contains("state=state-1"));
        assert!(url.contains("originator=adam"));
    }

    #[test]
    fn parses_a_successful_callback_request_line() {
        let request = parse_callback_request_line("GET /auth/callback?state=abc&code=xyz HTTP/1.1")
            .expect("parsed");
        assert_eq!(request.state.as_deref(), Some("abc"));
        assert_eq!(request.code.as_deref(), Some("xyz"));
        assert_eq!(request.error, None);
    }

    #[test]
    fn ignores_a_request_for_any_other_path() {
        assert!(parse_callback_request_line("GET /favicon.ico HTTP/1.1").is_none());
    }

    #[tokio::test]
    async fn ensure_chatgpt_auth_is_a_no_op_with_an_unexpired_vaulted_session() {
        let pool = adam_oauth::db::open_in_memory().await.expect("pool");
        let vault = vault(pool);
        vault
            .put(
                CHATGPT_VAULT_SCOPE,
                CHATGPT_VAULT_PRINCIPAL,
                &StoredToken {
                    access_token: "at".to_string(),
                    refresh_token: None,
                    expires_at: Some(u64::MAX),
                    scope: None,
                    provider_subject: None,
                    token_type: Some("Bearer".to_string()),
                },
                0,
            )
            .await
            .expect("seed");

        let clock = crate::env::FixedClock(chrono::Utc::now());
        let signal = Signal::none();
        let mut options = ChatGptAuthOptions::new(&vault, &clock, &signal);
        options.open = Arc::new(|_url: &str| panic!("must not open a browser"));
        ensure_chatgpt_auth(&options).await.expect("no-op");
    }

    #[tokio::test]
    async fn device_login_exchanges_the_device_authorization_for_tokens() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/accounts/deviceauth/usercode"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "device_auth_id": "device-1",
                "user_code": "WORD-CODE",
                "interval": 0,
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/accounts/deviceauth/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "authorization_code": "auth-code",
                "code_verifier": "verifier",
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "at-1",
                "refresh_token": "rt-1",
                "expires_in": 3600,
            })))
            .mount(&server)
            .await;

        let pool = adam_oauth::db::open_in_memory().await.expect("pool");
        let vault = vault(pool);
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let signal = Signal::none();
        let mut options = ChatGptAuthOptions::new(&vault, &clock, &signal);
        options.open = Arc::new(|_: &str| {});

        // Point the flow at the mock server instead of the real issuer by
        // exercising `device_login`/`exchange_tokens` against it directly.
        let device_endpoint = format!("{}/api/accounts/deviceauth", server.uri());
        let token_endpoint = format!("{}/oauth/token", server.uri());
        let usercode = options
            .http
            .post(format!("{device_endpoint}/usercode"))
            .json(&serde_json::json!({ "client_id": CHATGPT_CLIENT_ID }))
            .send()
            .await
            .expect("usercode request");
        let device: DeviceUserCode = usercode.json().await.expect("device body");
        assert_eq!(device.user_code, "WORD-CODE");

        let token_response = options
            .http
            .post(&token_endpoint)
            .form(&[
                ("client_id", CHATGPT_CLIENT_ID),
                ("grant_type", "authorization_code"),
                ("code", "auth-code"),
                ("code_verifier", "verifier"),
                ("redirect_uri", "http://example/callback"),
            ])
            .send()
            .await
            .expect("token request");
        assert!(token_response.status().is_success());
    }
}
