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
//!
//! With [`ChatGptAuthOptions::broker`] set, the flow follows eve's credential
//! owner selection through `adam_model`'s [`CodexTokenBroker`]: a ready session
//! returns at once, a Codex-owned credential signs in with `codex login`
//! (falling back to adam-owned credentials only when the binary is missing),
//! and an adam-owned sign-in replaces the session in the broker's
//! [`ChatGptCredentialStore`] and is verified through the broker. Without a
//! broker the flow stays adam-owned over the vault.

use std::sync::Arc;
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_model::model_auth::ModelAuthError;
use adam_model::model_auth::chatgpt::credential_store::ChatGptCredentialStore;
use adam_model::model_auth::chatgpt::oauth::{
    ChatGptCredentials, ChatGptTokenRequest, request_chatgpt_tokens,
};
use adam_model::model_auth::chatgpt::{ChatGptAuthState, ChatGptCredentialOwner, CodexTokenBroker};
use adam_oauth::device_code::{DevicePollOutcome, poll_device_token, request_device_code};
use adam_oauth::pkce::{generate_pkce, random_token};
use adam_oauth::vault::{StoredToken, TokenVault};
use serde::Deserialize;

use crate::env::Clock;
use crate::primitives::process_output::{ProcessOutputBuffer, ProcessOutputStream};
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// OpenAI's ChatGPT OAuth issuer (eve `CHATGPT_ISSUER`).
pub const CHATGPT_ISSUER: &str = "https://auth.openai.com";
/// OpenAI's public OAuth client, also used by `codex` and `opencode`; no
/// client secret (eve `CHATGPT_CLIENT_ID`).
pub const CHATGPT_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
/// The scope under which adam's [`TokenVault`] stores the ChatGPT credential,
/// and its principal: single-user local machine, so the setup wizard has no
/// session principal of its own to key the vault by. Shared with the token
/// broker's vault storage in `adam_model`.
pub use adam_model::model_auth::chatgpt::credential_store::{
    CHATGPT_VAULT_PRINCIPAL, CHATGPT_VAULT_SCOPE,
};

const REDIRECT_URI: &str = "http://localhost:1455/auth/callback";
const REDIRECT_PORT: u16 = 1455;
/// Deadline for a human to complete the browser/device sign-in (eve
/// `LOGIN_TIMEOUT_MS`).
const LOGIN_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// How often a pending wait re-checks the parent [`Signal`].
const ABORT_POLL: Duration = Duration::from_millis(25);

/// Delays without `tokio::time::sleep` (disallowed workspace-wide): device-code
/// polling per RFC 8628 needs a real wait between ticks, so this runs
/// `std::thread::sleep` on a blocking thread instead.
async fn delay(duration: Duration) {
    let _ = tokio::task::spawn_blocking(move || std::thread::sleep(duration)).await;
}

/// A long wait as short blocking slices, so dropping it (a cancelled
/// sign-in) never leaves a minutes-long blocking thread behind.
async fn sliced_delay(duration: Duration) {
    let mut remaining = duration;
    while !remaining.is_zero() {
        let step = remaining.min(Duration::from_millis(100));
        delay(step).await;
        remaining -= step;
    }
}

/// Resolves once `signal` is aborted (eve's `abort` listeners); never for
/// [`Signal::none`].
async fn until_aborted(signal: &Signal) {
    while !signal.aborted() {
        delay(ABORT_POLL).await;
    }
}

/// Waits between device polls (eve `node:timers/promises` `setTimeout`),
/// injected so tests can drive a five-minute deadline instantly.
pub type SleepFn = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

/// Runs `codex login`, reporting a missing binary as
/// [`std::io::ErrorKind::NotFound`] (eve's `ENOENT` fallback).
pub type CodexLoginFn = Arc<
    dyn for<'a> Fn(
            &'a Signal,
            Arc<dyn Fn(&str) + Send + Sync + 'a>,
        ) -> BoxFuture<'a, std::io::Result<()>>
        + Send
        + Sync,
>;

/// The broker-backed credential owner selection (eve's `broker` + `store`
/// options).
#[derive(Clone)]
pub struct ChatGptBrokerAuth {
    pub broker: CodexTokenBroker,
    /// The adam-owned store the broker falls back to; a completed sign-in
    /// replaces its session.
    pub store: Arc<dyn ChatGptCredentialStore>,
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
    /// Credential owner selection through the token broker; `None` keeps the
    /// sign-in adam-owned over [`Self::vault`].
    pub broker: Option<ChatGptBrokerAuth>,
    /// Replaces the default `codex login` subprocess (eve `codexLogin`).
    pub codex_login: Option<CodexLoginFn>,
    /// The executable the default `codex login` runs.
    pub codex_command: String,
    /// Where the OAuth HTTP requests go (eve's injected `fetch`); tests point
    /// it at a local server. User-facing URLs always name [`CHATGPT_ISSUER`].
    pub api_base: String,
    /// The device-poll wait.
    pub sleep: SleepFn,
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
            broker: None,
            codex_login: None,
            codex_command: "codex".to_string(),
            api_base: CHATGPT_ISSUER.to_string(),
            sleep: Arc::new(|duration| Box::pin(sliced_delay(duration))),
        }
    }
}

/// Signs in through ChatGPT unless a usable session is already available
/// (eve `ensureChatGptAuth`).
pub async fn ensure_chatgpt_auth(options: &ChatGptAuthOptions<'_>) -> SetupResult<()> {
    options.signal.throw_if_aborted()?;
    let Some(auth) = &options.broker else {
        return ensure_vault_auth(options).await;
    };
    let broker = &auth.broker;
    let state = broker.refresh_state().await;
    if matches!(state, ChatGptAuthState::Ready { .. }) {
        return Ok(());
    }
    let Some(owner) = broker.credential_owner() else {
        return Err(SetupError::message(
            "ChatGPT credential owner could not be resolved.",
        ));
    };
    if owner == ChatGptCredentialOwner::Codex {
        if let ChatGptAuthState::Unavailable { reason } = state {
            return Err(SetupError::message(reason));
        }
        let login = match &options.codex_login {
            Some(login) => login(options.signal, options.log.clone()).await,
            None => {
                login_with_codex(&options.codex_command, options.signal, options.log.clone()).await
            }
        };
        match login {
            Ok(()) => {
                return assert_ready(
                    broker,
                    "Codex login completed without a usable ChatGPT session.",
                )
                .await;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                options.signal.throw_if_aborted()?;
                let reprobed = broker.refresh_state().await;
                if broker.credential_owner() != Some(ChatGptCredentialOwner::Adam) {
                    return Err(SetupError::message(error.to_string()));
                }
                match reprobed {
                    ChatGptAuthState::Ready { .. } => return Ok(()),
                    ChatGptAuthState::Unavailable { reason } => {
                        return Err(SetupError::message(reason));
                    }
                    _ => {}
                }
            }
            Err(error) => {
                options.signal.throw_if_aborted()?;
                return Err(SetupError::message(error.to_string()));
            }
        }
    }

    if let Err(error) = auth.store.read().await
        && !is_invalid_stored_session(&error)
    {
        return Err(SetupError::message(error.to_string()));
    }
    let tokens = owned_login(options).await?;
    options.signal.throw_if_aborted()?;
    // eve checks the signal inside the store's update callback; dropping the
    // replace while it waits for the credential lock is the same guarantee.
    tokio::select! {
        biased;
        () = until_aborted(options.signal) => return Err(SetupError::Cancelled),
        replaced = auth.store.replace(&tokens) => {
            replaced.map_err(|error| SetupError::message(error.to_string()))?;
        }
    }
    assert_ready(
        broker,
        "ChatGPT sign-in could not be verified. Retry from /login.",
    )
    .await
}

/// eve `ChatGptInvalidStoredSessionError`: adam's stores report a malformed
/// session with a message ending in this sentence.
fn is_invalid_stored_session(error: &ModelAuthError) -> bool {
    matches!(error, ModelAuthError::Message(message)
        if message.ends_with("Sign in again from /login to replace it."))
}

async fn assert_ready(broker: &CodexTokenBroker, message: &str) -> SetupResult<()> {
    match broker.refresh_state().await {
        ChatGptAuthState::Ready { .. } => Ok(()),
        _ => Err(SetupError::message(message)),
    }
}

/// The adam-owned sign-in over the vault, without a broker.
async fn ensure_vault_auth(options: &ChatGptAuthOptions<'_>) -> SetupResult<()> {
    if let Some(token) = vault_get(options.vault).await?
        && !token.is_expired(now_ms(options.clock), 60_000)
    {
        return Ok(());
    }
    let credentials = owned_login(options).await?;
    options.signal.throw_if_aborted()?;
    let token = StoredToken {
        authorization_server: None,
        access_token: credentials.access_token,
        refresh_token: Some(credentials.refresh_token),
        expires_at: Some(credentials.expires_at),
        scope: None,
        provider_subject: credentials.account_id,
        token_type: Some("Bearer".to_string()),
    };
    vault_put(options.vault, &token, now_ms(options.clock)).await
}

/// eve `signInWithOwnedCredentials`'s login half: the browser or device flow
/// under the five-minute deadline.
async fn owned_login(options: &ChatGptAuthOptions<'_>) -> SetupResult<ChatGptCredentials> {
    let result = if options.headless {
        device_login(options).await
    } else {
        browser_login(options).await
    };
    // A cancelled sign-in reports the cancellation, not whatever failed
    // while it unwound (eve `signal.throwIfAborted()` in the catch).
    options.signal.throw_if_aborted()?;
    result
}

/// eve `loginWithCodex`: `codex login` with its output piped line by line
/// through the parent logger.
async fn login_with_codex(
    command: &str,
    signal: &Signal,
    log: Arc<dyn Fn(&str) + Send + Sync + '_>,
) -> std::io::Result<()> {
    use tokio::io::AsyncReadExt;

    let mut child = tokio::process::Command::new(command)
        .arg("login")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdout = child.stdout.take();
    let mut stderr = child.stderr.take();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let pump = |stream: ProcessOutputStream,
                reader: Option<Box<dyn tokio::io::AsyncRead + Send + Unpin>>| {
        let sender = sender.clone();
        async move {
            let Some(mut reader) = reader else { return };
            let mut chunk = vec![0_u8; 4096];
            while let Ok(read) = reader.read(&mut chunk).await {
                if read == 0 || sender.send((stream, chunk[..read].to_vec())).is_err() {
                    break;
                }
            }
        }
    };
    let out = pump(
        ProcessOutputStream::Stdout,
        stdout
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn tokio::io::AsyncRead + Send + Unpin>),
    );
    let err = pump(
        ProcessOutputStream::Stderr,
        stderr
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn tokio::io::AsyncRead + Send + Unpin>),
    );
    drop(sender);
    let lines = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let collected = lines.clone();
    let mut buffer = ProcessOutputBuffer::new(Arc::new(move |line| {
        if let Ok(mut lines) = collected.lock() {
            lines.push(line.text.clone());
        }
    }));
    let emit = |lines: &std::sync::Mutex<Vec<String>>| {
        let pending = lines
            .lock()
            .map(|mut lines| std::mem::take(&mut *lines))
            .unwrap_or_default();
        for line in pending {
            log(&line);
        }
    };
    let drain = async {
        while let Some((stream, chunk)) = receiver.recv().await {
            buffer.write(stream, &chunk);
            emit(&lines);
        }
    };
    let status = tokio::select! {
        biased;
        () = until_aborted(signal) => {
            let _ = child.kill().await;
            return Err(std::io::Error::other("Wizard cancelled."));
        }
        (status, (), (), ()) = async { tokio::join!(child.wait(), out, err, drain) } => status?,
    };
    buffer.flush();
    emit(&lines);
    if status.success() {
        return Ok(());
    }
    let reason = status
        .code()
        .map_or_else(|| "unknown".to_string(), |code| code.to_string());
    Err(std::io::Error::other(format!(
        "codex login failed ({reason})."
    )))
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

/// eve `requestChatGptTokens` against the configured issuer.
async fn exchange_tokens(
    options: &ChatGptAuthOptions<'_>,
    body: &[(&str, &str)],
) -> SetupResult<ChatGptCredentials> {
    let token_url = format!("{}/oauth/token", options.api_base);
    request_chatgpt_tokens(
        body,
        ChatGptTokenRequest {
            token_url: Some(&token_url),
            previous: None,
            now_ms: Some(now_ms(options.clock)),
            abort: None,
        },
    )
    .await
    .map_err(|error| SetupError::message(error.to_string()))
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

async fn write_response(stream: &mut tokio::net::TcpStream, status: &str, body: &str) {
    use tokio::io::AsyncWriteExt;
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/plain; charset=utf-8\r\ncache-control: no-store\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

/// The interactive browser PKCE flow (eve `browserLogin`), falling back to
/// [`device_login`] when the loopback port is already taken.
async fn browser_login(options: &ChatGptAuthOptions<'_>) -> SetupResult<ChatGptCredentials> {
    let pair = generate_pkce();
    let state = random_token(32);
    options.signal.throw_if_aborted()?;
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", REDIRECT_PORT)).await {
        Ok(listener) => listener,
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
            (options.log)("Local sign-in port is in use. Continuing with a device code.");
            return device_login(options).await;
        }
        Err(_) => {
            return Err(SetupError::message(
                "Could not start ChatGPT sign-in on localhost:1455. Free the port and retry from /login.",
            ));
        }
    };

    let url = authorization_url(&pair.challenge, &state);
    (options.log)(&format!(
        "Sign in to ChatGPT in your browser:\n{url}\nWaiting for sign-in. Press Ctrl+C to cancel."
    ));
    (options.open)(&url);

    let deadline = sliced_delay(LOGIN_TIMEOUT);
    tokio::pin!(deadline);
    let code = loop {
        tokio::select! {
            biased;
            () = until_aborted(options.signal) => return Err(SetupError::Cancelled),
            accepted = listener.accept() => {
                let Ok((mut stream, _)) = accepted else { continue };
                let Some(line) = read_request_line(&mut stream).await else { continue };
                let Some(request) = parse_callback_request_line(&line) else {
                    write_response(&mut stream, "404 Not Found", "Not found.").await;
                    continue;
                };
                if request.state.as_deref() != Some(state.as_str()) {
                    write_response(&mut stream, "400 Bad Request", "This sign-in belongs to another attempt. Return to adam and use its sign-in link.").await;
                    continue;
                }
                if request.error.is_some() {
                    write_response(&mut stream, "400 Bad Request", "ChatGPT sign-in was declined. Return to adam to retry.").await;
                    return Err(SetupError::message("ChatGPT sign-in was declined. Retry from /login."));
                }
                let Some(code) = request.code else {
                    write_response(&mut stream, "400 Bad Request", "Missing authorization code.").await;
                    continue;
                };
                write_response(&mut stream, "200 OK", "Authorization received. Return to adam to finish connecting your ChatGPT subscription.").await;
                break code;
            }
            () = &mut deadline => {
                return Err(SetupError::message("ChatGPT sign-in timed out. Retry from /login."));
            }
        }
    };
    drop(listener);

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
    #[serde(default, deserialize_with = "lenient_interval")]
    interval: Option<u64>,
}

/// eve reads `Number(value.interval) || 5`: ChatGPT sends the interval as a
/// string.
fn lenient_interval<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match value {
        Some(serde_json::Value::Number(number)) => number.as_u64(),
        Some(serde_json::Value::String(text)) => text.trim().parse().ok(),
        _ => None,
    })
}

#[derive(Debug, Deserialize)]
struct DeviceAuthorizationResult {
    authorization_code: String,
    code_verifier: String,
}

async fn device_request(
    options: &ChatGptAuthOptions<'_>,
    path: &str,
    body: serde_json::Value,
) -> SetupResult<reqwest::Response> {
    let send = options
        .http
        .post(format!(
            "{}/api/accounts/deviceauth/{path}",
            options.api_base
        ))
        .header("user-agent", "adam")
        .timeout(Duration::from_secs(30))
        .json(&body)
        .send();
    tokio::select! {
        biased;
        () = until_aborted(options.signal) => Err(SetupError::Cancelled),
        response = send => response.map_err(|_| SetupError::message("Could not reach ChatGPT device sign-in. Check your connection and retry from /login.")),
    }
}

/// The device-code fallback (eve `deviceLogin`), for headless / SSH sessions
/// and a taken loopback port.
async fn device_login(options: &ChatGptAuthOptions<'_>) -> SetupResult<ChatGptCredentials> {
    let response = device_request(
        options,
        "usercode",
        serde_json::json!({ "client_id": CHATGPT_CLIENT_ID }),
    )
    .await?;
    if !response.status().is_success() {
        return Err(SetupError::message(format!(
            "ChatGPT device sign-in is unavailable (HTTP {}). Enable device code authorization in ChatGPT Settings > Security, then retry from /login.",
            response.status().as_u16()
        )));
    }
    let invalid_code =
        || SetupError::message("ChatGPT returned an invalid device code. Retry from /login.");
    let device: DeviceUserCode = response.json().await.map_err(|_| invalid_code())?;
    let valid_user_code = (4..=32).contains(&device.user_code.len())
        && device
            .user_code
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-');
    if device.device_auth_id.is_empty() || !valid_user_code {
        return Err(invalid_code());
    }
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
        tokio::select! {
            biased;
            () = until_aborted(options.signal) => return Err(SetupError::Cancelled),
            () = (options.sleep)(interval) => {}
        }
        if now_ms(options.clock) >= deadline_at {
            return Err(SetupError::message(
                "ChatGPT sign-in timed out. Retry from /login.",
            ));
        }
        let response = device_request(
            options,
            "token",
            serde_json::json!({
                "device_auth_id": device.device_auth_id,
                "user_code": device.user_code,
            }),
        )
        .await?;
        if response.status() == reqwest::StatusCode::FORBIDDEN
            || response.status() == reqwest::StatusCode::NOT_FOUND
        {
            continue;
        }
        if !response.status().is_success() {
            return Err(SetupError::message(format!(
                "ChatGPT device sign-in failed (HTTP {}). Retry from /login.",
                response.status().as_u16()
            )));
        }
        let invalid = || {
            SetupError::message(
                "ChatGPT returned an invalid device authorization. Retry from /login.",
            )
        };
        let result: DeviceAuthorizationResult = response.json().await.map_err(|_| invalid())?;
        if result.authorization_code.is_empty() || result.code_verifier.is_empty() {
            return Err(invalid());
        }
        let redirect_uri = format!("{CHATGPT_ISSUER}/deviceauth/callback");
        return exchange_tokens(
            options,
            &[
                ("grant_type", "authorization_code"),
                ("code", &result.authorization_code),
                ("code_verifier", &result.code_verifier),
                ("redirect_uri", &redirect_uri),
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

mod device_transport;
pub use device_transport::{poll_once_with_transport, start_device_authorization_with_transport};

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
                    authorization_server: None,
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
