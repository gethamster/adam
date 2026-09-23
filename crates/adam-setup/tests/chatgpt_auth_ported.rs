//! Ports of eve `setup/flows/chatgpt-auth.test.ts` ("ChatGPT device
//! sign-in").
//!
//! eve drives `ensureChatGptAuth` through a `CodexTokenBroker` over a fake
//! credential store and a mocked `fetch`; adam drives it through
//! `adam_model`'s [`CodexTokenBroker`] over a fake [`ChatGptCredentialStore`],
//! with a `wiremock` server behind [`ChatGptAuthOptions::api_base`] and an
//! injected poll sleep standing in for vitest's fake timers.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_model::model_auth::chatgpt::app_server::CodexAppServer;
use adam_model::model_auth::chatgpt::credential_store::{
    ChatGptCredentialStore, ChatGptStoredCredentials,
};
use adam_model::model_auth::chatgpt::oauth::ChatGptCredentials;
use adam_model::model_auth::chatgpt::{
    ChatGptAuthState, ChatGptCredentialOwner, ChatGptToken, CodexTokenBroker,
};
use adam_model::model_auth::{ModelAuthError, ModelAuthResult};
use adam_oauth::vault::{TokenVault, VaultKey};
use adam_setup::env::Clock;
use adam_setup::flows::chatgpt_auth::{
    ChatGptAuthOptions, ChatGptBrokerAuth, CodexLoginFn, ensure_chatgpt_auth,
};
use adam_setup::step::Signal;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

/// eve's `setup()` store: an in-memory session, with scripted read failures
/// and an optional credential lock around `replace`.
#[derive(Default)]
struct FakeStore {
    credentials: Mutex<Option<ChatGptCredentials>>,
    read_errors: Mutex<VecDeque<ModelAuthError>>,
    replace_calls: AtomicUsize,
    saved: AtomicUsize,
    lock: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
}

impl FakeStore {
    fn failing_reads(errors: Vec<ModelAuthError>) -> Self {
        Self {
            read_errors: Mutex::new(errors.into()),
            ..Self::default()
        }
    }

    fn signed_in(credentials: ChatGptCredentials) -> Self {
        Self {
            credentials: Mutex::new(Some(credentials)),
            ..Self::default()
        }
    }

    fn stored(&self) -> Option<ChatGptCredentials> {
        self.credentials.lock().expect("lock").clone()
    }
}

impl ChatGptCredentialStore for FakeStore {
    fn read(&self) -> BoxFuture<'_, ModelAuthResult<Option<ChatGptStoredCredentials>>> {
        Box::pin(async move {
            if let Some(error) = self.read_errors.lock().expect("lock").pop_front() {
                return Err(error);
            }
            Ok(self.stored().map(ChatGptStoredCredentials::Live))
        })
    }

    fn resolve_token(
        &self,
        force_refresh: bool,
        _now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async move {
            match self.stored() {
                Some(credentials) => Ok(ChatGptToken {
                    token: credentials.access_token,
                    account_id: credentials.account_id,
                    account_label: credentials.account_label,
                    expires_at: Some(credentials.expires_at),
                }),
                None if force_refresh => Err(ModelAuthError::ChatGptSignInRequired),
                None => Err(ModelAuthError::ChatGptSignedOut("signed out".into())),
            }
        })
    }

    fn replace<'a>(
        &'a self,
        credentials: &'a ChatGptCredentials,
    ) -> BoxFuture<'a, ModelAuthResult<()>> {
        Box::pin(async move {
            self.replace_calls.fetch_add(1, Ordering::SeqCst);
            if let Some((started, release)) = &self.lock {
                started.notify_one();
                release.notified().await;
            }
            *self.credentials.lock().expect("lock") = Some(credentials.clone());
            self.saved.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

/// eve `missingCodexAppServer`.
struct MissingCodex;

impl CodexAppServer for MissingCodex {
    fn resolve_token(&self, _: bool, _: u64) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async { Err(ModelAuthError::CodexBinaryNotFound) })
    }
}

/// A Codex app-server that is signed out until `signed_in` flips.
struct CodexOwner {
    signed_in: Arc<dyn Fn() -> bool + Send + Sync>,
    restarts: AtomicUsize,
}

impl CodexAppServer for CodexOwner {
    fn resolve_token(&self, _: bool, _: u64) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async move {
            if !(self.signed_in)() {
                return Err(ModelAuthError::ChatGptSignedOut("signed out".into()));
            }
            Ok(ChatGptToken {
                token: "codex-token".into(),
                account_id: None,
                account_label: None,
                expires_at: None,
            })
        })
    }

    fn restart(&self) {
        self.restarts.fetch_add(1, Ordering::SeqCst);
    }
}

/// An app-server that fails for a reason other than a missing binary.
struct BrokenCodex;

impl CodexAppServer for BrokenCodex {
    fn resolve_token(&self, _: bool, _: u64) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async { Err(ModelAuthError::message("Codex protocol failed")) })
    }
}

/// A clock the injected poll sleep advances (vitest's fake timers).
#[derive(Default)]
struct ManualClock(AtomicI64);

impl Clock for ManualClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp_millis(1_800_000_000_000 + self.0.load(Ordering::SeqCst))
            .expect("timestamp")
    }
}

/// Replies with each queued response once, then repeats the last one.
struct Sequence(Mutex<VecDeque<ResponseTemplate>>);

impl Sequence {
    fn new(responses: Vec<ResponseTemplate>) -> Self {
        Self(Mutex::new(responses.into()))
    }
}

impl Respond for Sequence {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let mut queue = self.0.lock().expect("lock");
        if queue.len() > 1 {
            queue.pop_front().expect("queued response")
        } else {
            queue.front().cloned().expect("queued response")
        }
    }
}

fn json(value: serde_json::Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(value)
}

fn device() -> ResponseTemplate {
    json(serde_json::json!({
        "device_auth_id": "device-id",
        "user_code": "ABCD-EFGH",
        "interval": "1",
    }))
}

fn authorization() -> ResponseTemplate {
    json(serde_json::json!({ "authorization_code": "code", "code_verifier": "verifier" }))
}

fn tokens() -> ResponseTemplate {
    json(serde_json::json!({
        "access_token": "access",
        "refresh_token": "refresh",
        "expires_in": 3600,
    }))
}

async fn server(usercode: Vec<ResponseTemplate>, token: Vec<ResponseTemplate>) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/accounts/deviceauth/usercode"))
        .respond_with(Sequence::new(usercode))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/accounts/deviceauth/token"))
        .respond_with(Sequence::new(token))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(tokens())
        .mount(&server)
        .await;
    server
}

async fn requests(server: &MockServer) -> Vec<Request> {
    server.received_requests().await.unwrap_or_default()
}

/// eve `setup()`: the shared harness around one `ensureChatGptAuth` call.
struct Harness {
    vault: TokenVault,
    clock: Arc<ManualClock>,
    opened: Arc<Mutex<Vec<String>>>,
    logged: Arc<Mutex<Vec<String>>>,
}

impl Harness {
    async fn new() -> Self {
        let pool = adam_oauth::db::open_in_memory().await.expect("pool");
        Self {
            vault: TokenVault::new(pool, VaultKey::derive("test-secret")),
            clock: Arc::new(ManualClock::default()),
            opened: Arc::default(),
            logged: Arc::default(),
        }
    }

    /// Headless options whose poll sleep advances the manual clock instantly.
    fn options<'a>(
        &'a self,
        signal: &'a Signal,
        broker: ChatGptBrokerAuth,
        base: &str,
    ) -> ChatGptAuthOptions<'a> {
        let mut options = ChatGptAuthOptions::new(&self.vault, self.clock.as_ref(), signal);
        let opened = self.opened.clone();
        options.open = Arc::new(move |url: &str| opened.lock().expect("lock").push(url.into()));
        let logged = self.logged.clone();
        options.log = Arc::new(move |line: &str| logged.lock().expect("lock").push(line.into()));
        options.headless = true;
        options.broker = Some(broker);
        options.api_base = base.to_string();
        let clock = self.clock.clone();
        options.sleep = Arc::new(move |duration: Duration| {
            clock
                .0
                .fetch_add(duration.as_millis() as i64, Ordering::SeqCst);
            Box::pin(async {})
        });
        options
    }

    fn opened(&self) -> Vec<String> {
        self.opened.lock().expect("lock").clone()
    }

    fn logged(&self) -> Vec<String> {
        self.logged.lock().expect("lock").clone()
    }
}

fn broker(app: Arc<dyn CodexAppServer>, store: Arc<FakeStore>) -> ChatGptBrokerAuth {
    ChatGptBrokerAuth {
        broker: CodexTokenBroker::new(app, store.clone(), Arc::new(|| 0)),
        store,
    }
}

fn locked() -> ModelAuthError {
    ModelAuthError::message("OS secret store is locked")
}

fn malformed() -> ModelAuthError {
    ModelAuthError::message(
        "The ChatGPT session in the OS secret store is invalid. Sign in again from /login to replace it.",
    )
}

// ---------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------

/// eve: "reports unavailable secure storage before opening OAuth"
#[tokio::test]
async fn reports_unavailable_secure_storage_before_opening_oauth() {
    let harness = Harness::new().await;
    let server = server(vec![device()], vec![authorization()]).await;
    let store = Arc::new(FakeStore::failing_reads(vec![locked()]));
    let signal = Signal::none();
    let options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );
    let error = ensure_chatgpt_auth(&options).await.expect_err("locked");
    assert!(error.to_string().contains("OS secret store is locked"));
    assert!(harness.opened().is_empty());
    assert!(requests(&server).await.is_empty());
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 0);
}

/// eve: "checks secure storage even after the broker was previously signed out"
#[tokio::test]
async fn checks_secure_storage_even_after_the_broker_was_previously_signed_out() {
    let harness = Harness::new().await;
    let server = server(vec![device()], vec![authorization()]).await;
    let store = Arc::new(FakeStore::default());
    let auth = broker(Arc::new(MissingCodex), store.clone());
    assert_eq!(
        auth.broker.refresh_state().await,
        ChatGptAuthState::SignedOut
    );
    store.read_errors.lock().expect("lock").push_back(locked());
    let signal = Signal::none();
    let options = harness.options(&signal, auth, &server.uri());
    let error = ensure_chatgpt_auth(&options).await.expect_err("locked");
    assert!(error.to_string().contains("OS secret store is locked"));
    assert!(harness.opened().is_empty());
    assert!(requests(&server).await.is_empty());
}

/// eve: "allows a new sign-in to replace malformed secure credentials"
#[tokio::test]
async fn allows_a_new_sign_in_to_replace_malformed_secure_credentials() {
    let harness = Harness::new().await;
    let server = server(vec![device()], vec![authorization()]).await;
    let store = Arc::new(FakeStore::failing_reads(vec![malformed(), malformed()]));
    let signal = Signal::none();
    let options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );
    ensure_chatgpt_auth(&options).await.expect("signed in");
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 1);
    assert_eq!(store.stored().expect("stored").access_token, "access");
}

/// eve: "uses Codex login when app-server owns the credentials"
#[tokio::test]
async fn uses_codex_login_when_app_server_owns_the_credentials() {
    let harness = Harness::new().await;
    let store = Arc::new(FakeStore::default());
    let signed_in = Arc::new(AtomicBool::new(false));
    let flag = signed_in.clone();
    let app = Arc::new(CodexOwner {
        signed_in: Arc::new(move || flag.load(Ordering::SeqCst)),
        restarts: AtomicUsize::new(0),
    });
    let auth = broker(app.clone(), store.clone());
    let codex_broker = auth.broker.clone();
    let logins = Arc::new(AtomicUsize::new(0));
    let counted = logins.clone();
    let codex_login: CodexLoginFn = Arc::new(move |_signal, _log| {
        counted.fetch_add(1, Ordering::SeqCst);
        signed_in.store(true, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    });
    let signal = Signal::none();
    let mut options = harness.options(&signal, auth, "http://127.0.0.1:9");
    options.codex_login = Some(codex_login);

    ensure_chatgpt_auth(&options).await.expect("codex login");

    assert_eq!(logins.load(Ordering::SeqCst), 1);
    assert_eq!(app.restarts.load(Ordering::SeqCst), 1);
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 0);
    assert!(harness.opened().is_empty());
    assert_eq!(
        codex_broker.credential_owner(),
        Some(ChatGptCredentialOwner::Codex)
    );
}

/// eve: "pipes Codex login output through the parent logger" (a real
/// `codex login` stand-in script instead of a mocked `spawn`).
#[cfg(unix)]
#[tokio::test]
async fn pipes_codex_login_output_through_the_parent_logger() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let marker = dir.path().join("signed-in");
    let script = dir.path().join("codex");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\n[ \"$1\" = login ] || exit 9\nprintf 'Starting local login server.\\nOpen the browser'\nprintf 'Waiting for authentication.\\n' >&2\ntouch '{}'\n",
            marker.display()
        ),
    )
    .expect("script");
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");

    let harness = Harness::new().await;
    let store = Arc::new(FakeStore::default());
    let seen = marker.clone();
    let app = Arc::new(CodexOwner {
        signed_in: Arc::new(move || seen.exists()),
        restarts: AtomicUsize::new(0),
    });
    let signal = Signal::none();
    let mut options = harness.options(
        &signal,
        broker(app.clone(), store.clone()),
        "http://127.0.0.1:9",
    );
    options.codex_command = script.display().to_string();

    ensure_chatgpt_auth(&options).await.expect("codex login");

    let logged = harness.logged();
    for line in [
        "Starting local login server.",
        "Waiting for authentication.",
        "Open the browser",
    ] {
        assert!(logged.iter().any(|entry| entry == line), "{logged:?}");
    }
    assert_eq!(app.restarts.load(Ordering::SeqCst), 1);
}

/// eve: "does not fall back when app-server fails for a reason other than a
/// missing binary"
#[tokio::test]
async fn does_not_fall_back_when_app_server_fails_for_a_reason_other_than_a_missing_binary() {
    let harness = Harness::new().await;
    let store = Arc::new(FakeStore::default());
    let logins = Arc::new(AtomicUsize::new(0));
    let counted = logins.clone();
    let codex_login: CodexLoginFn = Arc::new(move |_signal, _log| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    });
    let signal = Signal::none();
    let mut options = harness.options(
        &signal,
        broker(Arc::new(BrokenCodex), store.clone()),
        "http://127.0.0.1:9",
    );
    options.codex_login = Some(codex_login);

    let error = ensure_chatgpt_auth(&options).await.expect_err("broken");
    assert!(error.to_string().contains("Codex protocol failed"));
    assert_eq!(logins.load(Ordering::SeqCst), 0);
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 0);
}

/// eve: "completes a first sign-in after pending polls without any Codex
/// credentials"
#[tokio::test]
async fn completes_a_first_sign_in_after_pending_polls_without_any_codex_credentials() {
    let harness = Harness::new().await;
    let server = server(
        vec![device()],
        vec![
            ResponseTemplate::new(403),
            ResponseTemplate::new(404),
            authorization(),
        ],
    )
    .await;
    let store = Arc::new(FakeStore::default());
    let signal = Signal::none();
    let options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );

    ensure_chatgpt_auth(&options).await.expect("signed in");

    assert_eq!(
        harness.opened(),
        vec!["https://auth.openai.com/codex/device"]
    );
    assert!(harness.logged()[0].contains("ABCD-EFGH"));
    let requests = requests(&server).await;
    assert_eq!(requests.len(), 5);
    let poll: serde_json::Value = serde_json::from_slice(&requests[1].body).expect("poll body");
    assert_eq!(
        poll,
        serde_json::json!({ "device_auth_id": "device-id", "user_code": "ABCD-EFGH" })
    );
    let exchange: std::collections::HashMap<String, String> =
        url::form_urlencoded::parse(&requests[4].body)
            .into_owned()
            .collect();
    assert_eq!(
        exchange.get("redirect_uri").map(String::as_str),
        Some("https://auth.openai.com/deviceauth/callback")
    );
    assert_eq!(
        exchange.get("code_verifier").map(String::as_str),
        Some("verifier")
    );
    let stored = store.stored().expect("stored");
    assert_eq!(stored.access_token, "access");
    assert_eq!(stored.refresh_token, "refresh");
}

/// eve: "explains disabled device authorization without exposing provider
/// content"
#[tokio::test]
async fn explains_disabled_device_authorization_without_exposing_provider_content() {
    let harness = Harness::new().await;
    let server = server(
        vec![ResponseTemplate::new(403).set_body_string("secret")],
        vec![authorization()],
    )
    .await;
    let store = Arc::new(FakeStore::default());
    let signal = Signal::none();
    let options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );
    let error = ensure_chatgpt_auth(&options)
        .await
        .expect_err("disabled")
        .to_string();
    assert!(error.contains("Settings > Security"), "{error}");
    assert!(!error.contains("secret"));
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 0);
}

/// eve: "bounds pending device sign-in to five minutes"
#[tokio::test]
async fn bounds_pending_device_sign_in_to_five_minutes() {
    let harness = Harness::new().await;
    let server = server(vec![device()], vec![ResponseTemplate::new(404)]).await;
    let store = Arc::new(FakeStore::default());
    let signal = Signal::none();
    let options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );
    let error = ensure_chatgpt_auth(&options).await.expect_err("timeout");
    assert!(error.to_string().contains("timed out"), "{error}");
    assert!(harness.clock.0.load(Ordering::SeqCst) >= 300_000);
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 0);
}

/// eve: "cancels polling without storing a partial session"
#[tokio::test]
async fn cancels_polling_without_storing_a_partial_session() {
    let harness = Harness::new().await;
    let server = server(vec![device()], vec![ResponseTemplate::new(404)]).await;
    let store = Arc::new(FakeStore::default());
    let (signal, aborter) = Signal::new();
    let mut options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );
    // The first poll wait is where the user cancels.
    options.sleep = Arc::new(move |_| {
        aborter.abort();
        Box::pin(futures::future::pending())
    });
    let error = ensure_chatgpt_auth(&options).await.expect_err("cancelled");
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 0);
}

/// eve: "does not save a login cancelled while waiting for the credential lock"
#[tokio::test]
async fn does_not_save_a_login_cancelled_while_waiting_for_the_credential_lock() {
    let harness = Harness::new().await;
    let server = server(vec![device()], vec![authorization()]).await;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let store = Arc::new(FakeStore {
        lock: Some((started.clone(), release.clone())),
        ..FakeStore::default()
    });
    let (signal, aborter) = Signal::new();
    let options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );
    let control = async {
        started.notified().await;
        aborter.abort();
    };
    let (result, ()) = tokio::join!(ensure_chatgpt_auth(&options), control);
    release.notify_one();
    let error = result.expect_err("cancelled");
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert_eq!(store.replace_calls.load(Ordering::SeqCst), 1);
    assert_eq!(store.saved.load(Ordering::SeqCst), 0);
    assert!(store.stored().is_none());
}

/// eve: "reuses an existing eve login without opening a browser"
#[tokio::test]
async fn reuses_an_existing_login_without_opening_a_browser() {
    let harness = Harness::new().await;
    let server = server(vec![device()], vec![authorization()]).await;
    let store = Arc::new(FakeStore::signed_in(ChatGptCredentials {
        access_token: "access".into(),
        refresh_token: "refresh".into(),
        expires_at: u64::MAX / 2,
        account_id: None,
        account_label: None,
    }));
    let signal = Signal::none();
    let options = harness.options(
        &signal,
        broker(Arc::new(MissingCodex), store.clone()),
        &server.uri(),
    );
    ensure_chatgpt_auth(&options).await.expect("reused");
    assert!(harness.opened().is_empty());
    assert!(requests(&server).await.is_empty());
}
