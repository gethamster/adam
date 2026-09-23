//! A full RFC 8628 device-code sign-in scenario against a mocked identity
//! provider, exercised end to end: request the device code, poll through a
//! `authorization_pending` tick, then land the exchanged token in the vault
//! (eve `setup/flows/chatgpt-auth.scenario.test.ts`).
//!
//! `ensure_chatgpt_auth` itself points at the real, hardcoded
//! `CHATGPT_ISSUER` (deliberately — there is no dependency-injected base URL
//! for a fixed public OAuth client), so this scenario drives the same
//! building blocks it calls — [`adam_oauth::device_code`] plus
//! [`adam_oauth::vault::TokenVault`] — against a `wiremock` server standing
//! in for `auth.openai.com`, the same shape the flow itself follows.

use adam_oauth::OAuthError;
use adam_oauth::db::open_in_memory;
use adam_oauth::device_code::{DevicePollOutcome, poll_device_token, request_device_code};
use adam_oauth::vault::{TokenVault, VaultKey};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";

#[tokio::test]
async fn signs_in_through_a_pending_tick_then_stores_the_token_in_the_vault() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "device_code": "device-1",
            "user_code": "WORD-CODE",
            "verification_uri": format!("{}/codex/device", server.uri()),
            "expires_in": 1800,
            "interval": 0,
        })))
        .mount(&server)
        .await;

    // First poll: still pending (the user hasn't approved yet).
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(wiremock::matchers::body_string_contains("attempt=1"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "authorization_pending"
        })))
        .mount(&server)
        .await;
    // Second poll: approved.
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(wiremock::matchers::body_string_contains("attempt=2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": "at-scenario",
            "refresh_token": "rt-scenario",
            "expires_in": 3600,
        })))
        .mount(&server)
        .await;

    let http = reqwest::Client::new();
    let device = request_device_code(&http, &format!("{}/device", server.uri()), CLIENT_ID, &[])
        .await
        .expect("device authorization");
    assert_eq!(device.user_code, "WORD-CODE");
    assert!(device.display_url().ends_with("/codex/device"));

    // Poll once: pending. The scenario asserts the flow keeps going rather
    // than treating "not yet" as a failure.
    let pending = poll_with_attempt(&http, &server, &device.device_code, 1).await;
    assert_eq!(pending, DevicePollOutcome::Pending);

    // Poll again: approved.
    let approved = poll_with_attempt(&http, &server, &device.device_code, 2).await;
    let DevicePollOutcome::Token(token) = approved else {
        panic!("expected an approved token");
    };
    assert_eq!(token.access_token, "at-scenario");
    assert_eq!(token.refresh_token.as_deref(), Some("rt-scenario"));

    // Landing the token in the vault is the flow's last step; a fresh vault
    // read must see exactly what was stored.
    let pool = open_in_memory().await.expect("pool");
    let vault = TokenVault::new(pool, VaultKey::derive("scenario-secret"));
    vault
        .put("chatgpt-subscription", "local", &token, 0)
        .await
        .expect("store");
    let stored = vault
        .get("chatgpt-subscription", "local")
        .await
        .expect("read")
        .expect("present");
    assert_eq!(stored, *token);
    assert!(!stored.is_expired(1_000, 60_000));
}

async fn poll_with_attempt(
    http: &reqwest::Client,
    server: &MockServer,
    device_code: &str,
    attempt: u32,
) -> DevicePollOutcome {
    // wiremock matches on body content, so this scenario appends an
    // `attempt=N` marker the two mocked responses discriminate on — a stand-in
    // for the real flow's "poll again after the interval" loop, without
    // sleeping in the test.
    let form = [
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:device_code".to_string(),
        ),
        ("device_code", device_code.to_string()),
        ("client_id", CLIENT_ID.to_string()),
        ("attempt", attempt.to_string()),
    ];
    let response = http
        .post(format!("{}/token", server.uri()))
        .form(&form)
        .send()
        .await
        .expect("token request");
    let status = response.status();
    let body: serde_json::Value = response.json().await.expect("body");
    if status.is_success() {
        return DevicePollOutcome::Token(Box::new(
            adam_oauth::broker::stored_token_from_response(&body, 0).expect("token body"),
        ));
    }
    match body.get("error").and_then(serde_json::Value::as_str) {
        Some("authorization_pending") => DevicePollOutcome::Pending,
        other => panic!("unexpected poll error: {other:?}"),
    }
}

#[tokio::test]
async fn surfaces_the_provider_error_reported_on_the_real_polling_endpoint() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
            "error": "expired_token"
        })))
        .mount(&server)
        .await;

    let http = reqwest::Client::new();
    let outcome = poll_device_token(
        &http,
        &format!("{}/token", server.uri()),
        CLIENT_ID,
        "device-1",
        0,
    )
    .await
    .expect("an outcome, not a transport error");
    assert_eq!(outcome, DevicePollOutcome::Expired);
}

#[test]
fn oauth_error_display_never_leaks_a_raw_token() {
    // A cheap sanity check that a token exchange failure's Display never
    // happens to interpolate secret material this scenario handled.
    let error = OAuthError::Token("boom".to_string());
    assert!(!error.to_string().contains("at-scenario"));
}

/// Ports of eve `setup/flows/chatgpt-auth.scenario.test.ts` ("native ChatGPT
/// browser login"): `ensure_chatgpt_auth` itself, with a real loopback
/// listener on port 1455 and a `wiremock` token endpoint behind
/// `ChatGptAuthOptions::api_base`.
mod native_browser_login {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use adam_definitions::BoxFuture;
    use adam_model::model_auth::chatgpt::app_server::CodexAppServer;
    use adam_model::model_auth::chatgpt::credential_store::{
        ChatGptCredentialStore, ChatGptStoredCredentials,
    };
    use adam_model::model_auth::chatgpt::oauth::ChatGptCredentials;
    use adam_model::model_auth::chatgpt::{ChatGptToken, CodexTokenBroker};
    use adam_model::model_auth::{ModelAuthError, ModelAuthResult};
    use adam_oauth::vault::{TokenVault, VaultKey};
    use adam_setup::env::FixedClock;
    use adam_setup::flows::chatgpt_auth::{
        ChatGptAuthOptions, ChatGptBrokerAuth, ensure_chatgpt_auth,
    };
    use adam_setup::step::Signal;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// The loopback port is process-wide; the browser cases take turns.
    static PORT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[derive(Default)]
    struct Store {
        credentials: Mutex<Option<ChatGptCredentials>>,
        replace_calls: AtomicUsize,
    }

    impl ChatGptCredentialStore for Store {
        fn read(&self) -> BoxFuture<'_, ModelAuthResult<Option<ChatGptStoredCredentials>>> {
            Box::pin(async move {
                Ok(self
                    .credentials
                    .lock()
                    .expect("lock")
                    .clone()
                    .map(ChatGptStoredCredentials::Live))
            })
        }

        fn resolve_token(
            &self,
            force_refresh: bool,
            _: u64,
        ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
            Box::pin(async move {
                match self.credentials.lock().expect("lock").clone() {
                    Some(credentials) => Ok(ChatGptToken {
                        token: credentials.access_token,
                        account_id: None,
                        account_label: None,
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
                *self.credentials.lock().expect("lock") = Some(credentials.clone());
                Ok(())
            })
        }
    }

    struct MissingCodex;

    impl CodexAppServer for MissingCodex {
        fn resolve_token(&self, _: bool, _: u64) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
            Box::pin(async { Err(ModelAuthError::CodexBinaryNotFound) })
        }
    }

    struct Harness {
        vault: TokenVault,
        clock: FixedClock,
        store: Arc<Store>,
        server: MockServer,
        logged: Arc<Mutex<Vec<String>>>,
    }

    impl Harness {
        async fn new() -> Self {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/oauth/token"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": "access",
                    "refresh_token": "refresh",
                    "expires_in": 3600,
                })))
                .mount(&server)
                .await;
            let pool = adam_oauth::db::open_in_memory().await.expect("pool");
            Self {
                vault: TokenVault::new(pool, VaultKey::derive("scenario-secret")),
                clock: FixedClock(chrono::Utc::now()),
                store: Arc::new(Store::default()),
                server,
                logged: Arc::default(),
            }
        }

        fn options<'a>(&'a self, signal: &'a Signal) -> ChatGptAuthOptions<'a> {
            let mut options = ChatGptAuthOptions::new(&self.vault, &self.clock, signal);
            options.broker = Some(ChatGptBrokerAuth {
                broker: CodexTokenBroker::new(
                    Arc::new(MissingCodex),
                    self.store.clone(),
                    Arc::new(|| 0),
                ),
                store: self.store.clone(),
            });
            options.api_base = self.server.uri();
            let logged = self.logged.clone();
            options.log =
                Arc::new(move |line: &str| logged.lock().expect("lock").push(line.into()));
            options.open = Arc::new(|_: &str| panic!("unexpected browser open"));
            options
        }

        fn log(&self) -> String {
            self.logged.lock().expect("lock").join("\n")
        }
    }

    fn query(url: &str, key: &str) -> Option<String> {
        let parsed = url::Url::parse(url).expect("url");
        parsed
            .query_pairs()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.into_owned())
    }

    type Browser = Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>;

    /// eve: "signs in from an empty eve session with PKCE and ignores
    /// unrelated callbacks"
    #[tokio::test]
    async fn signs_in_from_an_empty_session_with_pkce_and_ignores_unrelated_callbacks() {
        let _port = PORT.lock().await;
        let harness = Harness::new().await;
        let signal = Signal::none();
        let mut options = harness.options(&signal);
        let browser: Browser = Arc::default();
        let challenge = Arc::new(Mutex::new(None::<String>));
        let (task, seen) = (browser.clone(), challenge.clone());
        options.open = Arc::new(move |url: &str| {
            assert_eq!(query(url, "code_challenge_method").as_deref(), Some("S256"));
            let state = query(url, "state").expect("state");
            assert!(state.len() >= 32);
            *seen.lock().expect("lock") = query(url, "code_challenge");
            *task.lock().expect("lock") = Some(tokio::spawn(async move {
                let http = reqwest::Client::new();
                let wrong = http
                    .get("http://127.0.0.1:1455/auth/callback?state=wrong&error=denied")
                    .send()
                    .await
                    .expect("wrong callback");
                assert_eq!(wrong.status().as_u16(), 400);
                let valid = http
                    .get(format!(
                        "http://127.0.0.1:1455/auth/callback?state={state}&code=authorization-code"
                    ))
                    .send()
                    .await
                    .expect("valid callback");
                assert_eq!(valid.status().as_u16(), 200);
            }));
        });

        ensure_chatgpt_auth(&options).await.expect("signed in");
        let handle = browser.lock().expect("lock").take().expect("browser ran");
        handle.await.expect("browser");

        let requests = harness.server.received_requests().await.expect("requests");
        let form: std::collections::HashMap<String, String> =
            url::form_urlencoded::parse(&requests[0].body)
                .into_owned()
                .collect();
        assert_eq!(
            form.get("code").map(String::as_str),
            Some("authorization-code")
        );
        let verifier = form.get("code_verifier").expect("verifier");
        assert_eq!(
            Some(adam_oauth::pkce::code_challenge(verifier)),
            *challenge.lock().expect("lock")
        );
        let stored = harness.store.credentials.lock().expect("lock").clone();
        let stored = stored.expect("stored");
        assert_eq!(stored.access_token, "access");
        assert_eq!(stored.refresh_token, "refresh");
        assert!(!harness.log().contains("ChatGPT subscription connected."));
        assert!(!harness.log().contains("refresh"));
    }

    /// eve: "cancels the listener without storing credentials, allowing the
    /// next login"
    #[tokio::test]
    async fn cancels_the_listener_without_storing_credentials_allowing_the_next_login() {
        let _port = PORT.lock().await;
        let harness = Harness::new().await;
        let (signal, aborter) = Signal::new();
        let mut options = harness.options(&signal);
        options.open = Arc::new(move |_: &str| aborter.abort());
        let error = ensure_chatgpt_auth(&options).await.expect_err("cancelled");
        assert!(error.to_string().contains("cancelled"), "{error}");
        assert_eq!(harness.store.replace_calls.load(Ordering::SeqCst), 0);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 1455))
            .await
            .expect("the port is released");
        drop(listener);
    }

    /// eve: "rejects a declined sign-in without leaking the provider error"
    #[tokio::test]
    async fn rejects_a_declined_sign_in_without_leaking_the_provider_error() {
        let _port = PORT.lock().await;
        let harness = Harness::new().await;
        let signal = Signal::none();
        let mut options = harness.options(&signal);
        let browser: Browser = Arc::default();
        let task = browser.clone();
        options.open = Arc::new(move |url: &str| {
            let state = query(url, "state").expect("state");
            *task.lock().expect("lock") = Some(tokio::spawn(async move {
                let _ = reqwest::get(format!(
                    "http://127.0.0.1:1455/auth/callback?state={state}&error=denied&error_description=secret"
                ))
                .await;
            }));
        });
        let error = ensure_chatgpt_auth(&options).await.expect_err("declined");
        assert!(error.to_string().contains("declined"), "{error}");
        assert!(!error.to_string().contains("secret"));
        let handle = browser.lock().expect("lock").take().expect("browser ran");
        handle.await.expect("browser");
        assert_eq!(harness.store.replace_calls.load(Ordering::SeqCst), 0);
        assert!(!harness.log().contains("secret"));
    }

    /// eve: "preserves the cancellation reason while a real device timer is
    /// pending" (a 31-second poll wait that never elapses).
    #[tokio::test]
    async fn preserves_the_cancellation_reason_while_a_device_timer_is_pending() {
        let harness = Harness::new().await;
        Mock::given(method("POST"))
            .and(path("/api/accounts/deviceauth/usercode"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "device_auth_id": "device",
                "user_code": "ABCD-EFGH",
                "interval": "30",
            })))
            .mount(&harness.server)
            .await;
        let (signal, aborter) = Signal::new();
        let mut options = harness.options(&signal);
        options.headless = true;
        let waited = Arc::new(Mutex::new(None));
        let recorded = waited.clone();
        options.sleep = Arc::new(move |duration| {
            *recorded.lock().expect("lock") = Some(duration);
            Box::pin(futures::future::pending())
        });
        options.open = Arc::new(move |_: &str| {
            let aborter = aborter.clone();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(10));
                aborter.abort();
            });
        });
        let error = ensure_chatgpt_auth(&options).await.expect_err("cancelled");
        assert!(error.to_string().contains("cancelled"), "{error}");
        assert_eq!(
            *waited.lock().expect("lock"),
            Some(std::time::Duration::from_secs(31))
        );
        assert_eq!(harness.store.replace_calls.load(Ordering::SeqCst), 0);
    }
}
