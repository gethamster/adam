//! Ports of eve `setup/flows/login.test.ts`.
//!
//! eve logs into a Vercel *account* with the `vercel` CLI; adam's `login.rs`
//! (module doc) repurposes the same outcome union for obtaining a *model*
//! credential through the ChatGPT subscription OAuth sign-in. Each test
//! quotes the eve title it ports.
//!
//! Two eve titles are **adapted**:
//!
//! - "reports failed when login exits clean but the re-probe is still logged
//!   out": eve's flow re-probes `getVercelAuthStatus` a second time after a
//!   clean subprocess exit; adam's flow has no separate re-probe step —
//!   `ensure_chatgpt_auth` either leaves the credential ready or returns an
//!   error, so this state is unreachable.
//! - "reports a missing CLI without starting vercel login": eve's `CliMissing`
//!   fires when the `vercel` binary itself is absent from PATH. adam's flow
//!   has no external CLI binary to be missing — the ChatGPT sign-in runs
//!   entirely over an injected [`TokenVault`] and in-process HTTP/TCP.
//!   `LoginFlowResult::CliMissing` is kept only for outcome-union parity with
//!   downstream consumers (`adam-cli/src/setup_tui_bridge.rs`,
//!   `adam-tui/src/remote_auth.rs`) and is not produced by `run_login_flow`.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_model::model_auth::ModelAuthError;
use adam_model::model_auth::ModelAuthResult;
use adam_model::model_auth::chatgpt::app_server::CodexAppServer;
use adam_model::model_auth::chatgpt::credential_store::{
    ChatGptCredentialStore, SessionChatGptCredentialStore,
};
use adam_model::model_auth::chatgpt::oauth::ChatGptCredentials;
use adam_model::model_auth::chatgpt::{ChatGptToken, CodexTokenBroker};
use adam_oauth::vault::{TokenVault, VaultKey};
use adam_setup::credentials::FakeKeyring;
use adam_setup::env::FixedClock;
use adam_setup::flows::chatgpt_auth::ChatGptBrokerAuth;
use adam_setup::flows::login::{LoginFlowInput, LoginFlowResult, run_login_flow};
use adam_setup::prompter::PlainPrompter;
use adam_setup::provider_settings::{ProviderSelection, read_provider_selection};
use adam_setup::step::Signal;

async fn vault() -> TokenVault {
    let pool = adam_oauth::db::open_in_memory().await.expect("pool");
    TokenVault::new(pool, VaultKey::derive("test-secret"))
}

fn clock() -> FixedClock {
    FixedClock(chrono::Utc::now())
}

/// A Codex app-server that always reports the binary missing, so the broker
/// settles on `ChatGptCredentialOwner::Adam` and falls through to the seeded
/// store's own session.
struct NoCodex;

impl CodexAppServer for NoCodex {
    fn resolve_token(
        &self,
        _force_refresh: bool,
        _now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async { Err(ModelAuthError::CodexBinaryNotFound) })
    }
}

/// A Codex app-server that always fails with a generic error, so the broker
/// settles on `ChatGptCredentialOwner::Codex` with `ChatGptAuthState::Unavailable
/// { reason }` — the deterministic way to drive `ensure_chatgpt_auth` to a
/// classified failure without a real browser, device flow or `codex`
/// subprocess.
struct FailingCodex(String);

impl CodexAppServer for FailingCodex {
    fn resolve_token(
        &self,
        _force_refresh: bool,
        _now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        let message = self.0.clone();
        Box::pin(async move { Err(ModelAuthError::Message(message)) })
    }
}

/// A broker whose adam-owned store already holds a ready ChatGPT session
/// (eve's mocked `getDefaultCodexTokenBroker` returning `{ kind: "ready" }`).
async fn ready_broker() -> ChatGptBrokerAuth {
    let vault = Arc::new(vault().await);
    let store: Arc<dyn ChatGptCredentialStore> =
        Arc::new(SessionChatGptCredentialStore::new(Arc::new(
            adam_setup::model_auth_store::vault_chatgpt_session_storage(vault),
        )));
    let now = adam_model::model_auth::vercel::now_ms();
    store
        .replace(&ChatGptCredentials {
            access_token: "access".into(),
            refresh_token: "refresh".into(),
            expires_at: now + 3_600_000,
            account_id: Some("acct-1".into()),
            account_label: None,
        })
        .await
        .expect("seed");
    let broker = CodexTokenBroker::new(
        Arc::new(NoCodex),
        store,
        adam_model::model_auth::chatgpt::token::system_now(),
    );
    ChatGptBrokerAuth {
        store: broker.credential_store(),
        broker,
    }
}

/// A broker that fails every resolution with `reason` (see [`FailingCodex`]).
async fn failing_broker(reason: &str) -> ChatGptBrokerAuth {
    let vault = Arc::new(vault().await);
    let store: Arc<dyn ChatGptCredentialStore> =
        Arc::new(SessionChatGptCredentialStore::new(Arc::new(
            adam_setup::model_auth_store::vault_chatgpt_session_storage(vault),
        )));
    let broker = CodexTokenBroker::new(
        Arc::new(FailingCodex(reason.to_string())),
        store,
        adam_model::model_auth::chatgpt::token::system_now(),
    );
    ChatGptBrokerAuth {
        store: broker.credential_store(),
        broker,
    }
}

fn base_input<'a>(
    dir: &'a Path,
    keyring: &'a FakeKeyring,
    vault: &'a TokenVault,
    clock: &'a FixedClock,
    prompter: &'a PlainPrompter,
    signal: &'a Signal,
) -> LoginFlowInput<'a> {
    LoginFlowInput {
        project_root: dir,
        keyring,
        vault,
        clock,
        prompter,
        signal,
        force: false,
        allow_login: true,
        open: Arc::new(|_| panic!("unexpected browser launch")),
        chatgpt: None,
        home: None,
    }
}

/// eve: "opens vercel login when a caller explicitly forces re-authentication".
#[tokio::test]
async fn opens_a_sign_in_when_a_caller_explicitly_forces_reauthentication() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A gateway key is already resolvable, so without `force` the flow would
    // short-circuit to `Already`.
    tokio::fs::write(dir.path().join(".env.local"), "AI_GATEWAY_API_KEY=key\n")
        .await
        .expect("write");
    let keyring = FakeKeyring::new();
    let vault = vault().await;
    let clock = clock();
    let signal = Signal::none();
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

    let mut input = base_input(dir.path(), &keyring, &vault, &clock, &prompter, &signal);
    input.force = true;
    input.chatgpt = Some(ready_broker().await);

    let result = run_login_flow(input).await.expect("flow");
    // A forced attempt runs the sign-in instead of returning `Already`.
    assert_eq!(result, LoginFlowResult::LoggedIn);
    assert_eq!(
        read_provider_selection(dir.path()).await,
        Some(ProviderSelection::ChatGpt)
    );
}

/// eve: "runs vercel login and confirms with a re-probe on success".
#[tokio::test]
async fn signs_in_and_records_the_connection_on_success() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();
    let vault = vault().await;
    let clock = clock();
    let signal = Signal::none();
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

    let mut input = base_input(dir.path(), &keyring, &vault, &clock, &prompter, &signal);
    input.chatgpt = Some(ready_broker().await);

    let result = run_login_flow(input).await.expect("flow");
    assert_eq!(result, LoginFlowResult::LoggedIn);
    assert_eq!(
        read_provider_selection(dir.path()).await,
        Some(ProviderSelection::ChatGpt)
    );
}

/// eve: "reports failed when vercel login exits non-zero".
#[tokio::test]
async fn reports_failed_when_the_sign_in_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();
    let vault = vault().await;
    let clock = clock();
    let signal = Signal::none();
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

    let mut input = base_input(dir.path(), &keyring, &vault, &clock, &prompter, &signal);
    input.chatgpt = Some(failing_broker("ChatGPT sign-in could not complete.").await);

    let result = run_login_flow(input).await.expect("flow");
    assert_eq!(result, LoginFlowResult::Failed);
    assert_eq!(read_provider_selection(dir.path()).await, None);
}

/// eve: "reports an unavailable Vercel API without starting vercel login".
#[tokio::test]
async fn reports_unavailable_without_recording_a_connection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();
    let vault = vault().await;
    let clock = clock();
    let signal = Signal::none();
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

    let mut input = base_input(dir.path(), &keyring, &vault, &clock, &prompter, &signal);
    input.chatgpt = Some(failing_broker("ChatGPT sign-in is currently unavailable.").await);

    let result = run_login_flow(input).await.expect("flow");
    assert_eq!(result, LoginFlowResult::Unavailable);
    assert_eq!(read_provider_selection(dir.path()).await, None);
}

/// eve: "keeps the Vercel device-login URL visible" and "cancels and aborts
/// the subprocess when the user stops waiting".
///
/// One test covers both: adam surfaces the ChatGPT sign-in URL through the
/// prompter's own log (`run_login_flow`'s `auth_options.log` wiring, not a
/// default no-op sink), and racing a live signal abort against the
/// still-waiting flow (rather than pre-aborting before it starts) proves the
/// cancellation eve's second case drives. Both share the one real
/// `localhost:1455` bind `browser_login` uses, so they run as a single test
/// rather than risk two tests colliding on that port.
// The disallowed-methods ban targets durable workflow bodies; this races a
// real `localhost:1455` bind under a bounded test deadline, matching the
// existing poll-loop precedent in `primitives/process_abort.rs`.
#[allow(clippy::disallowed_methods)]
#[tokio::test]
async fn keeps_the_sign_in_url_visible_then_cancels_when_the_signal_aborts_mid_flight() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();
    let vault = vault().await;
    let clock = clock();
    let (signal, aborter) = Signal::new();
    let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());

    let opened = Arc::new(Mutex::new(Vec::new()));
    let recorded = opened.clone();
    let mut input = base_input(dir.path(), &keyring, &vault, &clock, &prompter, &signal);
    input.open = Arc::new(move |url| {
        recorded.lock().expect("opened URLs").push(url.to_string());
    });
    let flow = run_login_flow(input);
    tokio::pin!(flow);
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            tokio::select! {
                biased;
                result = &mut flow => break result,
                () = tokio::time::sleep(Duration::from_millis(10)) => {
                    if out.contents().contains("Sign in to ChatGPT in your browser") {
                        aborter.abort();
                    }
                }
            }
        }
    })
    .await
    .expect("does not hit the real login timeout");

    assert_eq!(result.expect("flow"), LoginFlowResult::Cancelled);
    {
        let opened = opened.lock().expect("opened URLs");
        assert_eq!(
            opened.len(),
            1,
            "the injected opener handles the browser launch"
        );
        assert!(opened[0].starts_with("https://auth.openai.com/oauth/authorize?"));
        assert!(out.contents().contains(&opened[0]));
    }
    assert!(
        out.contents()
            .contains("Sign in to ChatGPT in your browser:\n")
    );
    assert!(
        out.contents()
            .contains("https://auth.openai.com/oauth/authorize?")
    );
    assert_eq!(read_provider_selection(dir.path()).await, None);
}

/// eve: "does not start browser login when remote access only permits credential reuse".
///
/// Same case as adam's own `does_not_start_a_sign_in_when_remote_access_only_permits_reuse`
/// in `login.rs`; this hand-checks the outer flow with the outcome union
/// eve's title uses.
#[tokio::test]
async fn does_not_start_browser_login_when_remote_access_only_permits_credential_reuse() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();
    let vault = vault().await;
    let clock = clock();
    let signal = Signal::none();
    let (prompter, out) = PlainPrompter::scripted(Vec::<String>::new());

    let mut input = base_input(dir.path(), &keyring, &vault, &clock, &prompter, &signal);
    input.allow_login = false;

    let result = run_login_flow(input).await.expect("flow");
    assert_eq!(result, LoginFlowResult::Failed);
    assert!(!out.contents().contains("Sign in to ChatGPT"));
}
