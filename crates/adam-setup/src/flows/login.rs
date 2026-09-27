//! THE LOGIN FLOW behind `/deploy`'s pre-flight check (eve
//! `setup/flows/login.ts`).
//!
//! eve logs into a Vercel *account* with the `vercel` CLI so a deploy can
//! link/create a project. adam has no deploy-target CLI to authenticate —
//! deploy targets (docker/systemd/fly/ssh) are `crate::deploy`'s concern —
//! so, per the brief, "login" here means obtaining a *model* credential: it
//! walks the same three-rung ladder [`crate::boxes::detect_credential`]
//! reads (dotenv file, OS keychain) and, when neither is already resolvable,
//! offers the ChatGPT subscription OAuth sign-in (the one rung that needs
//! nothing typed). The outcome union keeps eve's shape and names — `already`
//! / `logged-in` / `cancelled` / `unavailable` / `cli-missing` — because
//! `flows::deploy` branches on it before deploying an agent that could not
//! otherwise reach a model; `cli-missing` is repurposed for adam's one
//! missing-capability case, an OS with no reachable credential store and no
//! browser to hand a sign-in off to.

use std::path::Path;

use adam_oauth::vault::TokenVault;

use crate::credentials::CredentialKeyring;
use crate::env::Clock;
use crate::flows::chatgpt_auth::{ChatGptAuthOptions, ChatGptBrokerAuth, ensure_chatgpt_auth};
use crate::prompter::Prompter;
use crate::provider_settings::ProviderSelection;
use crate::state::ResolvedCredentialStore;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// Outcome of one login attempt (eve `LoginFlowResult`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginFlowResult {
    /// A credential is already resolvable; nothing to do.
    Already,
    /// A sign-in ran and a credential is now resolvable.
    LoggedIn,
    /// The sign-in exited without leaving a usable credential.
    Failed,
    /// No credential store is reachable on this host and no browser hand-off
    /// is possible either (eve's "the Vercel CLI is not installed").
    CliMissing,
    /// The identity provider could not be reached.
    Unavailable,
    /// The user stopped waiting before sign-in completed.
    Cancelled,
}

/// What `run_login_flow` needs to obtain a credential, injected so tests
/// never touch the OS keychain, the network, or a browser.
pub struct LoginFlowInput<'a> {
    pub project_root: &'a Path,
    pub keyring: &'a dyn CredentialKeyring,
    pub vault: &'a TokenVault,
    pub clock: &'a dyn Clock,
    pub prompter: &'a dyn Prompter,
    pub signal: &'a Signal,
    /// Run the sign-in even when a credential is already resolvable.
    pub force: bool,
    /// False for a remote/headless caller: reuse an existing credential
    /// without opening a browser (eve `allowLogin: false`).
    pub allow_login: bool,
    /// Opens the sign-in URL; callers supply the system browser opener or
    /// an in-memory recorder so tests cannot launch a browser.
    pub open: std::sync::Arc<dyn Fn(&str) + Send + Sync + 'a>,
    /// The ChatGPT token broker and its adam-owned store (eve
    /// `getDefaultCodexTokenBroker()`), so the sign-in follows the broker's
    /// credential owner; `None` keeps it adam-owned over [`Self::vault`].
    pub chatgpt: Option<ChatGptBrokerAuth>,
    /// The user's home directory, where a completed sign-in records the
    /// machine-wide default connection (`~/.adam/connection.json`); `None`
    /// records only the project's provider settings.
    pub home: Option<&'a Path>,
}

/// THE LOGIN FLOW.
pub async fn run_login_flow(input: LoginFlowInput<'_>) -> SetupResult<LoginFlowResult> {
    input.signal.throw_if_aborted()?;
    let resolution = crate::boxes::detect_credential::detect_credential_resolution(
        input.keyring,
        input.project_root,
    )
    .await;
    let already = resolution != ResolvedCredentialStore::Unresolved;
    if already && !input.force {
        return Ok(LoginFlowResult::Already);
    }

    if !input.allow_login {
        return Ok(LoginFlowResult::Failed);
    }

    let mut auth_options = ChatGptAuthOptions::new(input.vault, input.clock, input.signal);
    // The prompter's own log carries progress instead of the auth flow's
    // default no-op sink, so `/deploy`'s rail shows the sign-in URL.
    let log = input.prompter.log();
    auth_options.log = std::sync::Arc::new(move |line: &str| log.info(line));
    auth_options.broker = input.chatgpt.clone();
    auth_options.open = input.open;

    match ensure_chatgpt_auth(&auth_options).await {
        Ok(()) => {
            // eve `applyConnection`: the explicit sign-in becomes the project's
            // connection (`EVE_MODEL_CONNECTION=chatgpt`) and this machine's default.
            crate::flows::model_login::record_connection_selection(
                input.project_root,
                input.home,
                ProviderSelection::ChatGpt,
                None,
                false,
            )
            .await?;
            Ok(LoginFlowResult::LoggedIn)
        }
        Err(SetupError::Cancelled) => Ok(LoginFlowResult::Cancelled),
        Err(error) => Ok(classify_failure(&error)),
    }
}

fn classify_failure(error: &SetupError) -> LoginFlowResult {
    let message = error.to_string();
    if message.contains("Could not reach") || message.contains("unavailable") {
        return LoginFlowResult::Unavailable;
    }
    LoginFlowResult::Failed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::FakeKeyring;
    use crate::prompter::PlainPrompter;
    use adam_oauth::vault::VaultKey;

    async fn vault() -> TokenVault {
        let pool = adam_oauth::db::open_in_memory().await.expect("pool");
        TokenVault::new(pool, VaultKey::derive("test-secret"))
    }

    #[tokio::test]
    async fn short_circuits_when_already_logged_in() {
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(dir.path().join(".env.local"), "AI_GATEWAY_API_KEY=key\n")
            .await
            .expect("write");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let signal = Signal::none();
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

        let result = run_login_flow(LoginFlowInput {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            prompter: &prompter,
            signal: &signal,
            force: false,
            allow_login: true,
            open: std::sync::Arc::new(|_| panic!("unexpected browser launch")),
            chatgpt: None,
            home: None,
        })
        .await
        .expect("flow");
        assert_eq!(result, LoginFlowResult::Already);
    }

    #[tokio::test]
    async fn does_not_start_a_sign_in_when_remote_access_only_permits_reuse() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let signal = Signal::none();
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

        let result = run_login_flow(LoginFlowInput {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            prompter: &prompter,
            signal: &signal,
            force: false,
            allow_login: false,
            open: std::sync::Arc::new(|_| panic!("unexpected browser launch")),
            chatgpt: None,
            home: None,
        })
        .await
        .expect("flow");
        assert_eq!(result, LoginFlowResult::Failed);
    }

    #[tokio::test]
    async fn reports_cancelled_when_the_signal_is_already_aborted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

        let error = run_login_flow(LoginFlowInput {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            prompter: &prompter,
            signal: &signal,
            force: false,
            allow_login: true,
            open: std::sync::Arc::new(|_| panic!("unexpected browser launch")),
            chatgpt: None,
            home: None,
        })
        .await
        .expect_err("aborted");
        assert!(error.is_cancellation());
    }

    struct NoCodex;

    impl adam_model::model_auth::chatgpt::app_server::CodexAppServer for NoCodex {
        fn resolve_token(
            &self,
            _force_refresh: bool,
            _now_ms: u64,
        ) -> adam_definitions::BoxFuture<
            '_,
            adam_model::model_auth::ModelAuthResult<adam_model::model_auth::chatgpt::ChatGptToken>,
        > {
            Box::pin(async { Err(adam_model::model_auth::ModelAuthError::CodexBinaryNotFound) })
        }
    }

    /// `/login` signs in through the token broker (eve `ensureChatGptAuth`'s
    /// default broker): a session the broker's own store already holds is
    /// reused without a browser, and the connection is recorded for the
    /// project and the machine.
    #[tokio::test]
    async fn signs_in_through_the_broker_and_records_the_chatgpt_connection() {
        use adam_model::model_auth::chatgpt::CodexTokenBroker;
        use adam_model::model_auth::chatgpt::credential_store::{
            ChatGptCredentialStore, SessionChatGptCredentialStore,
        };
        use adam_model::model_auth::chatgpt::oauth::ChatGptCredentials;
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("tempdir");
        let home = tempfile::tempdir().expect("home");
        let keyring = FakeKeyring::new();
        let vault = Arc::new(vault().await);
        let store: Arc<dyn ChatGptCredentialStore> = Arc::new(
            SessionChatGptCredentialStore::new(Arc::new(
                crate::model_auth_store::vault_chatgpt_session_storage(vault.clone()),
            ))
            .with_home_lock(Some(home.path())),
        );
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
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let signal = Signal::none();
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

        let result = run_login_flow(LoginFlowInput {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            prompter: &prompter,
            signal: &signal,
            force: true,
            allow_login: true,
            open: std::sync::Arc::new(|_| panic!("unexpected browser launch")),
            chatgpt: Some(ChatGptBrokerAuth {
                store: broker.credential_store(),
                broker,
            }),
            home: Some(home.path()),
        })
        .await
        .expect("flow");
        assert_eq!(result, LoginFlowResult::LoggedIn);
        assert_eq!(
            crate::provider_settings::read_provider_selection(dir.path()).await,
            Some(ProviderSelection::ChatGpt)
        );
        assert_eq!(
            adam_model::model_auth::store::read_default_connection(home.path()).as_deref(),
            Some("chatgpt")
        );
        assert!(!home.path().join(".adam/auth/chatgpt.json.lock").exists());
    }
}
