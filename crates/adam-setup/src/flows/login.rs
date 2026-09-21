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
use crate::flows::chatgpt_auth::{ChatGptAuthOptions, ensure_chatgpt_auth};
use crate::prompter::Prompter;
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

    match ensure_chatgpt_auth(&auth_options).await {
        Ok(()) => Ok(LoginFlowResult::LoggedIn),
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
        })
        .await
        .expect_err("aborted");
        assert!(error.is_cancellation());
    }
}
