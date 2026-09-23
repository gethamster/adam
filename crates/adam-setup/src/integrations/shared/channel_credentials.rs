//! The authorize step of adam's managed channel setups: store the channel's credentials in the
//! agent's vault.
//!
//! eve's Discord, Teams, GitHub, Linq, Photon and Slack setups finish by provisioning a Vercel
//! Connect connector (`vercel connect create <provider>`) that holds the channel's credentials,
//! then write `credentials: connect<Provider>Credentials("<uid>")` into the channel module. adam
//! has no connector service. Its equivalent is:
//!
//! 1. the setup collects the provider's credentials (sensitive questions, each answerable with
//!    `--answer <key>=<json>` or the environment variable of the same name);
//! 2. it validates them against the provider wherever eve does (Discord's bot token, a Linq
//!    partner token, a Photon project), unless [`SKIP_CREDENTIAL_VALIDATION_ENV`] is set;
//! 3. [`store_channel_credentials`] seals them in the agent's encrypted vault
//!    (`<app_root>/.adam/oauth.db`, layout in [`adam_oauth::channel_credentials`]);
//! 4. the generated module reads each value with `adam::channels::credential("<provider>")
//!    .secret("<ENV_VAR>")` ([`credential_secret_expr`]), a lazy handle the channel resolves on
//!    each use (re-reading the vault when it changed), including Slack's signing secret and
//!    Photon's webhook secret. [`credential_value_expr`] (`.value("<ENV_VAR>")`) remains for a
//!    field a channel takes only as a plain string. Both fall back to that environment variable
//!    when the vault does not hold it.

use std::path::Path;
use std::sync::{Arc, Mutex};

use adam_oauth::channel_credentials::{
    ChannelCredentials, OAUTH_SECRET_ENV, open_app_vault, put_channel_credentials,
};
use async_trait::async_trait;

use crate::env::{Clock, Env, SharedEnv, SystemClock, system_env};
use crate::integrations::types::SetupPresenter;
use crate::{SetupError, SetupResult};

/// Set to `1` (or `true`) to skip every provider API call a channel setup makes with the pasted
/// credentials: validation, and the provider-side configuration that needs a valid credential
/// (Discord's slash command and interactions endpoint). The credentials are stored unchecked.
/// For tests and offline smoke runs with fake credentials; never needed in normal use.
pub const SKIP_CREDENTIAL_VALIDATION_ENV: &str = "ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION";

/// Whether `env` asks to skip provider validation ([`SKIP_CREDENTIAL_VALIDATION_ENV`]).
pub fn skip_credential_validation(env: &dyn Env) -> bool {
    env.var(SKIP_CREDENTIAL_VALIDATION_ENV)
        .map(|value| matches!(value.trim(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

/// Logs that provider validation was skipped, naming the flag so the reason is visible.
pub fn warn_validation_skipped(presenter: &dyn SetupPresenter, service: &str) {
    presenter.log().warning(&format!(
        "{SKIP_CREDENTIAL_VALIDATION_ENV} is set: the {service} credentials were stored without checking them against {service}."
    ));
}

/// Where a channel setup's credentials go.
#[async_trait]
pub trait ChannelCredentialStore: Send + Sync {
    /// Stores (replacing) `provider`'s credentials for the agent at `app_root`.
    async fn store(
        &self,
        app_root: &Path,
        provider: &str,
        credentials: &ChannelCredentials,
    ) -> SetupResult<()>;
}

/// The agent's encrypted vault, opened (and created on first use) exactly as the deployed agent
/// opens it: keyed by `ADAM_OAUTH_SECRET`, else the generated `.adam/oauth.secret`.
pub struct VaultChannelCredentialStore {
    env: SharedEnv,
    clock: Arc<dyn Clock>,
}

impl VaultChannelCredentialStore {
    pub fn new(env: SharedEnv, clock: Arc<dyn Clock>) -> Self {
        Self { env, clock }
    }
}

impl Default for VaultChannelCredentialStore {
    fn default() -> Self {
        Self::new(system_env(), Arc::new(SystemClock))
    }
}

#[async_trait]
impl ChannelCredentialStore for VaultChannelCredentialStore {
    async fn store(
        &self,
        app_root: &Path,
        provider: &str,
        credentials: &ChannelCredentials,
    ) -> SetupResult<()> {
        let secret = self.env.var(OAUTH_SECRET_ENV);
        let vault_error = |error: adam_oauth::OAuthError| {
            SetupError::message(format!(
                "Could not open the agent's credential vault: {error}"
            ))
        };
        let vault = open_app_vault(app_root, secret.as_deref(), true)
            .await
            .map_err(vault_error)?
            .ok_or_else(|| SetupError::message("Could not create the agent's credential vault."))?;
        let now_ms = u64::try_from(self.clock.now().timestamp_millis()).unwrap_or_default();
        put_channel_credentials(&vault, provider, credentials, now_ms)
            .await
            .map_err(|error| {
                SetupError::message(format!(
                    "Could not store the {provider} credentials in the agent's vault: {error}"
                ))
            })
    }
}

/// An in-memory store for tests: records every write.
#[derive(Default)]
pub struct MemoryChannelCredentialStore {
    writes: Mutex<Vec<(String, ChannelCredentials)>>,
}

impl MemoryChannelCredentialStore {
    /// Every `(provider, credentials)` written so far, in order.
    pub fn writes(&self) -> Vec<(String, ChannelCredentials)> {
        self.writes
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
}

#[async_trait]
impl ChannelCredentialStore for MemoryChannelCredentialStore {
    async fn store(
        &self,
        _app_root: &Path,
        provider: &str,
        credentials: &ChannelCredentials,
    ) -> SetupResult<()> {
        self.writes
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push((provider.to_string(), credentials.clone()));
        Ok(())
    }
}

/// Builds a credential map from `(ENV_VAR, value)` pairs, trimming values and dropping empty ones.
pub fn channel_credentials<K, V>(pairs: impl IntoIterator<Item = (K, V)>) -> ChannelCredentials
where
    K: Into<String>,
    V: AsRef<str>,
{
    pairs
        .into_iter()
        .map(|(key, value)| (key.into(), value.as_ref().trim().to_string()))
        .filter(|(_, value)| !value.is_empty())
        .collect()
}

/// Stores `credentials` for `provider` and reports where they went (the authorize step).
pub async fn store_channel_credentials(
    store: &dyn ChannelCredentialStore,
    presenter: &dyn SetupPresenter,
    app_root: &Path,
    provider: &str,
    service: &str,
    credentials: &ChannelCredentials,
) -> SetupResult<()> {
    store.store(app_root, provider, credentials).await?;
    presenter.log().success(&format!(
        "Stored the {service} credentials in the agent's encrypted vault (.adam/oauth.db)."
    ));
    Ok(())
}

/// The Rust expression a generated channel module reads one stored credential with:
/// `adam::channels::credential("<provider>").value("<ENV_VAR>")`, an `Option<String>`.
pub fn credential_value_expr(provider: &str, env_var: &str) -> String {
    format!("adam::channels::credential({provider:?}).value({env_var:?})")
}

/// The Rust expression a generated channel module hands a lazily resolved credential field:
/// `adam::channels::credential("<provider>").secret("<ENV_VAR>").map(Into::into)`, an `Option`
/// of the channel's lazy credential type that re-reads the vault on each use, so a rotated
/// credential applies without a restart (eve's connector credentials resolve at call time).
pub fn credential_secret_expr(provider: &str, env_var: &str) -> String {
    format!("adam::channels::credential({provider:?}).secret({env_var:?}).map(Into::into)")
}

/// The module doc line every credential-reading generated module carries.
pub fn stored_credentials_note(provider: &str) -> String {
    format!(
        "Credentials are read from the agent's vault, where `adam integration setup {provider}` stored them, falling back to environment variables of the same names."
    )
}

/// Setup contexts over a fresh temp agent root, answering from `answers` and `env` (the
/// channel setups' tests; eve's `createSetupContexts({ asker: withAnswers(answers)(headlessAsker()) })`).
#[cfg(test)]
pub(crate) fn test_contexts(
    answers: &[(&str, serde_json::Value)],
    env: crate::env::MapEnv,
    environment: crate::integrations::shared::environment::IntegrationSetupEnvironment,
) -> (
    crate::integrations::types::SetupContexts,
    Arc<crate::prompter::plain::RecordingOut>,
) {
    use crate::integrations::shared::ui::{CreateSetupContextsInput, create_setup_contexts};
    let app_root = tempfile::tempdir().expect("tempdir").keep();
    let (plain, out) = crate::prompter::PlainPrompter::scripted::<_, String>([]);
    let answers = answers
        .iter()
        .map(|(key, value)| (key.to_string(), value.clone()))
        .collect();
    let asker = crate::ask::with_answers(crate::ask::headless_asker(), answers, Arc::new(env));
    let contexts = create_setup_contexts(CreateSetupContextsInput {
        app_root,
        project_root: None,
        asker,
        environment,
        prompter: Arc::new(plain),
        resolve_deploy_target: Arc::new(|_kind| {
            Box::pin(async { Ok(crate::deploy::DeployResolution::Unresolved) })
        }),
        signal: crate::step::Signal::none(),
        force: false,
        begin_external_action: None,
    });
    (contexts, out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    #[test]
    fn the_skip_flag_accepts_the_usual_truthy_spellings() {
        for value in ["1", "true", "yes", " 1 "] {
            let env = MapEnv::new().with(SKIP_CREDENTIAL_VALIDATION_ENV, value);
            assert!(skip_credential_validation(&env), "{value:?}");
        }
        for value in ["", "0", "false"] {
            let env = MapEnv::new().with(SKIP_CREDENTIAL_VALIDATION_ENV, value);
            assert!(!skip_credential_validation(&env), "{value:?}");
        }
        assert!(!skip_credential_validation(&MapEnv::new()));
    }

    #[test]
    fn credential_maps_trim_values_and_drop_empty_ones() {
        let credentials = channel_credentials([("A", " a "), ("B", ""), ("C", "c")]);
        assert_eq!(credentials.get("A").map(String::as_str), Some("a"));
        assert!(!credentials.contains_key("B"));
        assert_eq!(credentials.len(), 2);
    }

    #[test]
    fn the_generated_expression_names_the_provider_and_variable() {
        assert_eq!(
            credential_value_expr("discord", "DISCORD_BOT_TOKEN"),
            "adam::channels::credential(\"discord\").value(\"DISCORD_BOT_TOKEN\")"
        );
    }

    #[tokio::test]
    async fn the_vault_store_writes_what_the_runtime_reads() {
        let root = std::env::temp_dir().join(format!(
            "adam-setup-channel-credentials-{}",
            adam_oauth::pkce::random_token(8)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let store =
            VaultChannelCredentialStore::new(Arc::new(MapEnv::new()), Arc::new(SystemClock));
        let credentials = channel_credentials([("DISCORD_BOT_TOKEN", "bot")]);
        store.store(&root, "discord", &credentials).await.unwrap();
        let vault = open_app_vault(&root, None, false).await.unwrap().unwrap();
        assert_eq!(
            adam_oauth::channel_credentials::get_channel_credentials(&vault, "discord")
                .await
                .unwrap(),
            Some(credentials)
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
