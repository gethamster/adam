//! `/login`: connect a model credential (eve `setup/flows/model-login.ts`).
//!
//! eve's version juggles a Vercel account/team, a linked project's OIDC
//! token, and eve's model-helper machinery (rewriting the authored model to
//! one the new connection can reach) on top of the raw connection attempt.
//! [`crate::flows::model_login_connection`] ports the connections that are not
//! Vercel accounts (see its module doc), and this flow is eve's outer loop:
//! try the saved (or inferable) connection silently when `automatic`,
//! otherwise ask the user to choose one, retrying on failure until it succeeds
//! or the user cancels. The authored-model rewrite (`applyConnection`'s
//! "Choose an available model") is not ported; `/model` lists a helper
//! connection's models instead.

use std::path::Path;

use adam_oauth::vault::TokenVault;

use crate::credentials::CredentialKeyring;
use crate::env::{Clock, Env};
use crate::flows::chatgpt_auth::ChatGptBrokerAuth;
use crate::flows::model_login_connection::{
    CONNECTION_OPTIONS, ConnectionDeps, DirectModelLister, GatewayKeyValidator,
    authenticate_model_connection, connection_label, direct_key_env_var, direct_provider,
    reuse_model_connection,
};
use crate::prompter::{PromptOption, Prompter, SelectCommon, SingleSelectOptions};
use crate::provider_settings::{
    KeySource, ProviderSelection, read_provider_selection, write_provider_selection,
};
use crate::state::ResolvedCredentialStore;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// Outcome of `/login` (eve `ModelLoginResult`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelLoginResult {
    /// A connection is ready; `reload` says whether it just changed (so a
    /// running agent needs to pick the change up).
    Ready {
        reload: bool,
    },
    Cancelled,
}

/// What `run_model_login` needs, injected so tests never touch the OS
/// keychain, the network, a browser, or a real terminal.
pub struct ModelLoginInput<'a> {
    pub project_root: &'a Path,
    pub prompter: &'a dyn Prompter,
    /// Try the saved/inferred connection silently before prompting.
    pub automatic: bool,
    pub signal: &'a Signal,
    pub keyring: &'a dyn CredentialKeyring,
    pub vault: &'a TokenVault,
    pub clock: &'a dyn Clock,
    pub env: &'a dyn Env,
    /// Replaces the live AI Gateway key probe; `None` probes the gateway.
    pub validate_gateway_key: Option<GatewayKeyValidator>,
    /// The user's home directory, where the machine-wide default connection
    /// lives (`~/.adam/connection.json`, eve `~/.eve/connection.json`);
    /// `None` neither reads nor records it.
    pub home: Option<&'a Path>,
    /// The ChatGPT token broker (eve `getDefaultCodexTokenBroker()`); `None`
    /// keeps the ChatGPT sign-in adam-owned over [`Self::vault`].
    pub chatgpt: Option<ChatGptBrokerAuth>,
    /// Replaces the live OpenAI/Anthropic model listing; `None` lists models
    /// at the provider.
    pub list_direct_models: Option<DirectModelLister>,
}

/// Records a connection `/login` established (eve `applyConnection`'s
/// `save`): the project's provider settings when they changed — the source
/// of `EVE_MODEL_CONNECTION` / `EVE_MODEL_KEY_SOURCE` for the agent (see
/// [`crate::provider_settings::model_connection_environment`]) — and, for an
/// explicit choice, the machine-wide default connection eve's
/// `writeDefaultConnection` keeps in the home directory.
pub async fn record_connection_selection(
    project_root: &Path,
    home: Option<&Path>,
    selected: ProviderSelection,
    key_source: Option<KeySource>,
    automatic: bool,
) -> SetupResult<()> {
    let settings = crate::provider_settings::ProviderSettings {
        selected,
        key_source,
    };
    if !crate::provider_settings::provider_settings_match(project_root, &settings).await {
        write_provider_selection(project_root, selected, key_source).await?;
    }
    if automatic {
        return Ok(());
    }
    if let (Some(home), Some(connection)) = (home, selected.model_connection()) {
        adam_model::model_auth::store::write_default_connection(home, connection).map_err(
            |error| {
                SetupError::io(
                    "write the default model connection in ~/.adam/connection.json",
                    error,
                )
            },
        )?;
    }
    Ok(())
}

/// Which store a resolved gateway key actually came from, so the saved
/// `keySource` never disagrees with where the credential really lives (eve's
/// own "the outcome message, the status bar and the real authentication can
/// never disagree" invariant).
async fn key_source_for(deps: &ConnectionDeps<'_>) -> Option<KeySource> {
    match crate::boxes::detect_credential::detect_credential_resolution(
        deps.keyring,
        deps.project_root,
    )
    .await
    {
        ResolvedCredentialStore::ApiKey { .. } => Some(KeySource::Environment),
        ResolvedCredentialStore::Keyring { .. } => Some(KeySource::Secret),
        ResolvedCredentialStore::Unresolved | ResolvedCredentialStore::OAuth { .. } => None,
    }
}

/// The default connection an automatic attempt infers when nothing was saved
/// yet: a gateway key if one is already detectable, then an OpenAI or
/// Anthropic key in the environment, then this machine's default, else ChatGPT
/// (eve's `environmentConnection` / `"vercel-cli"` fallback, minus the Vercel
/// rungs).
async fn inferred_default(
    deps: &ConnectionDeps<'_>,
    env: &dyn Env,
    home: Option<&Path>,
) -> ProviderSelection {
    if env
        .var(crate::credentials::GATEWAY_API_KEY_ENV_VAR)
        .is_some_and(|value| !value.trim().is_empty())
    {
        return ProviderSelection::GatewayKey;
    }
    let resolution = crate::boxes::detect_credential::detect_credential_resolution(
        deps.keyring,
        deps.project_root,
    )
    .await;
    if resolution != ResolvedCredentialStore::Unresolved {
        return ProviderSelection::GatewayKey;
    }
    for selection in [
        ProviderSelection::OpenAi,
        ProviderSelection::Anthropic,
        ProviderSelection::OpenRouter,
        ProviderSelection::Tuara,
    ] {
        if let Some(provider) = direct_provider(selection)
            && env
                .var(direct_key_env_var(provider))
                .is_some_and(|value| !value.trim().is_empty())
        {
            return selection;
        }
    }
    // eve's `readDefaultConnection()`: the connection last chosen on this machine.
    home.and_then(adam_model::model_auth::store::read_default_connection)
        .and_then(|connection| ProviderSelection::from_model_connection(&connection))
        .unwrap_or(ProviderSelection::ChatGpt)
}

/// THE LOGIN FLOW.
pub async fn run_model_login(input: ModelLoginInput<'_>) -> SetupResult<ModelLoginResult> {
    let deps = ConnectionDeps {
        project_root: input.project_root,
        keyring: input.keyring,
        vault: input.vault,
        clock: input.clock,
        signal: input.signal,
        validate_gateway_key: input.validate_gateway_key,
        chatgpt: input.chatgpt.clone(),
        env: Some(input.env),
        list_direct_models: input.list_direct_models,
    };

    if input.automatic {
        let existing = read_provider_selection(input.project_root).await;
        let selected = match existing {
            Some(selected) => selected,
            None => inferred_default(&deps, input.env, input.home).await,
        };
        input.signal.throw_if_aborted()?;
        if let Some(connection) = reuse_model_connection(selected, &deps).await? {
            let key_source = match direct_provider(connection.selected) {
                // eve: an automatic reuse keeps the key where it was found.
                Some(provider) => Some(
                    if input
                        .env
                        .var(direct_key_env_var(provider))
                        .is_some_and(|key| !key.trim().is_empty())
                    {
                        KeySource::Environment
                    } else {
                        KeySource::Secret
                    },
                ),
                None if connection.selected == ProviderSelection::GatewayKey => {
                    key_source_for(&deps).await
                }
                None => None,
            };
            // eve leaves an unchanged connection alone (`providerSettingsMatch`)
            // and records no machine default for an automatic reuse.
            record_connection_selection(
                input.project_root,
                input.home,
                connection.selected,
                key_source,
                true,
            )
            .await?;
            return Ok(ModelLoginResult::Ready { reload: false });
        }
    }

    loop {
        input.signal.throw_if_aborted()?;
        let options: Vec<PromptOption> = CONNECTION_OPTIONS
            .iter()
            .map(|(selection, _)| {
                PromptOption::new(selection_id(*selection), connection_label(*selection))
            })
            .collect();
        // eve: a cancelled connection picker returns to the composer
        // (`{ kind: "cancelled" }`) rather than failing the command.
        let chosen = input
            .prompter
            .select(SingleSelectOptions {
                common: SelectCommon {
                    message: "Choose a connection".to_string(),
                    options,
                    search: true,
                    ..SelectCommon::default()
                },
                initial_value: None,
                search_action: None,
            })
            .await;
        let chosen_id = match chosen {
            Ok(id) => id,
            Err(SetupError::Cancelled) => return Ok(ModelLoginResult::Cancelled),
            Err(error) => return Err(error),
        };
        let Some(selected) = parse_selection_id(&chosen_id) else {
            return Err(SetupError::message("Choose a model connection."));
        };

        match authenticate_model_connection(selected, input.prompter, &deps).await {
            Ok(connection) => {
                let key_source = connection
                    .selected
                    .is_key_connection()
                    .then_some(KeySource::Secret);
                record_connection_selection(
                    input.project_root,
                    input.home,
                    connection.selected,
                    key_source,
                    false,
                )
                .await?;
                return Ok(ModelLoginResult::Ready { reload: true });
            }
            Err(SetupError::Cancelled) => return Ok(ModelLoginResult::Cancelled),
            Err(error) => {
                input.signal.throw_if_aborted()?;
                input
                    .prompter
                    .log()
                    .warning(&format!("{error} Retry /login."));
            }
        }
    }
}

fn selection_id(selection: ProviderSelection) -> &'static str {
    match selection {
        ProviderSelection::ChatGpt => "chatgpt",
        ProviderSelection::Claude => "claude",
        ProviderSelection::GatewayKey => "gateway-key",
        ProviderSelection::OpenAi => "openai",
        ProviderSelection::Anthropic => "anthropic",
        ProviderSelection::OpenRouter => "openrouter",
        ProviderSelection::Tuara => "tuara",
    }
}

fn parse_selection_id(id: &str) -> Option<ProviderSelection> {
    match id {
        "chatgpt" => Some(ProviderSelection::ChatGpt),
        "claude" => Some(ProviderSelection::Claude),
        "gateway-key" => Some(ProviderSelection::GatewayKey),
        "openai" => Some(ProviderSelection::OpenAi),
        "anthropic" => Some(ProviderSelection::Anthropic),
        "openrouter" => Some(ProviderSelection::OpenRouter),
        "tuara" => Some(ProviderSelection::Tuara),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::FakeKeyring;
    use crate::env::MapEnv;
    use crate::prompter::PlainPrompter;
    use adam_oauth::vault::VaultKey;

    async fn vault() -> TokenVault {
        let pool = adam_oauth::db::open_in_memory().await.expect("pool");
        TokenVault::new(pool, VaultKey::derive("test-secret"))
    }

    #[tokio::test]
    async fn returns_cancelled_immediately_when_the_signal_is_already_aborted() {
        // An aborted signal is checked at the top of the interactive loop,
        // before the picker or any connection attempt runs — this exercises
        // the "falls through past automatic reuse" path deterministically,
        // with no real network call or browser hand-off in a test.
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let env = MapEnv::new();
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

        let error = run_model_login(ModelLoginInput {
            project_root: dir.path(),
            prompter: &prompter,
            automatic: false,
            signal: &signal,
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            env: &env,
            validate_gateway_key: None,
            home: None,
            chatgpt: None,
            list_direct_models: None,
        })
        .await
        .expect_err("aborted");
        assert!(error.is_cancellation());
    }

    #[tokio::test]
    async fn automatic_reuse_respects_cancellation_before_any_network_call() {
        // `validate_gateway_api_key` (which `reuse_model_connection` calls
        // for the gateway-key rung) checks the signal before making its HTTP
        // request, so an already-aborted signal proves the automatic rung
        // never reaches the network in this configuration.
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(dir.path().join(".env.local"), "AI_GATEWAY_API_KEY=key\n")
            .await
            .expect("write");
        write_provider_selection(
            dir.path(),
            ProviderSelection::GatewayKey,
            Some(KeySource::Environment),
        )
        .await
        .expect("seed selection");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let env = MapEnv::new();
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());

        let error = run_model_login(ModelLoginInput {
            project_root: dir.path(),
            prompter: &prompter,
            automatic: true,
            signal: &signal,
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            env: &env,
            validate_gateway_key: None,
            home: None,
            chatgpt: None,
            list_direct_models: None,
        })
        .await
        .expect_err("aborted");
        assert!(error.is_cancellation());
    }

    #[tokio::test]
    async fn infers_the_gateway_key_rung_when_a_key_is_already_on_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(dir.path().join(".env.local"), "AI_GATEWAY_API_KEY=key\n")
            .await
            .expect("write");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let env = MapEnv::new();
        let signal = Signal::none();
        let deps = ConnectionDeps {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            signal: &signal,
            validate_gateway_key: None,
            chatgpt: None,
            env: None,
            list_direct_models: None,
        };
        assert_eq!(
            inferred_default(&deps, &env, None).await,
            ProviderSelection::GatewayKey
        );
    }

    #[tokio::test]
    async fn infers_chatgpt_when_nothing_is_detectable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let env = MapEnv::new();
        let signal = Signal::none();
        let deps = ConnectionDeps {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            signal: &signal,
            validate_gateway_key: None,
            chatgpt: None,
            env: None,
            list_direct_models: None,
        };
        assert_eq!(
            inferred_default(&deps, &env, None).await,
            ProviderSelection::ChatGpt
        );
    }

    /// eve `runModelLogin`'s `readDefaultConnection()` rung: with nothing
    /// saved or detectable, the connection last chosen on this machine wins.
    #[tokio::test]
    async fn infers_the_machine_default_connection_before_chatgpt() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = tempfile::tempdir().expect("home");
        adam_model::model_auth::store::write_default_connection(home.path(), "ai-gateway-key")
            .expect("default");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let env = MapEnv::new();
        let signal = Signal::none();
        let deps = ConnectionDeps {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            signal: &signal,
            validate_gateway_key: None,
            chatgpt: None,
            env: None,
            list_direct_models: None,
        };
        assert_eq!(
            inferred_default(&deps, &env, Some(home.path())).await,
            ProviderSelection::GatewayKey
        );
        adam_model::model_auth::store::write_default_connection(home.path(), "vercel")
            .expect("default");
        assert_eq!(
            inferred_default(&deps, &env, Some(home.path())).await,
            ProviderSelection::ChatGpt
        );
    }

    /// eve `applyConnection`: an explicit choice records the project's
    /// provider settings and the machine default; an automatic reuse leaves
    /// the machine default alone.
    #[tokio::test]
    async fn records_the_selected_connection_for_the_project_and_the_machine() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = tempfile::tempdir().expect("home");
        assert_eq!(
            crate::provider_settings::model_connection_environment(dir.path()),
            None
        );
        record_connection_selection(
            dir.path(),
            Some(home.path()),
            ProviderSelection::GatewayKey,
            Some(KeySource::Secret),
            true,
        )
        .await
        .expect("automatic");
        assert_eq!(
            read_provider_selection(dir.path()).await,
            Some(ProviderSelection::GatewayKey)
        );
        assert_eq!(
            adam_model::model_auth::store::read_default_connection(home.path()),
            None
        );
        assert_eq!(
            crate::provider_settings::model_connection_environment(dir.path()),
            Some([
                ("EVE_MODEL_CONNECTION", Some("ai-gateway-key".to_string())),
                ("EVE_MODEL_KEY_SOURCE", Some("secret".to_string())),
            ])
        );

        record_connection_selection(
            dir.path(),
            Some(home.path()),
            ProviderSelection::ChatGpt,
            None,
            false,
        )
        .await
        .expect("explicit");
        assert_eq!(
            read_provider_selection(dir.path()).await,
            Some(ProviderSelection::ChatGpt)
        );
        assert_eq!(
            adam_model::model_auth::store::read_default_connection(home.path()).as_deref(),
            Some("chatgpt")
        );
        assert_eq!(
            crate::provider_settings::model_connection_environment(dir.path()),
            Some([
                ("EVE_MODEL_CONNECTION", Some("chatgpt".to_string())),
                ("EVE_MODEL_KEY_SOURCE", None),
            ])
        );

        // The Claude subscription is adam's own rung: no eve connection to record.
        record_connection_selection(
            dir.path(),
            Some(home.path()),
            ProviderSelection::Claude,
            None,
            false,
        )
        .await
        .expect("claude");
        assert_eq!(
            adam_model::model_auth::store::read_default_connection(home.path()).as_deref(),
            Some("chatgpt")
        );
        assert_eq!(
            crate::provider_settings::model_connection_environment(dir.path()),
            Some([
                ("EVE_MODEL_CONNECTION", None),
                ("EVE_MODEL_KEY_SOURCE", None)
            ])
        );
    }

    #[test]
    fn every_connection_option_round_trips_through_its_id() {
        for (selection, _) in CONNECTION_OPTIONS {
            assert_eq!(
                parse_selection_id(selection_id(*selection)),
                Some(*selection)
            );
        }
    }
}
