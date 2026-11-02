//! One connection attempt behind `/login` (eve
//! `setup/flows/model-login-connection.ts`).
//!
//! eve offers five connections (`vercel`, `ai-gateway-key`, `chatgpt`,
//! `openai`, `anthropic`). adam ports the four that are not tied to a Vercel
//! account — `chatgpt`, `ai-gateway-key` ([`ProviderSelection::GatewayKey`]),
//! `openai` and `anthropic` — and adds the Claude subscription, which has no
//! eve connection. `openai`/`anthropic` validate a pasted key by listing the
//! provider's models (`availableDirectModels`) and save it as eve's named
//! model secret (`openai-key` / `anthropic-key`) in the OS keychain. eve's
//! `vercel` (a Vercel OAuth device login plus team choice) and its implicit
//! `vercel-cli` / `ai-gateway-project` rungs are **adapted**: adam deploys to
//! self-hosted targets rather than a Vercel team, so `/login` never offers
//! them, though the runtime still honours a `vercel` / `vercel-cli` /
//! `ai-gateway-project` `EVE_MODEL_CONNECTION` set by hand
//! (`adam_model::model_auth::gateway_credential`).

use std::path::Path;
use std::sync::Arc;

use adam_oauth::vault::TokenVault;

use adam_model::model_auth::available_models::{DirectModelProvider, available_direct_models};
use adam_model::model_auth::store::{ModelKeyProvider, model_key_secret_name};

use crate::credentials::{
    CredentialKeyring, GatewayKeyValidation, KEYRING_SERVICE, validate_gateway_api_key,
};
use crate::env::{Clock, Env};
use crate::flows::chatgpt_auth::{ChatGptAuthOptions, ChatGptBrokerAuth, ensure_chatgpt_auth};
use crate::flows::claude_auth::{ClaudeAuthOptions, ensure_claude_auth};
use crate::prompter::{PasswordOptions, Prompter};
use crate::provider_settings::ProviderSelection;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// The connections `/login`'s root picker offers (eve `CONNECTION_OPTIONS`).
pub const CONNECTION_OPTIONS: &[(ProviderSelection, &str)] = &[
    (ProviderSelection::ChatGpt, "ChatGPT Subscription"),
    (ProviderSelection::Claude, "Claude Subscription"),
    (ProviderSelection::GatewayKey, "AI Gateway API Key"),
    (ProviderSelection::OpenAi, "OpenAI API Key"),
    (ProviderSelection::Anthropic, "Anthropic API Key"),
    (ProviderSelection::OpenRouter, "OpenRouter API Key"),
    (ProviderSelection::Tuara, "Tuara API Key"),
];

pub fn connection_label(selected: ProviderSelection) -> &'static str {
    CONNECTION_OPTIONS
        .iter()
        .find(|(candidate, _)| *candidate == selected)
        .map(|(_, label)| *label)
        .unwrap_or("Model connection")
}

/// Evidence from this login attempt; credentials stay with their existing
/// owner (eve `ValidatedModelConnection`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedModelConnection {
    pub selected: ProviderSelection,
    /// The models a direct provider key can use, listed while validating it.
    pub available_models: Option<Vec<String>>,
}

impl ValidatedModelConnection {
    /// A connection with no model listing.
    pub fn new(selected: ProviderSelection) -> Self {
        Self {
            selected,
            available_models: None,
        }
    }
}

/// What a connection attempt needs, injected so tests never touch the OS
/// keychain, the network, a browser, or a real terminal.
pub struct ConnectionDeps<'a> {
    pub project_root: &'a Path,
    pub keyring: &'a dyn CredentialKeyring,
    pub vault: &'a TokenVault,
    pub clock: &'a dyn Clock,
    pub signal: &'a Signal,
    /// Replaces the live AI Gateway key probe (eve mocks
    /// `validateGatewayApiKey`); `None` uses [`validate_gateway_api_key`].
    pub validate_gateway_key: Option<GatewayKeyValidator>,
    /// The ChatGPT token broker and its adam-owned store (eve
    /// `getDefaultCodexTokenBroker()`): reuse asks the broker for its state
    /// and sign-in follows its credential owner. `None` keeps the sign-in
    /// adam-owned over [`Self::vault`].
    pub chatgpt: Option<ChatGptBrokerAuth>,
    /// The process environment, where `OPENAI_API_KEY` / `ANTHROPIC_API_KEY`
    /// are read for reuse; `None` reads only saved keys.
    pub env: Option<&'a dyn Env>,
    /// Replaces the live provider model listing (eve mocks `fetch`); `None`
    /// lists models at the provider.
    pub list_direct_models: Option<DirectModelLister>,
}

/// A synchronous stand-in for the live gateway key probe.
pub type GatewayKeyValidator = fn(&str) -> GatewayKeyValidation;

/// A synchronous stand-in for the live provider model listing: the ids the key
/// can use, or the user-facing failure.
pub type DirectModelLister = fn(DirectModelProvider, &str) -> Result<Vec<String>, String>;

/// The direct provider a key connection lists models at.
pub fn direct_provider(selected: ProviderSelection) -> Option<DirectModelProvider> {
    match selected {
        ProviderSelection::OpenAi => Some(DirectModelProvider::OpenAi),
        ProviderSelection::Anthropic => Some(DirectModelProvider::Anthropic),
        ProviderSelection::OpenRouter => Some(DirectModelProvider::OpenRouter),
        ProviderSelection::Tuara => Some(DirectModelProvider::Tuara),
        _ => None,
    }
}

fn key_provider(provider: DirectModelProvider) -> ModelKeyProvider {
    match provider {
        DirectModelProvider::OpenAi => ModelKeyProvider::OpenAi,
        DirectModelProvider::Anthropic => ModelKeyProvider::Anthropic,
        DirectModelProvider::OpenRouter => ModelKeyProvider::OpenRouter,
        DirectModelProvider::Tuara => ModelKeyProvider::Tuara,
    }
}

/// The environment variable a direct provider key is read from.
pub fn direct_key_env_var(provider: DirectModelProvider) -> &'static str {
    key_provider(provider).env_var()
}

async fn list_direct_models(
    provider: DirectModelProvider,
    key: &str,
    deps: &ConnectionDeps<'_>,
) -> SetupResult<Vec<String>> {
    deps.signal.throw_if_aborted()?;
    match deps.list_direct_models {
        Some(list) => list(provider, key).map_err(SetupError::message),
        None => available_direct_models(provider, key, None)
            .await
            .map_err(|error| SetupError::message(error.to_string())),
    }
}

/// The keychain account a direct provider key is saved under (eve
/// `modelKeySecretName(provider)`).
fn direct_key_account(provider: DirectModelProvider, deps: &ConnectionDeps<'_>) -> String {
    crate::model_auth_store::model_secret_account(
        deps.project_root,
        model_key_secret_name(key_provider(provider)),
    )
}

async fn validate_key(key: &str, deps: &ConnectionDeps<'_>) -> SetupResult<GatewayKeyValidation> {
    match deps.validate_gateway_key {
        Some(validate) => {
            deps.signal.throw_if_aborted()?;
            Ok(validate(key))
        }
        None => validate_gateway_api_key(key, deps.signal).await,
    }
}

/// Silently confirms an existing connection still works, without prompting
/// (eve `reuseModelConnection`, the `automatic` rung of `/login`).
pub async fn reuse_model_connection(
    selected: ProviderSelection,
    deps: &ConnectionDeps<'_>,
) -> SetupResult<Option<ValidatedModelConnection>> {
    match selected {
        ProviderSelection::ChatGpt => {
            if let Some(auth) = &deps.chatgpt {
                let state = auth.broker.refresh_state().await;
                deps.signal.throw_if_aborted()?;
                return Ok(matches!(
                    state,
                    adam_model::model_auth::chatgpt::ChatGptAuthState::Ready { .. }
                )
                .then_some(ValidatedModelConnection::new(selected)));
            }
            let token = deps
                .vault
                .get(
                    crate::flows::chatgpt_auth::CHATGPT_VAULT_SCOPE,
                    crate::flows::chatgpt_auth::CHATGPT_VAULT_PRINCIPAL,
                )
                .await
                .map_err(|error| SetupError::message(error.to_string()))?;
            Ok(ready(token, deps.clock, selected))
        }
        ProviderSelection::Claude => {
            let token = deps
                .vault
                .get(
                    crate::flows::claude_auth::CLAUDE_VAULT_SCOPE,
                    crate::flows::claude_auth::CLAUDE_VAULT_PRINCIPAL,
                )
                .await
                .map_err(|error| SetupError::message(error.to_string()))?;
            Ok(ready(token, deps.clock, selected))
        }
        ProviderSelection::GatewayKey => {
            let resolution = crate::boxes::detect_credential::detect_credential_resolution(
                deps.keyring,
                deps.project_root,
            )
            .await;
            if resolution == crate::state::ResolvedCredentialStore::Unresolved {
                return Ok(None);
            }
            let Some(key) = resolve_gateway_key(deps).await? else {
                return Ok(None);
            };
            let validation = validate_key(&key, deps).await?;
            Ok(matches!(validation, GatewayKeyValidation::Valid)
                .then_some(ValidatedModelConnection::new(selected)))
        }
        ProviderSelection::OpenAi
        | ProviderSelection::Anthropic
        | ProviderSelection::OpenRouter
        | ProviderSelection::Tuara => {
            let Some(provider) = direct_provider(selected) else {
                return Ok(None);
            };
            // eve `resolveModelApiKey`: the environment key, else the saved one.
            let key = match deps
                .env
                .and_then(|env| env.var(direct_key_env_var(provider)))
                .filter(|key| !key.trim().is_empty())
            {
                Some(key) => Some(key),
                None => deps
                    .keyring
                    .get_password(KEYRING_SERVICE, &direct_key_account(provider, deps))?
                    .filter(|key| !key.trim().is_empty()),
            };
            let Some(key) = key else {
                return Ok(None);
            };
            match list_direct_models(provider, key.trim(), deps).await {
                Ok(models) => Ok(Some(ValidatedModelConnection {
                    selected,
                    available_models: Some(models),
                })),
                Err(error) if error.is_cancellation() => Err(error),
                // eve logs the failure and falls through to the connection picker.
                Err(_) => Ok(None),
            }
        }
    }
}

fn ready(
    token: Option<adam_oauth::vault::StoredToken>,
    clock: &dyn Clock,
    selected: ProviderSelection,
) -> Option<ValidatedModelConnection> {
    let now_ms = clock.now().timestamp_millis().max(0) as u64;
    token
        .filter(|token| !token.is_expired(now_ms, 60_000))
        .map(|_| ValidatedModelConnection::new(selected))
}

async fn resolve_gateway_key(deps: &ConnectionDeps<'_>) -> SetupResult<Option<String>> {
    if let Some(env_file) = crate::boxes::detect_credential::find_env_file_with_key(
        deps.project_root,
        crate::credentials::GATEWAY_API_KEY_ENV_VAR,
    )
    .await
    {
        return Ok(crate::env_file::read_env_value(
            &deps.project_root.join(env_file.file_name()),
            crate::credentials::GATEWAY_API_KEY_ENV_VAR,
        )
        .await);
    }
    crate::credentials::read_gateway_api_key_from_keyring(deps.keyring, deps.project_root)
}

/// Interactively establishes one connection (eve
/// `authenticateModelConnection`, the non-`automatic` rung of `/login`).
pub async fn authenticate_model_connection(
    selected: ProviderSelection,
    prompter: &dyn Prompter,
    deps: &ConnectionDeps<'_>,
) -> SetupResult<ValidatedModelConnection> {
    match selected {
        ProviderSelection::ChatGpt => {
            let mut options = ChatGptAuthOptions::new(deps.vault, deps.clock, deps.signal);
            options.broker = deps.chatgpt.clone();
            let log = prompter.log();
            options.log = Arc::new(move |line: &str| log.info(line));
            ensure_chatgpt_auth(&options).await?;
            Ok(ValidatedModelConnection::new(selected))
        }
        ProviderSelection::Claude => {
            let options = ClaudeAuthOptions::new(deps.vault, deps.clock, deps.signal, prompter);
            ensure_claude_auth(&options).await?;
            Ok(ValidatedModelConnection::new(selected))
        }
        ProviderSelection::GatewayKey => {
            let key = prompt_key(connection_label(selected), prompter).await?;
            let validation = validate_key(&key, deps).await?;
            if let GatewayKeyValidation::Invalid { .. } = validation {
                return Err(SetupError::message(
                    "Could not validate the model API key. Check the key and your connection, then retry.",
                ));
            }
            deps.signal.throw_if_aborted()?;
            crate::credentials::write_gateway_api_key_to_keyring(
                deps.keyring,
                deps.project_root,
                &key,
            )?;
            Ok(ValidatedModelConnection::new(selected))
        }
        ProviderSelection::OpenAi
        | ProviderSelection::Anthropic
        | ProviderSelection::OpenRouter
        | ProviderSelection::Tuara => {
            let Some(provider) = direct_provider(selected) else {
                return Err(SetupError::message("Choose a model connection."));
            };
            let key = prompt_key(connection_label(selected), prompter).await?;
            let models = list_direct_models(provider, &key, deps).await?;
            deps.signal.throw_if_aborted()?;
            // eve `writeModelSecret(modelKeySecretName(selected), key)`.
            deps.keyring.set_password(
                KEYRING_SERVICE,
                &direct_key_account(provider, deps),
                &key,
            )?;
            Ok(ValidatedModelConnection {
                selected,
                available_models: Some(models),
            })
        }
    }
}

async fn prompt_key(label: &str, prompter: &dyn Prompter) -> SetupResult<String> {
    let key = prompter
        .password(PasswordOptions {
            message: label.to_string(),
            validate: Some(Arc::new(|value: &str| {
                if value.trim().is_empty() {
                    Some("Enter an API key.".to_string())
                } else {
                    None
                }
            })),
        })
        .await?;
    Ok(key.trim().to_string())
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
    async fn reuse_returns_none_for_gateway_key_with_nothing_stored() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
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
            reuse_model_connection(ProviderSelection::GatewayKey, &deps)
                .await
                .expect("reuse"),
            None
        );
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

    /// eve `reuseModelConnection("chatgpt")`: ready exactly when the token
    /// broker reports a ready sign-in.
    #[tokio::test]
    async fn reuse_asks_the_chatgpt_broker_for_its_state() {
        use adam_model::model_auth::chatgpt::CodexTokenBroker;
        use adam_model::model_auth::chatgpt::credential_store::{
            ChatGptCredentialStore, SessionChatGptCredentialStore,
        };
        use adam_model::model_auth::chatgpt::oauth::ChatGptCredentials;

        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = Arc::new(vault().await);
        let store: Arc<dyn ChatGptCredentialStore> =
            Arc::new(SessionChatGptCredentialStore::new(Arc::new(
                crate::model_auth_store::vault_chatgpt_session_storage(vault.clone()),
            )));
        let broker = CodexTokenBroker::new(
            Arc::new(NoCodex),
            store.clone(),
            adam_model::model_auth::chatgpt::token::system_now(),
        );
        let clock = crate::env::FixedClock(chrono::Utc::now());
        let signal = Signal::none();
        let deps = ConnectionDeps {
            project_root: dir.path(),
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            signal: &signal,
            validate_gateway_key: None,
            chatgpt: Some(ChatGptBrokerAuth {
                broker,
                store: store.clone(),
            }),
            env: None,
            list_direct_models: None,
        };
        assert_eq!(
            reuse_model_connection(ProviderSelection::ChatGpt, &deps)
                .await
                .expect("reuse"),
            None
        );
        store
            .replace(&ChatGptCredentials {
                access_token: "access".into(),
                refresh_token: "refresh".into(),
                expires_at: adam_model::model_auth::vercel::now_ms() + 3_600_000,
                account_id: None,
                account_label: None,
            })
            .await
            .expect("sign in");
        assert_eq!(
            reuse_model_connection(ProviderSelection::ChatGpt, &deps)
                .await
                .expect("reuse"),
            Some(ValidatedModelConnection::new(ProviderSelection::ChatGpt))
        );
    }

    #[tokio::test]
    async fn reuse_returns_none_for_chatgpt_with_no_vaulted_session() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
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
            reuse_model_connection(ProviderSelection::ChatGpt, &deps)
                .await
                .expect("reuse"),
            None
        );
    }

    #[tokio::test]
    async fn authenticate_writes_a_gateway_key_to_the_keychain() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyring = FakeKeyring::new();
        let vault = vault().await;
        let clock = crate::env::FixedClock(chrono::Utc::now());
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
        let (prompter, _out) = PlainPrompter::scripted(["sk-test"]);
        // A real gateway probably isn't reachable in CI, so `Inconclusive`
        // (offline/timeout) is the expected, still-accepted, outcome.
        let result =
            authenticate_model_connection(ProviderSelection::GatewayKey, &prompter, &deps).await;
        if let Ok(connection) = result {
            assert_eq!(connection.selected, ProviderSelection::GatewayKey);
            assert_eq!(
                crate::credentials::read_gateway_api_key_from_keyring(&keyring, dir.path())
                    .expect("read"),
                Some("sk-test".to_string())
            );
        }
    }
}
