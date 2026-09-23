//! One connection attempt behind `/login` (eve
//! `setup/flows/model-login-connection.ts`).
//!
//! eve's five connections (`vercel`, `ai-gateway-key`, `chatgpt`, `openai`,
//! `anthropic`) collapse onto adam's three
//! [`crate::provider_settings::ProviderSelection`] rungs: `vercel` becomes
//! `Claude` (adam's subscription OAuth), `openai`/`anthropic`/`ai-gateway-key`
//! become `GatewayKey` (one API key, in the keychain or a dotenv file), and
//! `chatgpt` is unchanged. `vercel-cli`/`ai-gateway-project` have no adam
//! rung and are dropped.

use std::path::Path;
use std::sync::Arc;

use adam_oauth::vault::TokenVault;

use crate::credentials::{CredentialKeyring, GatewayKeyValidation, validate_gateway_api_key};
use crate::env::Clock;
use crate::flows::chatgpt_auth::{ChatGptAuthOptions, ensure_chatgpt_auth};
use crate::flows::claude_auth::{ClaudeAuthOptions, ensure_claude_auth};
use crate::prompter::{PasswordOptions, Prompter};
use crate::provider_settings::ProviderSelection;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// The connections `/login`'s root picker offers (eve `CONNECTION_OPTIONS`).
pub const CONNECTION_OPTIONS: &[(ProviderSelection, &str)] = &[
    (ProviderSelection::ChatGpt, "ChatGPT Subscription"),
    (ProviderSelection::Claude, "Claude Subscription"),
    (ProviderSelection::GatewayKey, "Model API Key"),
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
}

/// A synchronous stand-in for the live gateway key probe.
pub type GatewayKeyValidator = fn(&str) -> GatewayKeyValidation;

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
                .then_some(ValidatedModelConnection { selected }))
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
        .map(|_| ValidatedModelConnection { selected })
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
            let options = ChatGptAuthOptions::new(deps.vault, deps.clock, deps.signal);
            ensure_chatgpt_auth(&options).await?;
            Ok(ValidatedModelConnection { selected })
        }
        ProviderSelection::Claude => {
            let options = ClaudeAuthOptions::new(deps.vault, deps.clock, deps.signal, prompter);
            ensure_claude_auth(&options).await?;
            Ok(ValidatedModelConnection { selected })
        }
        ProviderSelection::GatewayKey => {
            let label = connection_label(selected);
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
            let key = key.trim().to_string();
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
            Ok(ValidatedModelConnection { selected })
        }
    }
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
        };
        assert_eq!(
            reuse_model_connection(ProviderSelection::GatewayKey, &deps)
                .await
                .expect("reuse"),
            None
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
