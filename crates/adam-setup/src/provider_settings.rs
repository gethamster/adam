//! Persisted model-provider selection (eve `setup/provider-settings.ts`).
//!
//! eve's `ProviderSelection` spans Vercel-specific rungs (`vercel`,
//! `ai-gateway-project`, `vercel-cli`) alongside the provider-agnostic ones
//! (`chatgpt`, `ai-gateway-key`, `openai`, `anthropic`). adam keeps the
//! provider-agnostic ones: [`ProviderSelection::GatewayKey`] is the
//! `AI_GATEWAY_API_KEY` [`crate::credentials`] resolves, whether it lives in
//! the OS keychain or a dotenv file, and [`ProviderSelection::OpenAi`] /
//! [`ProviderSelection::Anthropic`] are direct provider keys saved as eve's
//! named model secrets (`openai-key`, `anthropic-key`). eve's `keySource`
//! field says where a key lives: `"secret"` is adam's keychain,
//! `"environment"` is the dotenv file or process environment. adam adds
//! [`ProviderSelection::Claude`], the Claude subscription OAuth rung
//! ([`crate::flows::claude_auth`]); the Vercel account rungs have no adam
//! equivalent (adam deploys to self-hosted targets, not a Vercel team).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::credentials::GATEWAY_API_KEY_ENV_VAR;
use crate::env::Env;
use crate::{SetupError, SetupResult};

/// A model-provider connection a user can select (eve `ProviderSelection` /
/// `ModelConnectionSelection`, minus the Vercel account rungs, plus Claude).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderSelection {
    /// ChatGPT subscription OAuth ([`crate::flows::chatgpt_auth`]).
    ChatGpt,
    /// Claude subscription OAuth ([`crate::flows::claude_auth`]); no eve
    /// connection.
    Claude,
    /// `AI_GATEWAY_API_KEY`, in the OS keychain or a dotenv file — which one is
    /// [`ProviderSettings::key_source`] (eve `ai-gateway-key`).
    GatewayKey,
    /// An OpenAI API key: `OPENAI_API_KEY` or the saved `openai-key` secret
    /// (eve `openai`).
    #[serde(rename = "openai")]
    OpenAi,
    /// An Anthropic API key: `ANTHROPIC_API_KEY` or the saved `anthropic-key`
    /// secret (eve `anthropic`).
    Anthropic,
    /// OpenRouter API key (`OPENROUTER_API_KEY`).
    #[serde(rename = "openrouter")]
    OpenRouter,
    /// Tuara API key (`TUARA_API_KEY`).
    Tuara,
}

/// Where the gateway key lives (eve `ProviderSettings["keySource"]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeySource {
    /// A dotenv file in the project (eve `"environment"`).
    Environment,
    /// The OS keychain (eve `"secret"`).
    Secret,
}

/// The path of the persisted provider selection (eve
/// `providerSettingsPath` — `.eve/provider.json`, re-homed under `.adam/`).
pub fn provider_settings_path(app_root: &Path) -> PathBuf {
    app_root.join(".adam").join("provider.json")
}

/// Providers available to pick from, independent of what is currently saved.
/// ChatGPT and Claude are always offered (both are OAuth sign-ins); the
/// gateway key rung only appears once a key is detectable somewhere.
pub async fn resolve_available_providers(app_root: &Path, env: &dyn Env) -> Vec<ProviderSelection> {
    let mut available = vec![
        ProviderSelection::ChatGpt,
        ProviderSelection::Claude,
        ProviderSelection::OpenRouter,
        ProviderSelection::Tuara,
    ];
    let has_env_key = env
        .var(GATEWAY_API_KEY_ENV_VAR)
        .is_some_and(|value| !value.trim().is_empty());
    let has_file_key =
        crate::boxes::detect_credential::find_env_file_with_key(app_root, GATEWAY_API_KEY_ENV_VAR)
            .await
            .is_some();
    if has_env_key || has_file_key {
        available.push(ProviderSelection::GatewayKey);
    }
    available
}

/// The persisted provider selection (eve `ProviderSettings`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderSettings {
    pub selected: ProviderSelection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_source: Option<KeySource>,
}

fn parse_settings(value: &Value) -> Option<ProviderSettings> {
    serde_json::from_value(value.clone()).ok()
}

/// The saved provider selection, or `None` when nothing has been saved yet
/// or the file is unreadable/malformed (eve `readProviderSelection`).
pub async fn read_provider_selection(app_root: &Path) -> Option<ProviderSelection> {
    read_provider_settings(app_root).await.map(|s| s.selected)
}

/// The saved provider settings, or `None` (eve `readProviderSettingsSync`,
/// made async since adam has no sync/async split for file I/O).
pub async fn read_provider_settings(app_root: &Path) -> Option<ProviderSettings> {
    let text = tokio::fs::read_to_string(provider_settings_path(app_root))
        .await
        .ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    parse_settings(&value)
}

/// Whether the saved settings equal `settings` exactly (eve
/// `providerSettingsMatch`).
pub async fn provider_settings_match(app_root: &Path, settings: &ProviderSettings) -> bool {
    read_provider_settings(app_root)
        .await
        .as_ref()
        .is_some_and(|current| current == settings)
}

/// Persists one normalized provider selection under `.adam/` (eve
/// `writeProviderSelection`).
pub async fn write_provider_selection(
    app_root: &Path,
    selected: ProviderSelection,
    key_source: Option<KeySource>,
) -> SetupResult<()> {
    let path = provider_settings_path(app_root);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| SetupError::io(format!("create {}", parent.display()), error))?;
    }
    let settings = ProviderSettings {
        selected,
        key_source,
    };
    let mut text = serde_json::to_string_pretty(&settings)
        .map_err(|error| SetupError::message(error.to_string()))?;
    text.push('\n');
    tokio::fs::write(&path, text)
        .await
        .map_err(|error| SetupError::io(format!("write {}", path.display()), error))
}

impl ProviderSelection {
    /// The eve connection (`ModelConnectionSelection`) this rung stands for, as
    /// `EVE_MODEL_CONNECTION` and `~/.adam/connection.json` name it. The Claude
    /// subscription is adam's own rung and names none.
    pub fn model_connection(self) -> Option<&'static str> {
        match self {
            Self::ChatGpt => Some("chatgpt"),
            Self::GatewayKey => Some("ai-gateway-key"),
            Self::OpenAi => Some("openai"),
            Self::Anthropic => Some("anthropic"),
            Self::OpenRouter => Some("openrouter"),
            Self::Tuara => Some("tuara"),
            Self::Claude => None,
        }
    }

    /// The rung a saved eve connection maps onto. Vercel account connections
    /// have no adam rung.
    pub fn from_model_connection(connection: &str) -> Option<Self> {
        match connection {
            "chatgpt" => Some(Self::ChatGpt),
            "ai-gateway-key" => Some(Self::GatewayKey),
            "openai" => Some(Self::OpenAi),
            "anthropic" => Some(Self::Anthropic),
            "openrouter" => Some(Self::OpenRouter),
            "tuara" => Some(Self::Tuara),
            _ => None,
        }
    }

    /// Whether this connection is an API key (and so records a `keySource`).
    pub fn is_key_connection(self) -> bool {
        matches!(
            self,
            Self::GatewayKey | Self::OpenAi | Self::Anthropic | Self::OpenRouter | Self::Tuara
        )
    }
}

impl KeySource {
    /// eve's `EVE_MODEL_KEY_SOURCE` value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Environment => "environment",
            Self::Secret => "secret",
        }
    }
}

/// The model-connection environment the saved selection implies (eve's
/// development environment loader sets `EVE_MODEL_CONNECTION` and
/// `EVE_MODEL_KEY_SOURCE` from the provider settings on every reload). Each
/// name is paired with its value, or `None` when the variable must be unset;
/// `None` overall when nothing is saved, so the process environment stands.
/// Read synchronously so a supervisor can consult it per request.
pub fn model_connection_environment(
    app_root: &Path,
) -> Option<[(&'static str, Option<String>); 2]> {
    let settings = std::fs::read_to_string(provider_settings_path(app_root))
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .and_then(|value| parse_settings(&value))?;
    let connection = settings.selected.model_connection().map(str::to_string);
    let key_source = settings
        .key_source
        .filter(|_| connection.is_some())
        .map(|source| source.as_str().to_string());
    Some([
        (
            adam_model::model_auth::env::MODEL_CONNECTION_ENV,
            connection,
        ),
        (
            adam_model::model_auth::env::MODEL_KEY_SOURCE_ENV,
            key_source,
        ),
    ])
}

/// The saved key source, or `None` (eve `readProviderKeySourceSync`).
pub async fn read_provider_key_source(app_root: &Path) -> Option<KeySource> {
    read_provider_settings(app_root)
        .await
        .and_then(|settings| settings.key_source)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    #[tokio::test]
    async fn router_providers_are_available_before_any_key_is_configured() {
        let dir = tempfile::tempdir().expect("tempdir");
        let providers = resolve_available_providers(dir.path(), &MapEnv::new()).await;
        assert!(providers.contains(&ProviderSelection::OpenRouter));
        assert!(providers.contains(&ProviderSelection::Tuara));
        for (provider, connection) in [
            (ProviderSelection::OpenRouter, "openrouter"),
            (ProviderSelection::Tuara, "tuara"),
        ] {
            write_provider_selection(dir.path(), provider, Some(KeySource::Secret))
                .await
                .expect("save selection");
            assert_eq!(read_provider_selection(dir.path()).await, Some(provider));
            assert_eq!(provider.model_connection(), Some(connection));
        }
    }

    #[tokio::test]
    async fn resolves_available_providers_independently_from_the_stored_selection() {
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(dir.path().join(".env.local"), "AI_GATEWAY_API_KEY=key\n")
            .await
            .expect("write");

        let env = MapEnv::new();
        let available = resolve_available_providers(dir.path(), &env).await;
        assert_eq!(
            available,
            vec![
                ProviderSelection::ChatGpt,
                ProviderSelection::Claude,
                ProviderSelection::OpenRouter,
                ProviderSelection::Tuara,
                ProviderSelection::GatewayKey
            ]
        );
        assert_eq!(read_provider_selection(dir.path()).await, None);

        write_provider_selection(dir.path(), ProviderSelection::ChatGpt, None)
            .await
            .expect("write");

        let available = resolve_available_providers(dir.path(), &env).await;
        assert_eq!(
            available,
            vec![
                ProviderSelection::ChatGpt,
                ProviderSelection::Claude,
                ProviderSelection::OpenRouter,
                ProviderSelection::Tuara,
                ProviderSelection::GatewayKey
            ]
        );
        assert_eq!(
            read_provider_selection(dir.path()).await,
            Some(ProviderSelection::ChatGpt)
        );
    }

    /// eve title: "stores one normalized provider selection under .eve"
    /// (adam's equivalent path is `.adam/provider.json`).
    #[tokio::test]
    async fn stores_one_normalized_provider_selection_under_dot_adam() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_provider_selection(dir.path(), ProviderSelection::Claude, None)
            .await
            .expect("write");

        assert_eq!(
            read_provider_selection(dir.path()).await,
            Some(ProviderSelection::Claude)
        );
        assert_eq!(
            provider_settings_path(dir.path()),
            dir.path().join(".adam").join("provider.json")
        );
    }

    #[tokio::test]
    async fn treats_missing_settings_as_no_explicit_selection() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert_eq!(read_provider_selection(dir.path()).await, None);
        assert_eq!(read_provider_settings(dir.path()).await, None);
    }

    /// eve title: "compares connection, team, and key source before deciding
    /// whether activation is needed". Ports the key-source half exactly
    /// (`GatewayKey`+`Secret` vs `Environment`); the eve case's team/Vercel
    /// selection assertions (`vercel`, `vercel-cli`, `teamId`) have no adam
    /// analogue — `ProviderSelection`/`ProviderSettings` carry no team fields
    /// at all (see the module doc comment).
    #[tokio::test]
    async fn compares_selection_and_key_source_before_deciding_whether_activation_is_needed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target = ProviderSettings {
            selected: ProviderSelection::GatewayKey,
            key_source: Some(KeySource::Secret),
        };
        assert!(!provider_settings_match(dir.path(), &target).await);

        write_provider_selection(
            dir.path(),
            ProviderSelection::GatewayKey,
            Some(KeySource::Secret),
        )
        .await
        .expect("write");
        assert!(provider_settings_match(dir.path(), &target).await);

        let different_source = ProviderSettings {
            selected: ProviderSelection::GatewayKey,
            key_source: Some(KeySource::Environment),
        };
        assert!(!provider_settings_match(dir.path(), &different_source).await);
    }
}
