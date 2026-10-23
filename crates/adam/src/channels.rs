//! Channels: the named channel entry points an app mounts, and the framework channel slots
//! (`framework/sources/modules/{eve-channel,home-channel}.ts`).
//!
//! # Named channels
//!
//! eve publishes each channel as a package export (`eve/channels/mcp`, `eve/channels/slack`,
//! ...), so an app's `agent/channels/<name>.ts` imports it from `eve` alone. adam mirrors that
//! map: each channel crate is re-exported here, and an authored `agent/channels/<name>.rs` names
//! it through the facade without depending on the channel crate itself:
//!
//! ```ignore
//! adam::export!(adam::channels::mcp::mcp_channel(adam::channels::mcp::McpChannelInput { .. })?
//!     .into_export());
//! ```
//!
//! | eve export | adam path | cargo feature |
//! | --- | --- | --- |
//! | `eve/channels/eve` | [`eve`] | always |
//! | `eve/channels/auth` | [`auth`] | always |
//! | `eve/channels/mcp` | `mcp` | `channel-mcp` |
//! | `eve/channels/slack` | `slack` | `channel-slack` |
//! | `eve/channels/chat-sdk` | `chat_sdk` | `channel-chat-sdk` |
//! | `eve/channels/photon` | `photon` | `channel-photon` |
//! | `eve/channels/linq` | `linq` | `channel-linq` |
//! | `eve/channels/github` | `github` | `channel-github` |
//! | `eve/channels/discord` | `discord` | `channel-discord` |
//! | `eve/channels/twilio` | `twilio` | `channel-twilio` |
//! | `eve/channels/telegram` | `telegram` | `channel-telegram` |
//! | `eve/channels/teams` | `teams` | `channel-teams` |
//! | `eve/channels/linear` | `linear` | `channel-linear` |
//!
//! Every feature is on by default (the `channels` feature), which is what `adam init` and
//! `adam integration setup` generate; an app that turns default features off enables the
//! `channel-<name>` features it mounts. eve's `eve/channels` index (`defineChannel`, the route
//! helpers) is [`crate::channel`].
//!
//! # Framework slots
//!
//! These are the real runtime channels, not descriptors: the compiled manifest's channel route
//! plan and the resolved runtime bundle both load them through the same
//! [`framework_channel_export`] hook, so `<bin> adam-compile` and `<bin> serve` can never
//! disagree about what `channels/eve` is.

use std::sync::atomic::{AtomicBool, Ordering};

/// `eve/channels/auth`: route-level authentication (`local_dev`, `none`, OIDC, HMAC, ...).
pub use adam_channel_auth as auth;
/// `eve/channels/chat-sdk`: the generic Chat SDK channel.
#[cfg(feature = "channel-chat-sdk")]
pub use adam_channel_chat as chat_sdk;
/// `eve/channels/discord`.
#[cfg(feature = "channel-discord")]
pub use adam_channel_discord as discord;
/// `eve/channels/eve`: the canonical `/eve/v1` HTTP channel.
pub use adam_channel_eve as eve;
/// `eve/channels/github`.
#[cfg(feature = "channel-github")]
pub use adam_channel_github as github;
/// `eve/channels/linear`.
#[cfg(feature = "channel-linear")]
pub use adam_channel_linear as linear;
/// `eve/channels/linq`.
#[cfg(feature = "channel-linq")]
pub use adam_channel_linq as linq;
/// `eve/channels/mcp`: the agent as an MCP Streamable-HTTP server.
#[cfg(feature = "channel-mcp")]
pub use adam_channel_mcp as mcp;
/// `eve/channels/photon`.
#[cfg(feature = "channel-photon")]
pub use adam_channel_photon as photon;
/// `eve/channels/slack`.
#[cfg(feature = "channel-slack")]
pub use adam_channel_slack as slack;
/// `eve/channels/teams`.
#[cfg(feature = "channel-teams")]
pub use adam_channel_teams as teams;
/// `eve/channels/telegram`.
#[cfg(feature = "channel-telegram")]
pub use adam_channel_telegram as telegram;
/// `eve/channels/twilio`.
#[cfg(feature = "channel-twilio")]
pub use adam_channel_twilio as twilio;
/// GitLab merge-request and issue discussions through the native Chat bridge.
#[cfg(feature = "channel-gitlab")]
pub use adam_chat_adapter_gitlab as gitlab;
/// Linear comment and agent-session Chat adapter. The Eve-native `linear` API remains separate.
#[cfg(feature = "channel-linear-chat")]
pub use adam_chat_adapter_linear as linear_chat;
/// Notion page and discussion comments through Chat.
#[cfg(feature = "channel-notion")]
pub use adam_chat_adapter_notion as notion;

use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::route_context::HomeRouteMetadata;
use adam_channel::routes::{get, head};
use adam_channel_auth::{AuthFn, local_dev, local_dev_session_auth_context, placeholder_auth};
use adam_channel_eve::channel::eve_channel;
use adam_channel_eve::types::EveChannelInput;
use adam_definitions::Export;

/// Set by `<bin> serve --dev` (and by `adam dev`) so the framework eve channel authenticates a
/// `local-dev` principal without the process having to mutate its own environment.
static DEVELOPMENT_MODE: AtomicBool = AtomicBool::new(false);

/// Marks this process as a development server for the framework auth defaults.
pub fn set_development_mode(enabled: bool) {
    DEVELOPMENT_MODE.store(enabled, Ordering::Relaxed);
}

/// Whether this process was started as a development server.
pub fn is_development_mode() -> bool {
    DEVELOPMENT_MODE.load(Ordering::Relaxed)
}

/// Authenticates the synthetic `local-dev` principal while this process runs as a development
/// server started by `<bin> serve --dev` / `adam dev`. The environment-driven half of the same
/// rule lives in [`adam_channel_auth::local_dev`], which this sits beside in the default list.
pub fn dev_server_auth() -> AuthFn {
    AuthFn::new(|_| async {
        Ok(if is_development_mode() {
            Some(local_dev_session_auth_context())
        } else {
            None
        })
    })
}

/// The auth walk the framework default `channels/eve` runs.
///
/// eve ships `[vercelOidc(), localDev(), placeholderAuth()]`. adam is not Vercel-hosted
/// (the plan drops every Vercel dependency), so the Vercel OIDC verifier is not a *default*
/// here — authors add it explicitly by writing their own `agent/channels/eve.rs`. What remains
/// is eve's behaviour verbatim: a local development server is trusted, and a production
/// deployment that never replaced the default refuses traffic with
/// `eve_production_auth_not_configured`.
pub fn default_eve_auth() -> Vec<AuthFn> {
    vec![local_dev(), dev_server_auth(), placeholder_auth()]
}

/// The framework default `channels/eve` module.
pub fn default_eve_channel() -> adam_channel::compiled_channel::Channel {
    eve_channel(EveChannelInput::new(default_eve_auth()))
}

/// The framework default `channels/home` module (`GET /` and `HEAD /`).
pub fn default_home_channel() -> adam_channel::compiled_channel::Channel {
    let respond = |request: adam_channel::http::ChannelRequest,
                   args: adam_channel::routes::RouteHandlerArgs| async move {
        let agent_name = args
            .extensions
            .get::<HomeRouteMetadata>()
            .map(|metadata| metadata.agent_name.clone())
            .unwrap_or_else(|| "eve".to_string());
        Ok(adam_host::home::build_home_page_response(
            &agent_name,
            &request,
        ))
    };
    define_channel(ChannelDefinition::<()>::new(vec![
        get("/", respond),
        head("/", respond),
    ]))
}

/// The export for a framework channel slot, shared by the compiler (route plan, descriptors)
/// and the runtime (real handlers).
pub fn framework_channel_export(slot: &str) -> Option<Export> {
    match slot {
        "channels/eve" => Some(default_eve_channel().into_export()),
        "channels/home" => Some(default_home_channel().into_export()),
        _ => None,
    }
}

// -------------------------------------------------------------------------------------------
// Channel credentials (eve `connect<Provider>Credentials("<uid>")` from `@vercel/connect/eve`)
// -------------------------------------------------------------------------------------------

/// One provider's stored credentials (see [`ChannelCredential`]).
type StoredCredentials = adam_oauth::channel_credentials::ChannelCredentials;

/// The agent root channel credentials are read from, recorded at boot by
/// [`crate::serve::build_deployment`]. Unset (a compile-only process, a unit test), the current
/// directory is used.
static CREDENTIAL_ROOT: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// The vault state a cached read came from: each vault file's length and modification time
/// (`None` when the file does not exist). SQLite in WAL mode lands a write in `oauth.db-wal`
/// before checkpointing it into `oauth.db`, so both count.
type VaultFingerprint = [Option<(u64, Option<std::time::SystemTime>)>; 2];

/// The last read of each (agent root, provider), with the vault state it was read from.
type CredentialCache =
    std::collections::BTreeMap<(std::path::PathBuf, String), (VaultFingerprint, StoredCredentials)>;

/// Each provider's credentials, re-read whenever the vault files change (a rotated credential
/// applies on the next use, without a restart) and served from memory otherwise, so a request
/// costs two `stat` calls rather than a vault open and decrypt.
static CREDENTIAL_CACHE: std::sync::Mutex<Option<CredentialCache>> = std::sync::Mutex::new(None);

/// Records the agent root [`credential`] reads the vault under. The first call wins.
pub fn set_credential_root(app_root: impl Into<std::path::PathBuf>) {
    let _ = CREDENTIAL_ROOT.set(app_root.into());
}

fn credential_root() -> std::path::PathBuf {
    CREDENTIAL_ROOT
        .get()
        .cloned()
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_default()
}

fn vault_fingerprint(app_root: &std::path::Path) -> VaultFingerprint {
    use adam_oauth::channel_credentials::{VAULT_DB_FILE, VAULT_DIR};
    let dir = app_root.join(VAULT_DIR);
    let stat = |name: &str| {
        std::fs::metadata(dir.join(name))
            .ok()
            .map(|metadata| (metadata.len(), metadata.modified().ok()))
    };
    [stat(VAULT_DB_FILE), stat(&format!("{VAULT_DB_FILE}-wal"))]
}

fn cached_credentials(
    key: &(std::path::PathBuf, String),
    fingerprint: &VaultFingerprint,
) -> Option<StoredCredentials> {
    let cache = CREDENTIAL_CACHE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    cache
        .as_ref()?
        .get(key)
        .filter(|(cached, _)| cached == fingerprint)
        .map(|(_, stored)| stored.clone())
}

fn remember_credentials(
    key: (std::path::PathBuf, String),
    fingerprint: VaultFingerprint,
    stored: &StoredCredentials,
) {
    let mut cache = CREDENTIAL_CACHE
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    cache
        .get_or_insert_with(Default::default)
        .insert(key, (fingerprint, stored.clone()));
}

/// Reads `provider`'s stored credentials from the vault under `app_root`, without creating one.
/// Any failure (no vault, a wrong key, a corrupt row) reads as "nothing stored", so the caller
/// falls back to the environment exactly as an agent that never ran the setup does.
async fn read_vault_credentials(
    app_root: std::path::PathBuf,
    provider: String,
) -> StoredCredentials {
    let secret = std::env::var(adam_oauth::channel_credentials::OAUTH_SECRET_ENV).ok();
    let Ok(Some(vault)) =
        adam_oauth::channel_credentials::open_app_vault(&app_root, secret.as_deref(), false).await
    else {
        return StoredCredentials::default();
    };
    adam_oauth::channel_credentials::get_channel_credentials(&vault, &provider)
        .await
        .ok()
        .flatten()
        .unwrap_or_default()
}

/// The vault read, run to completion on a private thread with its own runtime so the synchronous
/// [`ChannelCredential::value`] works both inside and outside an async context (channel modules
/// are constructed synchronously, often on a runtime worker).
fn load_vault_credentials(app_root: std::path::PathBuf, provider: &str) -> StoredCredentials {
    let provider = provider.to_string();
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map(|runtime| runtime.block_on(read_vault_credentials(app_root, provider)))
                    .unwrap_or_default()
            })
            .join()
            .unwrap_or_default()
    })
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

/// A channel provider's credentials, as `adam integration setup <provider>` stored them.
///
/// eve's managed channel setups write `credentials: connect<Provider>Credentials("<uid>")`, which
/// resolves the credentials from the Vercel Connect connector the setup provisioned, at call
/// time. adam's setups store them in the agent's encrypted vault (`.adam/oauth.db`, keyed by
/// `ADAM_OAUTH_SECRET` or `.adam/oauth.secret`) instead, and the generated module passes the
/// channel a lazy [`CredentialSecret`] for each value the channel resolves per use:
///
/// ```ignore
/// bot_token: adam::channels::credential("discord").secret("DISCORD_BOT_TOKEN").map(Into::into),
/// ```
///
/// Every read goes back to the vault when its files changed since the last read, so a credential
/// stored again by `adam integration setup` (or any other vault write) applies on the next
/// request without a restart.
///
/// Keys are environment variable names. A key the vault does not hold is read from the
/// environment variable of the same name, so an agent deployed with plain environment variables
/// (and no vault) keeps working unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelCredential {
    provider: String,
    app_root: Option<std::path::PathBuf>,
}

/// The stored credentials for `provider` (`discord`, `teams`, `github`, `linq`, `photon`, `slack`).
pub fn credential(provider: &str) -> ChannelCredential {
    ChannelCredential {
        provider: provider.to_string(),
        app_root: None,
    }
}

impl ChannelCredential {
    /// Reads from the vault under `app_root` instead of the process's agent root (tests, tools).
    #[must_use]
    pub fn at(mut self, app_root: impl Into<std::path::PathBuf>) -> Self {
        self.app_root = Some(app_root.into());
        self
    }

    /// The provider this handle reads.
    pub fn provider(&self) -> &str {
        &self.provider
    }

    fn cache_key(&self) -> (std::path::PathBuf, String) {
        let root = self.app_root.clone().unwrap_or_else(credential_root);
        (root, self.provider.clone())
    }

    /// The stored credentials, re-read when the vault changed since the cached read. The
    /// fingerprint is taken before the read, so a write racing the read makes the next call
    /// read again rather than pinning a stale value.
    fn stored(&self) -> StoredCredentials {
        let key = self.cache_key();
        let fingerprint = vault_fingerprint(&key.0);
        if let Some(stored) = cached_credentials(&key, &fingerprint) {
            return stored;
        }
        let stored = load_vault_credentials(key.0.clone(), &self.provider);
        remember_credentials(key, fingerprint, &stored);
        stored
    }

    /// [`Self::stored`] for async callers: a changed vault is read on the caller's runtime.
    async fn stored_async(&self) -> StoredCredentials {
        let key = self.cache_key();
        let fingerprint = vault_fingerprint(&key.0);
        if let Some(stored) = cached_credentials(&key, &fingerprint) {
            return stored;
        }
        let stored = read_vault_credentials(key.0.clone(), self.provider.clone()).await;
        remember_credentials(key, fingerprint, &stored);
        stored
    }

    /// The value stored under `key`, else the `key` environment variable, else `None` (the
    /// channel then applies its own default, usually the same environment variable).
    pub fn value(&self, key: &str) -> Option<String> {
        non_empty(self.stored().get(key).cloned()).or_else(|| non_empty(std::env::var(key).ok()))
    }

    /// [`Self::value`] for async callers.
    pub async fn value_async(&self, key: &str) -> Option<String> {
        non_empty(self.stored_async().await.get(key).cloned())
            .or_else(|| non_empty(std::env::var(key).ok()))
    }

    /// A lazy handle on `key` that the channel resolves on each use, or `None` when neither the
    /// vault nor the environment holds `key` now (the channel then applies its own default).
    pub fn secret(&self, key: &str) -> Option<CredentialSecret> {
        self.value(key).map(|_| CredentialSecret {
            credential: self.clone(),
            key: key.to_string(),
        })
    }

    /// [`Self::value`], failing with a message that names both places it looked.
    pub fn require(&self, key: &str) -> Result<String, adam_definitions::BoxError> {
        self.value(key).ok_or_else(|| self.missing(key))
    }

    fn missing(&self, key: &str) -> adam_definitions::BoxError {
        format!(
            "{key} is not set: run `adam integration setup {}` to store it, or set the {key} environment variable.",
            self.provider
        )
        .into()
    }

    /// Photon project credentials (`IMESSAGE_PROJECT_ID`/`IMESSAGE_PROJECT_SECRET` style keys),
    /// resolved on each use (eve `connectPhotonCredentials(uid)`). A missing key resolves to an
    /// empty value, as the construction-time read did.
    #[cfg(feature = "channel-photon")]
    pub fn photon_credentials(
        &self,
        project_id_key: &str,
        project_secret_key: &str,
    ) -> adam_channel_photon::IMessageCredentialProvider {
        let credential = self.clone();
        let project_id_key = project_id_key.to_string();
        let project_secret_key = project_secret_key.to_string();
        adam_channel_photon::photon_lazy_credentials(move || {
            let credential = credential.clone();
            let project_id_key = project_id_key.clone();
            let project_secret_key = project_secret_key.clone();
            async move {
                let project_id = credential.value_async(&project_id_key).await;
                let project_secret = credential.value_async(&project_secret_key).await;
                Ok((
                    project_id.unwrap_or_default(),
                    project_secret.unwrap_or_default(),
                ))
            }
        })
    }
}

/// One stored credential, resolved from the vault (else the environment) each time a channel
/// uses it. Built by [`ChannelCredential::secret`]; converts into each channel's lazy credential
/// type (`DiscordSecret`, `TeamsSecret`, GitHub's `LazyString`, `LinqCredentialValue`,
/// `SlackBotToken`, `SlackSigningSecret`, `PhotonWebhookSecret`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialSecret {
    credential: ChannelCredential,
    key: String,
}

impl CredentialSecret {
    /// The environment variable name the value is stored under.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The current value, failing when neither the vault nor the environment holds it any more.
    pub async fn resolve(&self) -> Result<String, adam_definitions::BoxError> {
        self.credential
            .value_async(&self.key)
            .await
            .ok_or_else(|| self.credential.missing(&self.key))
    }
}

#[cfg(feature = "channel-discord")]
impl From<CredentialSecret> for adam_channel_discord::DiscordSecret {
    fn from(secret: CredentialSecret) -> Self {
        Self::provider(move || {
            let secret = secret.clone();
            async move { secret.resolve().await }
        })
    }
}

#[cfg(feature = "channel-teams")]
impl From<CredentialSecret> for adam_channel_teams::api::TeamsSecret {
    fn from(secret: CredentialSecret) -> Self {
        Self::resolver(move || {
            let secret = secret.clone();
            async move { secret.resolve().await }
        })
    }
}

#[cfg(feature = "channel-github")]
impl From<CredentialSecret> for adam_channel_github::LazyString {
    fn from(secret: CredentialSecret) -> Self {
        Self::lazy(move || {
            let secret = secret.clone();
            async move { secret.resolve().await }
        })
    }
}

#[cfg(feature = "channel-linq")]
impl From<CredentialSecret> for adam_channel_linq::LinqCredentialValue {
    /// Linq resolvers cannot fail; a value that disappeared resolves empty, which the channel
    /// then rejects the same way it rejects an unset credential.
    fn from(secret: CredentialSecret) -> Self {
        Self::Resolver(std::sync::Arc::new(move || {
            let secret = secret.clone();
            Box::pin(async move { secret.resolve().await.unwrap_or_default() })
        }))
    }
}

#[cfg(feature = "channel-slack")]
impl From<CredentialSecret> for adam_channel_slack::api::SlackBotToken {
    fn from(secret: CredentialSecret) -> Self {
        Self::async_provider(move |_context| {
            let secret = secret.clone();
            async move { secret.resolve().await }
        })
    }
}

#[cfg(feature = "channel-slack")]
impl From<CredentialSecret> for adam_channel_slack::verify::SlackSigningSecret {
    fn from(secret: CredentialSecret) -> Self {
        Self::provider(move || {
            let secret = secret.clone();
            async move { secret.resolve().await }
        })
    }
}

#[cfg(feature = "channel-photon")]
impl From<CredentialSecret> for adam_channel_photon::PhotonWebhookSecret {
    fn from(secret: CredentialSecret) -> Self {
        Self::resolver(move || {
            let secret = secret.clone();
            async move { secret.resolve().await }
        })
    }
}

#[cfg(test)]
mod credential_tests {
    use super::*;

    fn temp_root() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "adam-channel-credential-{}",
            adam_oauth::pkce::random_token(8)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn reads_a_stored_value_and_falls_back_to_the_environment() {
        let root = temp_root();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let vault = adam_oauth::channel_credentials::open_app_vault(&root, None, true)
                .await
                .unwrap()
                .unwrap();
            let stored = [(
                "ADAM_TEST_CHANNEL_TOKEN".to_string(),
                "from-vault".to_string(),
            )]
            .into_iter()
            .collect();
            adam_oauth::channel_credentials::put_channel_credentials(&vault, "discord", &stored, 1)
                .await
                .unwrap();
        });
        let discord = credential("discord").at(&root);
        assert_eq!(
            discord.value("ADAM_TEST_CHANNEL_TOKEN").as_deref(),
            Some("from-vault")
        );
        // Also readable from inside a runtime, where channel modules are usually constructed.
        let inside = runtime.block_on(async { discord.value("ADAM_TEST_CHANNEL_TOKEN") });
        assert_eq!(inside.as_deref(), Some("from-vault"));
        // `PATH` is never stored, so it comes from the environment.
        assert_eq!(discord.value("PATH"), std::env::var("PATH").ok());
        assert!(discord.value("ADAM_TEST_CHANNEL_UNSET_KEY").is_none());
        let error = discord.require("ADAM_TEST_CHANNEL_UNSET_KEY").unwrap_err();
        assert!(error.to_string().contains("adam integration setup discord"));
        let _ = std::fs::remove_dir_all(&root);
    }

    async fn store(root: &std::path::Path, provider: &str, key: &str, value: &str) {
        let vault = adam_oauth::channel_credentials::open_app_vault(root, None, true)
            .await
            .unwrap()
            .unwrap();
        let stored = [(key.to_string(), value.to_string())].into_iter().collect();
        adam_oauth::channel_credentials::put_channel_credentials(&vault, provider, &stored, 1)
            .await
            .unwrap();
    }

    /// eve resolves connector credentials at call time; a credential stored again is read on the
    /// next use, by the same handle and by a lazy secret handed to a channel at construction.
    #[test]
    #[cfg(feature = "channels")]
    fn a_rotated_credential_applies_without_a_restart() {
        let root = temp_root();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(store(&root, "discord", "ADAM_TEST_ROTATED_TOKEN", "first"));
        let discord = credential("discord").at(&root);
        assert_eq!(
            discord.value("ADAM_TEST_ROTATED_TOKEN").as_deref(),
            Some("first")
        );
        let secret = discord.secret("ADAM_TEST_ROTATED_TOKEN").unwrap();
        let bot_token: adam_channel_discord::DiscordSecret = secret.clone().into();
        let app_slug: adam_channel_github::LazyString = secret.clone().into();
        // The other channels' lazy types accept the same handle.
        let _: adam_channel_teams::api::TeamsSecret = secret.clone().into();
        let _: adam_channel_linq::LinqCredentialValue = secret.clone().into();
        let _: adam_channel_slack::api::SlackBotToken = secret.clone().into();
        let signing_secret: adam_channel_slack::verify::SlackSigningSecret = secret.clone().into();
        let webhook_secret: adam_channel_photon::PhotonWebhookSecret = secret.clone().into();
        assert_eq!(runtime.block_on(bot_token.resolve()).unwrap(), "first");

        runtime.block_on(store(&root, "discord", "ADAM_TEST_ROTATED_TOKEN", "second"));
        assert_eq!(
            discord.value("ADAM_TEST_ROTATED_TOKEN").as_deref(),
            Some("second")
        );
        assert_eq!(runtime.block_on(bot_token.resolve()).unwrap(), "second");
        assert_eq!(runtime.block_on(app_slug.resolve()).unwrap(), "second");
        assert_eq!(
            runtime.block_on(signing_secret.resolve()).unwrap(),
            "second"
        );
        assert_eq!(
            runtime.block_on(webhook_secret.resolve()).unwrap(),
            "second"
        );
        assert_eq!(runtime.block_on(secret.resolve()).unwrap(), "second");

        let photon = credential("discord")
            .at(&root)
            .photon_credentials("ADAM_TEST_ROTATED_TOKEN", "ADAM_TEST_CHANNEL_UNSET_KEY");
        let resolved = runtime.block_on(photon()).unwrap();
        assert_eq!(resolved.project_id, "second");
        assert_eq!(resolved.project_secret, "");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The credential fields `adam integration setup` generates, verbatim, type-check against
    /// each channel's config (the setup crate renders them as text and cannot compile them).
    #[test]
    #[cfg(feature = "channels")]
    fn generated_credential_fields_type_check() {
        let _ = adam_channel_discord::DiscordChannelCredentials {
            application_id: crate::channels::credential("discord")
                .secret("DISCORD_APPLICATION_ID")
                .map(Into::into),
            bot_token: crate::channels::credential("discord")
                .secret("DISCORD_BOT_TOKEN")
                .map(Into::into),
            public_key: crate::channels::credential("discord")
                .secret("DISCORD_PUBLIC_KEY")
                .map(Into::into),
            webhook_verifier: None,
        };
        let _ = adam_channel_teams::TeamsChannelCredentials {
            app_id: crate::channels::credential("teams")
                .secret("TEAMS_APP_ID")
                .map(Into::into),
            ..Default::default()
        };
        let _ = adam_channel_github::GitHubChannelCredentials {
            app_slug: crate::channels::credential("github")
                .secret("GITHUB_APP_SLUG")
                .map(Into::into),
            ..Default::default()
        };
        let _ = adam_channel_linq::LinqChannelCredentials {
            api_key: crate::channels::credential("linq")
                .secret("LINQ_API_KEY")
                .map(Into::into),
            signing_secret: None,
            webhook_verifier: None,
        };
        let _ = adam_channel_slack::slack_channel::SlackChannelCredentials {
            bot_token: crate::channels::credential("slack")
                .secret("SLACK_BOT_TOKEN")
                .map(Into::into),
            signing_secret: crate::channels::credential("slack")
                .secret("SLACK_SIGNING_SECRET")
                .map(Into::into),
            webhook_verifier: None,
        };
        let _: adam_channel_photon::IMessageCredentialProvider =
            crate::channels::credential("photon")
                .photon_credentials("IMESSAGE_PROJECT_ID", "IMESSAGE_PROJECT_SECRET");
        let _: Option<adam_channel_photon::PhotonWebhookSecret> =
            crate::channels::credential("photon")
                .secret("IMESSAGE_WEBHOOK_SECRET")
                .map(Into::into);
        let _: Option<adam_channel_photon::PhotonWebhookSecret> =
            std::env::var("IMESSAGE_WEBHOOK_SECRET")
                .ok()
                .map(Into::into);
    }

    #[test]
    fn a_key_held_nowhere_has_no_secret() {
        let root = temp_root();
        assert!(
            credential("teams")
                .at(&root)
                .secret("ADAM_TEST_CHANNEL_UNSET_KEY")
                .is_none()
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn an_agent_without_a_vault_reads_only_the_environment() {
        let root = temp_root();
        let teams = credential("teams").at(&root);
        assert!(teams.value("ADAM_TEST_CHANNEL_UNSET_KEY").is_none());
        assert!(!root.join(".adam").exists());
        let _ = std::fs::remove_dir_all(&root);
    }
}
