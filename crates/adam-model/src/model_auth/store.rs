//! The machine secret store seam and what model-auth keeps in it
//! (`internal/model-auth/store.ts`).
//!
//! eve writes to the OS secret store (`just-secrets`, service `eve`). adam keeps the same named
//! secrets (`vercel`, `openai-key`, `anthropic-key`, `ai-gateway-key`) behind [`ModelSecretStore`]
//! so the backing store follows adam's conventions: `adam-setup` backs it with the OS keychain
//! (`keyring`, the same service its `/login` writes the gateway key under), tests with
//! [`MemoryModelSecretStore`]. The default-connection preference stays a `0600` JSON file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use adam_definitions::BoxFuture;
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};

use super::{ModelAuthError, ModelAuthResult};

/// The OS secret store's per-value limit eve enforces (`2560` bytes).
pub const MAX_MODEL_SECRET_BYTES: usize = 2560;

/// A named secret store. Implementations must never include a value in an error.
pub trait ModelSecretStore: Send + Sync {
    /// Reads `name`; `Err(())` means the store itself is unreachable.
    fn get(&self, name: &str) -> BoxFuture<'_, Result<Option<String>, ()>>;
    /// Writes `name`; `Err(())` means the store itself is unreachable.
    fn set(&self, name: &str, value: &str) -> BoxFuture<'_, Result<(), ()>>;
}

/// A store with nothing in it and no writes (the default outside `adam dev`/setup).
#[derive(Clone, Copy, Debug, Default)]
pub struct EmptyModelSecretStore;

impl ModelSecretStore for EmptyModelSecretStore {
    fn get(&self, _name: &str) -> BoxFuture<'_, Result<Option<String>, ()>> {
        Box::pin(async { Ok(None) })
    }
    fn set(&self, _name: &str, _value: &str) -> BoxFuture<'_, Result<(), ()>> {
        Box::pin(async { Err(()) })
    }
}

/// An in-memory store, for tests.
#[derive(Debug, Default)]
pub struct MemoryModelSecretStore {
    values: Mutex<BTreeMap<String, String>>,
    fail: Mutex<bool>,
}

impl MemoryModelSecretStore {
    pub fn new() -> Self {
        Self::default()
    }
    /// Makes every subsequent call fail as an unreachable store would.
    pub fn fail(&self, fail: bool) {
        *self.fail.lock() = fail;
    }
    /// A raw stored value.
    pub fn raw(&self, name: &str) -> Option<String> {
        self.values.lock().get(name).cloned()
    }
    /// Seeds a raw value.
    pub fn insert(&self, name: &str, value: &str) {
        self.values.lock().insert(name.into(), value.into());
    }
    /// Removes a stored value, simulating the OS entry vanishing.
    pub fn remove(&self, name: &str) -> Option<String> {
        self.values.lock().remove(name)
    }
}

impl ModelSecretStore for MemoryModelSecretStore {
    fn get(&self, name: &str) -> BoxFuture<'_, Result<Option<String>, ()>> {
        let result = if *self.fail.lock() {
            Err(())
        } else {
            Ok(self.values.lock().get(name).cloned())
        };
        Box::pin(async move { result })
    }
    fn set(&self, name: &str, value: &str) -> BoxFuture<'_, Result<(), ()>> {
        let result = if *self.fail.lock() {
            Err(())
        } else {
            self.values.lock().insert(name.into(), value.into());
            Ok(())
        };
        Box::pin(async move { result })
    }
}

static DEFAULT_STORE: LazyLock<RwLock<Arc<ModelSecrets>>> =
    LazyLock::new(|| RwLock::new(Arc::new(ModelSecrets::new(Arc::new(EmptyModelSecretStore)))));

/// Installs the process-wide secret store (the `adam dev` supervisor installs the OS keychain).
pub fn install_model_secret_store(store: Arc<dyn ModelSecretStore>) {
    *DEFAULT_STORE.write() = Arc::new(ModelSecrets::new(store));
}

/// The process-wide [`ModelSecrets`].
pub fn model_secrets() -> Arc<ModelSecrets> {
    DEFAULT_STORE.read().clone()
}

/// A Vercel account session (`VercelSession`). The access token lives only in memory.
#[derive(Clone, PartialEq, Eq)]
pub struct VercelSession {
    pub access_token: String,
    pub refresh_token: String,
    /// Absolute expiry in milliseconds since the Unix epoch.
    pub expires_at: u64,
    pub team_id: String,
    pub team_name: String,
}

impl std::fmt::Debug for VercelSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VercelSession")
            .field("expires_at", &self.expires_at)
            .field("team_id", &self.team_id)
            .field("team_name", &self.team_name)
            .finish_non_exhaustive()
    }
}

/// Model secrets over one [`ModelSecretStore`], with eve's size limit, fixed error text and the
/// in-process Vercel access-token cache.
pub struct ModelSecrets {
    store: Arc<dyn ModelSecretStore>,
    vercel: Mutex<Option<(String, VercelSession)>>,
}

impl std::fmt::Debug for ModelSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ModelSecrets(..)")
    }
}

impl ModelSecrets {
    pub fn new(store: Arc<dyn ModelSecretStore>) -> Self {
        Self {
            store,
            vercel: Mutex::new(None),
        }
    }

    /// `readModelSecret`.
    pub async fn read_model_secret(&self, name: &str) -> ModelAuthResult<Option<String>> {
        match self.store.get(name).await {
            Ok(Some(value)) if value.len() > MAX_MODEL_SECRET_BYTES => Err(read_error()),
            Ok(value) => Ok(value),
            Err(()) => Err(read_error()),
        }
    }

    /// `writeModelSecret`.
    pub async fn write_model_secret(&self, name: &str, value: &str) -> ModelAuthResult<()> {
        if value.len() > MAX_MODEL_SECRET_BYTES {
            return Err(write_error());
        }
        self.store
            .set(name, value)
            .await
            .map_err(|()| write_error())
    }

    /// `writeVercelSession`: persists only the refresh credential and team.
    pub async fn write_vercel_session(
        &self,
        session: &VercelSession,
        client_id: &str,
    ) -> ModelAuthResult<()> {
        let stored = json!({
            "clientId": client_id,
            "refreshToken": session.refresh_token,
            "teamId": session.team_id,
            "teamName": session.team_name,
        });
        self.write_model_secret("vercel", &stored.to_string())
            .await?;
        *self.vercel.lock() = Some((client_id.to_string(), session.clone()));
        Ok(())
    }

    /// `readVercelSession`: the stored session for `client_id`, with the in-memory access token
    /// only while the refresh credential is unchanged.
    pub async fn read_vercel_session(
        &self,
        client_id: &str,
    ) -> ModelAuthResult<Option<VercelSession>> {
        let Some(raw) = self.read_model_secret("vercel").await? else {
            return Ok(None);
        };
        let invalid = || {
            ModelAuthError::message("Saved Vercel login is invalid. Run /login to sign in again.")
        };
        let value: Value = serde_json::from_str(&raw).map_err(|_| invalid())?;
        let Some(object) = value.as_object() else {
            return Ok(None);
        };
        if object.get("clientId").and_then(Value::as_str) != Some(client_id) {
            return Ok(None);
        }
        let field = |name: &str| object.get(name).and_then(Value::as_str).map(str::to_string);
        let (Some(refresh_token), Some(team_id), Some(team_name)) =
            (field("refreshToken"), field("teamId"), field("teamName"))
        else {
            return Err(invalid());
        };
        let cached = self
            .vercel
            .lock()
            .as_ref()
            .filter(|(id, session)| id == client_id && session.refresh_token == refresh_token)
            .map(|(_, session)| (session.access_token.clone(), session.expires_at));
        let (access_token, expires_at) = cached.unwrap_or_default();
        Ok(Some(VercelSession {
            access_token,
            refresh_token,
            expires_at,
            team_id,
            team_name,
        }))
    }
}

fn read_error() -> ModelAuthError {
    ModelAuthError::message("Cannot read the OS secret store. Unlock it and retry /login.")
}

fn write_error() -> ModelAuthError {
    ModelAuthError::message("Cannot save to the OS secret store. Unlock it and retry /login.")
}

/// The providers whose API keys `/login` can store (`modelKeySecretName`'s domain).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelKeyProvider {
    OpenAi,
    Anthropic,
    OpenRouter,
    Tuara,
    AiGatewayKey,
}

impl ModelKeyProvider {
    /// The connection name (`openai` | `anthropic` | `ai-gateway-key`).
    pub fn connection(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::OpenRouter => "openrouter",
            Self::Tuara => "tuara",
            Self::AiGatewayKey => "ai-gateway-key",
        }
    }
    /// The environment variable carrying the key (`KEY_ENV`).
    pub fn env_var(self) -> &'static str {
        match self {
            Self::OpenAi => crate::resolve::OPENAI_API_KEY_ENV,
            Self::Anthropic => crate::resolve::ANTHROPIC_API_KEY_ENV,
            Self::OpenRouter => crate::resolve::OPENROUTER_API_KEY_ENV,
            Self::Tuara => crate::resolve::TUARA_API_KEY_ENV,
            Self::AiGatewayKey => crate::resolve::AI_GATEWAY_API_KEY_ENV,
        }
    }
}

/// `modelKeySecretName`.
pub fn model_key_secret_name(provider: ModelKeyProvider) -> &'static str {
    match provider {
        ModelKeyProvider::OpenAi => "openai-key",
        ModelKeyProvider::Anthropic => "anthropic-key",
        ModelKeyProvider::OpenRouter => "openrouter-key",
        ModelKeyProvider::Tuara => "tuara-key",
        ModelKeyProvider::AiGatewayKey => "ai-gateway-key",
    }
}

/// The supported model-auth connections (`CONNECTIONS`).
pub const MODEL_CONNECTIONS: [&str; 7] = [
    "chatgpt",
    "vercel",
    "ai-gateway-key",
    "openai",
    "anthropic",
    "openrouter",
    "tuara",
];

/// `isModelConnection`.
pub fn is_model_connection(value: &str) -> bool {
    MODEL_CONNECTIONS.contains(&value)
}

/// Where the default-connection preference lives (`~/.eve/connection.json` in eve).
pub fn default_connection_path(home: &Path) -> PathBuf {
    home.join(".adam").join("connection.json")
}

/// `readDefaultConnection`: a missing or malformed preference reads as none.
pub fn read_default_connection(home: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(default_connection_path(home)).ok()?;
    let value: Value = serde_json::from_str(&raw).ok()?;
    let selected = value.get("selected")?.as_str()?;
    (is_model_connection(selected) || selected == "vercel-cli").then(|| selected.to_string())
}

/// `writeDefaultConnection`: atomically replaces the preference with a `0600` file.
pub fn write_default_connection(home: &Path, selected: &str) -> std::io::Result<()> {
    let target = default_connection_path(home);
    if let Some(dir) = target.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let temporary = target.with_extension(format!("{}.tmp", std::process::id()));
    std::fs::write(&temporary, format!("{}\n", json!({ "selected": selected })))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(&temporary, &target)
}

#[cfg(test)]
mod tests {
    //! Port of `internal/model-auth/store.test.ts`.

    use super::*;

    const CLIENT_ID: &str = "client-a";

    fn secrets() -> (Arc<MemoryModelSecretStore>, ModelSecrets) {
        let store = Arc::new(MemoryModelSecretStore::new());
        (store.clone(), ModelSecrets::new(store))
    }

    /// "stores only refresh credentials, keeping large access tokens in memory". Also the
    /// storage-format half of `internal/model-auth/development-broker-session.integration.test.ts`'s
    /// "shares the access token returned by OAuth without refreshing it in the runtime" (the
    /// persisted secret never carries the access token, only the refresh token/team; the other
    /// half -- workers reading a live host session over the loopback broker without restarting --
    /// is `model_auth_development_broker.rs`'s
    /// `reads_current_host_credentials_and_teams_without_restarting_workers`).
    #[tokio::test]
    async fn stores_only_refresh_credentials_keeping_large_access_tokens_in_memory() {
        let (store, secrets) = secrets();
        let session = VercelSession {
            access_token: "large-token".repeat(600),
            refresh_token: "refresh".into(),
            expires_at: 4_000_000_000_000,
            team_id: "team_a".into(),
            team_name: "Alice".into(),
        };
        secrets
            .write_vercel_session(&session, CLIENT_ID)
            .await
            .unwrap();
        let stored = store.raw("vercel").unwrap();
        assert!(stored.contains(CLIENT_ID));
        assert!(!stored.contains(&session.access_token));
        assert!(!stored.contains("accessToken"));
        assert_eq!(
            secrets.read_vercel_session(CLIENT_ID).await.unwrap(),
            Some(session)
        );
    }

    /// "invalidates an access token after another process rotates the refresh credential"
    #[tokio::test]
    async fn invalidates_an_access_token_after_another_process_rotates_the_refresh_credential() {
        let (store, secrets) = secrets();
        store.insert(
            "vercel",
            &json!({ "clientId": CLIENT_ID, "refreshToken": "rotated", "teamId": "team_a", "teamName": "Alice" })
                .to_string(),
        );
        let session = secrets
            .read_vercel_session(CLIENT_ID)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session.access_token, "");
        assert_eq!(session.expires_at, 0);
    }

    /// "ignores sessions issued to a different OAuth client"
    #[tokio::test]
    async fn ignores_sessions_issued_to_a_different_oauth_client() {
        let (store, secrets) = secrets();
        store.insert(
            "vercel",
            &json!({ "clientId": "client-b", "refreshToken": "refresh", "teamId": "team_a", "teamName": "Alice" })
                .to_string(),
        );
        assert_eq!(secrets.read_vercel_session(CLIENT_ID).await.unwrap(), None);
    }

    /// "does not leak credential values when secure storage fails"
    #[tokio::test]
    async fn does_not_leak_credential_values_when_secure_storage_fails() {
        let (store, secrets) = secrets();
        store.fail(true);
        let error = secrets
            .write_model_secret("openai-key", "secret-value")
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Cannot save to the OS secret store")
        );
        assert!(!error.to_string().contains("secret-value"));
    }

    #[test]
    fn round_trips_the_default_connection() {
        let home =
            std::env::temp_dir().join(format!("adam-model-auth-home-{}", std::process::id()));
        assert_eq!(read_default_connection(&home), None);
        write_default_connection(&home, "chatgpt").unwrap();
        assert_eq!(read_default_connection(&home).as_deref(), Some("chatgpt"));
        write_default_connection(&home, "nonsense").unwrap();
        assert_eq!(read_default_connection(&home), None);
        let _ = std::fs::remove_dir_all(&home);
    }
}
