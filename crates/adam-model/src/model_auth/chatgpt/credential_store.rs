//! adam-owned ChatGPT credentials, used only when the `codex` binary is not installed
//! (`public/models/openai/chatgpt/credential-store.ts`).
//!
//! eve keeps `{sessionId, refreshToken, accountId, accountLabel}` in the OS secret store and the
//! access token only in memory. adam keeps the same refresh/rotation logic behind
//! [`ChatGptSessionStorage`]: [`SecretChatGptSessionStorage`] is eve's layout over a
//! `ModelSecrets` store, and [`VaultChatGptSessionStorage`] is the session in adam's encrypted
//! OAuth vault (where adam's `/login` records the ChatGPT sign-in), behind the
//! [`ChatGptSessionVault`] seam the crates that open the vault implement.
//!
//! Every refresh and every replacement runs under eve's credential lock: an in-process mutex plus,
//! once [`SessionChatGptCredentialStore::with_lock_path`] names one, a `mkdir` lock in the adam
//! home directory (`~/.adam/auth/chatgpt.json.lock`, eve's `~/.eve/auth/chatgpt.json.lock`), so
//! two processes sharing one sign-in never spend the same single-use refresh token twice.
//!
//! `public/models/openai/chatgpt/credential-store.scenario.test.ts` cases adapted rather than
//! ported (adam never wrote eve's legacy plaintext session file, and [`ChatGptCredentialStore`]
//! has no `update(callback, {replace})` API distinguishing a native OS get/set failure from a
//! clean one):
//! - "sanitizes native %s failures and preserves plaintext until a successful secure save"
//! - "recovers when a native write reports failure after committing the session"
//! - "replaces an invalid OS record after explicit sign-in (%#)"
//! - "retries legacy cleanup after secure persistence succeeds but removal fails"

use std::hash::{BuildHasher, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::BoxFuture;
use parking_lot::Mutex;
use serde_json::{Value, json};

use super::auth::{extract_codex_account_id_from_token, extract_codex_account_label_from_token};
use super::oauth::{
    CHATGPT_LOGIN_HINT, ChatGptCredentials, ChatGptRefreshCredentials, ChatGptTokenRequest,
    request_chatgpt_tokens,
};
use super::token::{ChatGptToken, is_chatgpt_token_fresh};
use crate::model_auth::lock::DirectoryLock;
use crate::model_auth::store::{MAX_MODEL_SECRET_BYTES, ModelSecrets};
use crate::model_auth::token_sha256_hex;
use crate::model_auth::{ModelAuthError, ModelAuthResult};

/// A stored ChatGPT session as its storage sees it.
#[derive(Clone)]
pub struct StoredChatGptSession {
    /// Identifies one sign-in; rotation by another process changes it or its refresh token.
    pub session_id: String,
    pub refresh: ChatGptRefreshCredentials,
    /// An access token the storage itself persists (encrypted stores only).
    pub live: Option<(String, u64)>,
}

/// Where a ChatGPT session is persisted.
pub trait ChatGptSessionStorage: Send + Sync {
    /// The stored session, if any.
    fn load(&self) -> BoxFuture<'_, ModelAuthResult<Option<StoredChatGptSession>>>;
    /// Replaces the stored session.
    fn save<'a>(
        &'a self,
        session_id: &'a str,
        credentials: &'a ChatGptCredentials,
    ) -> BoxFuture<'a, ModelAuthResult<()>>;
}

/// Either persisted half of a session (`ChatGptRefreshCredentials | ChatGptCredentials`).
#[derive(Clone, Debug)]
pub enum ChatGptStoredCredentials {
    Refresh(ChatGptRefreshCredentials),
    Live(ChatGptCredentials),
}

impl ChatGptStoredCredentials {
    fn refresh(&self) -> ChatGptRefreshCredentials {
        match self {
            Self::Refresh(refresh) => refresh.clone(),
            Self::Live(live) => live.refresh(),
        }
    }
    fn token(&self) -> Option<ChatGptToken> {
        match self {
            Self::Refresh(_) => None,
            Self::Live(live) => Some(ChatGptToken {
                token: live.access_token.clone(),
                account_id: live.account_id.clone(),
                account_label: live.account_label.clone(),
                expires_at: Some(live.expires_at),
            }),
        }
    }
}

/// The adam-owned credential source the token broker falls back to (`ChatGptCredentialStore`).
pub trait ChatGptCredentialStore: Send + Sync {
    /// The stored credentials.
    fn read(&self) -> BoxFuture<'_, ModelAuthResult<Option<ChatGptStoredCredentials>>>;
    /// A fresh access token, refreshing (or force-refreshing a rejected one) as needed.
    fn resolve_token(
        &self,
        force_refresh: bool,
        now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>>;
    /// Replaces the stored session with a new sign-in.
    fn replace<'a>(
        &'a self,
        credentials: &'a ChatGptCredentials,
    ) -> BoxFuture<'a, ModelAuthResult<()>>;
}

/// How long a waiter keeps retrying the credential lock (eve: native reads and writes can each
/// wait two minutes for OS prompts, plus the OAuth refresh).
const CHATGPT_LOCK_WAIT: Duration = Duration::from_secs(35);
/// A lock older than this is abandoned and broken (eve's ten-minute threshold).
const CHATGPT_LOCK_STALE: Duration = Duration::from_secs(10 * 60);
const CHATGPT_LOCK_BUSY: &str =
    "Another adam process is updating the ChatGPT session. Retry shortly.";

/// Where the cross-process ChatGPT credential lock lives under `home`
/// (`~/.adam/auth/chatgpt.json.lock`; eve `~/.eve/auth/chatgpt.json.lock`).
pub fn chatgpt_lock_path(home: &Path) -> PathBuf {
    home.join(".adam").join("auth").join("chatgpt.json.lock")
}

/// eve's rotation-aware store over any [`ChatGptSessionStorage`] (`createChatGptCredentialStore`).
pub struct SessionChatGptCredentialStore {
    storage: Arc<dyn ChatGptSessionStorage>,
    token_url: Option<String>,
    lock_path: Option<PathBuf>,
    lock_wait: Duration,
    cached: Mutex<Option<(String, ChatGptCredentials)>>,
    update: tokio::sync::Mutex<()>,
}

/// The in-process half and, when configured, the cross-process half of the credential lock.
struct CredentialLock<'a> {
    _local: tokio::sync::MutexGuard<'a, ()>,
    _shared: Option<DirectoryLock>,
}

impl SessionChatGptCredentialStore {
    /// A store whose credential lock covers this process only; production stores add the shared
    /// lock with [`Self::with_lock_path`] or [`Self::with_home_lock`].
    pub fn new(storage: Arc<dyn ChatGptSessionStorage>) -> Self {
        Self {
            storage,
            token_url: None,
            lock_path: None,
            lock_wait: CHATGPT_LOCK_WAIT,
            cached: Mutex::new(None),
            update: tokio::sync::Mutex::new(()),
        }
    }

    /// Points refreshes at another token endpoint (tests).
    pub fn with_token_url(mut self, url: impl Into<String>) -> Self {
        self.token_url = Some(url.into());
        self
    }

    /// Serializes refreshes and replacements with every other process through a `mkdir` lock at
    /// `path` (eve's `${path}.lock`).
    pub fn with_lock_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.lock_path = Some(path.into());
        self
    }

    /// [`Self::with_lock_path`] at [`chatgpt_lock_path`] under `home`; without a home directory
    /// the lock stays in-process.
    pub fn with_home_lock(self, home: Option<&Path>) -> Self {
        match home {
            Some(home) => self.with_lock_path(chatgpt_lock_path(home)),
            None => self,
        }
    }

    /// The configured cross-process lock, if any.
    pub fn lock_path(&self) -> Option<&Path> {
        self.lock_path.as_deref()
    }

    async fn lock(&self) -> ModelAuthResult<CredentialLock<'_>> {
        let local = self.update.lock().await;
        let shared = match &self.lock_path {
            Some(path) => Some(
                DirectoryLock::acquire(path, CHATGPT_LOCK_STALE, self.lock_wait, CHATGPT_LOCK_BUSY)
                    .await?,
            ),
            None => None,
        };
        Ok(CredentialLock {
            _local: local,
            _shared: shared,
        })
    }

    async fn load(&self) -> ModelAuthResult<Option<(String, ChatGptStoredCredentials)>> {
        let Some(stored) = self.storage.load().await? else {
            *self.cached.lock() = None;
            return Ok(None);
        };
        // Rotation in another process does not invalidate this process's live access token.
        let cached = self
            .cached
            .lock()
            .as_ref()
            .filter(|(session_id, _)| *session_id == stored.session_id)
            .map(|(_, live)| live.clone());
        let credentials = match (cached, stored.live) {
            (Some(live), _) => ChatGptStoredCredentials::Live(ChatGptCredentials {
                refresh_token: stored.refresh.refresh_token,
                account_id: stored.refresh.account_id,
                account_label: stored.refresh.account_label,
                ..live
            }),
            (None, Some((access_token, expires_at))) => {
                ChatGptStoredCredentials::Live(ChatGptCredentials {
                    access_token,
                    expires_at,
                    refresh_token: stored.refresh.refresh_token,
                    account_id: stored.refresh.account_id,
                    account_label: stored.refresh.account_label,
                })
            }
            (None, None) => ChatGptStoredCredentials::Refresh(stored.refresh),
        };
        Ok(Some((stored.session_id, credentials)))
    }

    async fn persist(
        &self,
        session_id: Option<String>,
        next: ChatGptCredentials,
    ) -> ModelAuthResult<ChatGptCredentials> {
        let session_id = session_id.unwrap_or_else(new_session_id);
        self.storage.save(&session_id, &next).await?;
        *self.cached.lock() = Some((session_id, next.clone()));
        Ok(next)
    }
}

fn new_session_id() -> String {
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(crate::model_auth::vercel::now_ms());
    let high = hasher.finish();
    hasher.write_u64(high);
    format!("{high:016x}{:016x}", hasher.finish())
}

impl ChatGptCredentialStore for SessionChatGptCredentialStore {
    fn read(&self) -> BoxFuture<'_, ModelAuthResult<Option<ChatGptStoredCredentials>>> {
        Box::pin(async move { Ok(self.load().await?.map(|(_, credentials)| credentials)) })
    }

    fn resolve_token(
        &self,
        force_refresh: bool,
        now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async move {
            let Some((_, credentials)) = self.load().await? else {
                if force_refresh {
                    return Err(ModelAuthError::ChatGptSignInRequired);
                }
                return Err(ModelAuthError::ChatGptSignedOut(format!(
                    "ChatGPT subscription is not signed in. {CHATGPT_LOGIN_HINT}"
                )));
            };
            let rejected = credentials.token().map(|token| token.token);
            let mut token = credentials.token();
            if force_refresh || !is_chatgpt_token_fresh(token.as_ref(), now_ms) {
                let _guard = self.lock().await?;
                let (session_id, current) = self
                    .load()
                    .await?
                    .ok_or(ModelAuthError::ChatGptSignInRequired)?;
                let current_token = current.token();
                let reusable = is_chatgpt_token_fresh(current_token.as_ref(), now_ms)
                    && (!force_refresh
                        || current_token.as_ref().map(|token| &token.token) != rejected.as_ref());
                token = if reusable {
                    current_token
                } else {
                    let previous = current.refresh();
                    let next = request_chatgpt_tokens(
                        &[
                            ("grant_type", "refresh_token"),
                            ("refresh_token", &previous.refresh_token),
                        ],
                        ChatGptTokenRequest {
                            token_url: self.token_url.as_deref(),
                            previous: Some(previous.clone()),
                            now_ms: Some(now_ms),
                            abort: None,
                        },
                    )
                    .await?;
                    let next = self.persist(Some(session_id), next).await?;
                    ChatGptStoredCredentials::Live(next).token()
                };
            }
            token.ok_or_else(|| {
                ModelAuthError::message(format!(
                    "ChatGPT access token is unavailable. {CHATGPT_LOGIN_HINT}"
                ))
            })
        })
    }

    fn replace<'a>(
        &'a self,
        credentials: &'a ChatGptCredentials,
    ) -> BoxFuture<'a, ModelAuthResult<()>> {
        Box::pin(async move {
            let _guard = self.lock().await?;
            self.persist(None, credentials.clone()).await.map(|_| ())
        })
    }
}

/// The name eve stores the ChatGPT session under.
pub const CHATGPT_SECRET_NAME: &str = "chatgpt";

fn invalid_stored_session() -> ModelAuthError {
    ModelAuthError::message(
        "The ChatGPT session in the OS secret store is invalid. Sign in again from /login to replace it.",
    )
}

/// eve's refresh-only layout over the machine secret store.
pub struct SecretChatGptSessionStorage {
    secrets: Arc<ModelSecrets>,
}

impl SecretChatGptSessionStorage {
    pub fn new(secrets: Arc<ModelSecrets>) -> Self {
        Self { secrets }
    }
}

impl ChatGptSessionStorage for SecretChatGptSessionStorage {
    fn load(&self) -> BoxFuture<'_, ModelAuthResult<Option<StoredChatGptSession>>> {
        Box::pin(async move {
            let Some(raw) = self.secrets.read_model_secret(CHATGPT_SECRET_NAME).await? else {
                return Ok(None);
            };
            let value: Value = serde_json::from_str(&raw).map_err(|_| invalid_stored_session())?;
            let field = |name: &str| {
                value
                    .get(name)
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
            };
            let (Some(session_id), Some(refresh_token)) =
                (field("sessionId"), field("refreshToken"))
            else {
                return Err(invalid_stored_session());
            };
            Ok(Some(StoredChatGptSession {
                session_id,
                refresh: ChatGptRefreshCredentials {
                    refresh_token,
                    account_id: field("accountId"),
                    account_label: field("accountLabel"),
                },
                live: None,
            }))
        })
    }

    fn save<'a>(
        &'a self,
        session_id: &'a str,
        credentials: &'a ChatGptCredentials,
    ) -> BoxFuture<'a, ModelAuthResult<()>> {
        Box::pin(async move {
            let mut value = json!({
                "sessionId": session_id,
                "refreshToken": credentials.refresh_token,
            });
            if let Some(account_id) = &credentials.account_id {
                value["accountId"] = json!(account_id);
            }
            if let Some(account_label) = &credentials.account_label {
                value["accountLabel"] = json!(account_label);
            }
            let value = value.to_string();
            if value.len() > MAX_MODEL_SECRET_BYTES {
                return Err(ModelAuthError::message(
                    "The ChatGPT refresh session exceeds the OS secret store's 2,560-byte limit. Use an API-key model instead.",
                ));
            }
            self.secrets
                .write_model_secret(CHATGPT_SECRET_NAME, &value)
                .await
        })
    }
}

/// The scope adam's encrypted OAuth vault stores the ChatGPT sign-in under.
pub const CHATGPT_VAULT_SCOPE: &str = "chatgpt-subscription";
/// The vault principal for the ChatGPT sign-in: one user per local machine.
pub const CHATGPT_VAULT_PRINCIPAL: &str = "local";

/// The ChatGPT sign-in as an encrypted token vault holds it (scope [`CHATGPT_VAULT_SCOPE`],
/// principal [`CHATGPT_VAULT_PRINCIPAL`]).
#[derive(Clone, Default)]
pub struct SealedChatGptSession {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: Option<u64>,
    pub account_id: Option<String>,
}

impl std::fmt::Debug for SealedChatGptSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedChatGptSession")
            .field("expires_at", &self.expires_at)
            .field("account_id", &self.account_id)
            .finish_non_exhaustive()
    }
}

/// An encrypted vault slot holding the ChatGPT sign-in (adam's `TokenVault`, adapted by the crates
/// that open it). Failures carry no detail, so no vault error text reaches a message.
pub trait ChatGptSessionVault: Send + Sync {
    fn get(&self) -> BoxFuture<'_, Result<Option<SealedChatGptSession>, ()>>;
    fn put<'a>(&'a self, session: &'a SealedChatGptSession) -> BoxFuture<'a, Result<(), ()>>;
}

fn vault_error() -> ModelAuthError {
    ModelAuthError::message(
        "Could not access the ChatGPT session in adam's credential vault. Retry from /login.",
    )
}

/// The ChatGPT session in adam's encrypted OAuth vault, where `/login` records it. The vault
/// persists the access token too (sealed), so the session id is derived from the refresh token: a
/// rotation by another process yields a new id and invalidates this process's cached access token,
/// as eve's session id does.
pub struct VaultChatGptSessionStorage {
    vault: Arc<dyn ChatGptSessionVault>,
}

impl VaultChatGptSessionStorage {
    pub fn new(vault: Arc<dyn ChatGptSessionVault>) -> Self {
        Self { vault }
    }
}

impl ChatGptSessionStorage for VaultChatGptSessionStorage {
    fn load(&self) -> BoxFuture<'_, ModelAuthResult<Option<StoredChatGptSession>>> {
        Box::pin(async move {
            let Some(sealed) = self.vault.get().await.map_err(|_| vault_error())? else {
                return Ok(None);
            };
            let Some(refresh_token) = sealed.refresh_token.filter(|token| !token.is_empty()) else {
                return Err(ModelAuthError::message(
                    "The ChatGPT session in adam's credential vault is invalid. Sign in again from /login to replace it.",
                ));
            };
            let access = Some(sealed.access_token.as_str()).filter(|token| !token.is_empty());
            let account_id = sealed
                .account_id
                .clone()
                .or_else(|| extract_codex_account_id_from_token(access));
            let account_label = extract_codex_account_label_from_token(access);
            let live = match (access, sealed.expires_at) {
                (Some(access), Some(expires_at)) => Some((access.to_string(), expires_at)),
                _ => None,
            };
            Ok(Some(StoredChatGptSession {
                session_id: token_sha256_hex(&refresh_token),
                refresh: ChatGptRefreshCredentials {
                    refresh_token,
                    account_id,
                    account_label,
                },
                live,
            }))
        })
    }

    fn save<'a>(
        &'a self,
        _session_id: &'a str,
        credentials: &'a ChatGptCredentials,
    ) -> BoxFuture<'a, ModelAuthResult<()>> {
        Box::pin(async move {
            let sealed = SealedChatGptSession {
                access_token: credentials.access_token.clone(),
                refresh_token: Some(credentials.refresh_token.clone()),
                expires_at: Some(credentials.expires_at),
                account_id: credentials.account_id.clone(),
            };
            self.vault.put(&sealed).await.map_err(|_| vault_error())
        })
    }
}

#[cfg(test)]
mod tests {
    //! Ports the rotation cases of `credential-store.scenario.test.ts` over the secret layout.

    use serde_json::json;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    use super::*;
    use crate::model_auth::store::MemoryModelSecretStore;

    fn store(server: &MockServer) -> (Arc<MemoryModelSecretStore>, SessionChatGptCredentialStore) {
        let memory = Arc::new(MemoryModelSecretStore::new());
        let secrets = Arc::new(ModelSecrets::new(memory.clone()));
        let store =
            SessionChatGptCredentialStore::new(Arc::new(SecretChatGptSessionStorage::new(secrets)))
                .with_token_url(format!("{}/oauth/token", server.uri()));
        (memory, store)
    }

    fn live(access: &str, refresh: &str, expires_at: u64) -> ChatGptCredentials {
        ChatGptCredentials {
            access_token: access.into(),
            refresh_token: refresh.into(),
            expires_at,
            account_id: Some("acct-1".into()),
            account_label: Some("alice@example.com".into()),
        }
    }

    #[tokio::test]
    async fn reports_signed_out_then_sign_in_required_when_forced() {
        let server = MockServer::start().await;
        let (_, store) = store(&server);
        assert!(matches!(
            store.resolve_token(false, 0).await,
            Err(ModelAuthError::ChatGptSignedOut(_))
        ));
        assert!(matches!(
            store.resolve_token(true, 0).await,
            Err(ModelAuthError::ChatGptSignInRequired)
        ));
    }

    #[tokio::test]
    async fn persists_only_the_refresh_session_and_reuses_the_live_token() {
        let server = MockServer::start().await;
        let (memory, store) = store(&server);
        store
            .replace(&live("access", "refresh", 10_000_000))
            .await
            .unwrap();
        let raw = memory.raw(CHATGPT_SECRET_NAME).unwrap();
        assert!(raw.contains("refresh") && !raw.contains("\"access\""));
        let token = store.resolve_token(false, 1_000).await.unwrap();
        assert_eq!(token.token, "access");
        assert_eq!(token.account_label.as_deref(), Some("alice@example.com"));
    }

    #[tokio::test]
    async fn refreshes_a_rejected_token_and_rotates_the_refresh_session() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(body_string_contains("refresh_token=refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({ "access_token": "fresh", "refresh_token": "rotated", "expires_in": 3600 }),
            ))
            .expect(1)
            .mount(&server)
            .await;
        let (memory, store) = store(&server);
        store
            .replace(&live("stale", "refresh", 10_000_000))
            .await
            .unwrap();
        let token = store.resolve_token(true, 1_000).await.unwrap();
        assert_eq!(token.token, "fresh");
        assert_eq!(token.account_id.as_deref(), Some("acct-1"));
        assert!(memory.raw(CHATGPT_SECRET_NAME).unwrap().contains("rotated"));
    }

    #[tokio::test]
    async fn requires_a_new_sign_in_when_the_refresh_is_revoked() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(json!({ "error": "invalid_grant" })),
            )
            .mount(&server)
            .await;
        let (memory, store) = store(&server);
        memory.insert(
            CHATGPT_SECRET_NAME,
            &json!({ "sessionId": "s", "refreshToken": "revoked" }).to_string(),
        );
        assert!(matches!(
            store.resolve_token(false, 1_000).await,
            Err(ModelAuthError::ChatGptSignInRequired)
        ));
    }

    /// Holds one `save` open until released, so a test can keep the credential lock taken.
    struct GatedStorage {
        inner: SecretChatGptSessionStorage,
        gate: Mutex<Option<(tokio::sync::oneshot::Sender<()>, Arc<tokio::sync::Notify>)>>,
        saves: std::sync::atomic::AtomicUsize,
    }

    impl GatedStorage {
        fn new(secrets: Arc<ModelSecrets>) -> Arc<Self> {
            Arc::new(Self {
                inner: SecretChatGptSessionStorage::new(secrets),
                gate: Mutex::new(None),
                saves: std::sync::atomic::AtomicUsize::new(0),
            })
        }
        /// Gates the next save; resolves the receiver once it is entered.
        fn gate_next_save(&self) -> (tokio::sync::oneshot::Receiver<()>, Arc<tokio::sync::Notify>) {
            let (entered, on_entered) = tokio::sync::oneshot::channel();
            let release = Arc::new(tokio::sync::Notify::new());
            *self.gate.lock() = Some((entered, release.clone()));
            (on_entered, release)
        }
    }

    impl ChatGptSessionStorage for GatedStorage {
        fn load(&self) -> BoxFuture<'_, ModelAuthResult<Option<StoredChatGptSession>>> {
            self.inner.load()
        }
        fn save<'a>(
            &'a self,
            session_id: &'a str,
            credentials: &'a ChatGptCredentials,
        ) -> BoxFuture<'a, ModelAuthResult<()>> {
            Box::pin(async move {
                self.saves.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let gate = self.gate.lock().take();
                if let Some((entered, release)) = gate {
                    let _ = entered.send(());
                    release.notified().await;
                }
                self.inner.save(session_id, credentials).await
            })
        }
    }

    struct Shared {
        _home: tempfile::TempDir,
        lock: PathBuf,
        memory: Arc<MemoryModelSecretStore>,
        storage: Arc<GatedStorage>,
    }

    fn shared() -> Shared {
        let home = tempfile::tempdir().unwrap();
        let memory = Arc::new(MemoryModelSecretStore::new());
        let storage = GatedStorage::new(Arc::new(ModelSecrets::new(memory.clone())));
        Shared {
            lock: chatgpt_lock_path(home.path()),
            _home: home,
            memory,
            storage,
        }
    }

    impl Shared {
        /// An independent store (its own in-process mutex and cache) over the shared session.
        fn store(&self, server: &MockServer) -> SessionChatGptCredentialStore {
            SessionChatGptCredentialStore::new(self.storage.clone())
                .with_token_url(format!("{}/oauth/token", server.uri()))
                .with_lock_path(&self.lock)
        }
        fn refresh_token(&self) -> String {
            let raw = self.memory.raw(CHATGPT_SECRET_NAME).unwrap();
            serde_json::from_str::<Value>(&raw).unwrap()["refreshToken"]
                .as_str()
                .unwrap()
                .to_string()
        }
        fn session_id(&self) -> String {
            let raw = self.memory.raw(CHATGPT_SECRET_NAME).unwrap();
            serde_json::from_str::<Value>(&raw).unwrap()["sessionId"]
                .as_str()
                .unwrap()
                .to_string()
        }
    }

    #[test]
    fn keeps_the_lock_in_the_adam_home_directory() {
        let home = std::path::Path::new("/home/alice");
        assert_eq!(
            chatgpt_lock_path(home),
            home.join(".adam/auth/chatgpt.json.lock")
        );
        let store = SessionChatGptCredentialStore::new(Arc::new(SecretChatGptSessionStorage::new(
            Arc::new(ModelSecrets::new(Arc::new(MemoryModelSecretStore::new()))),
        )));
        assert_eq!(store.lock_path(), None);
        let store = store.with_home_lock(Some(home));
        assert_eq!(
            store.lock_path(),
            Some(home.join(".adam/auth/chatgpt.json.lock").as_path())
        );
    }

    /// "resolves a cold-start refresh session and caches its access token"
    #[tokio::test]
    async fn resolves_a_cold_start_refresh_session_and_caches_its_access_token() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;
        let shared = shared();
        shared.memory.insert(
            CHATGPT_SECRET_NAME,
            &json!({ "sessionId": "session-1", "refreshToken": "refresh", "accountId": "acct-1" })
                .to_string(),
        );
        let store = shared.store(&server);
        let now = 1_800_000_000_000;
        let token = store.resolve_token(false, now).await.unwrap();
        assert_eq!(token.token, "new-access");
        assert_eq!(token.account_id.as_deref(), Some("acct-1"));
        assert_eq!(
            store.resolve_token(false, now).await.unwrap().token,
            "new-access"
        );
        assert_eq!(shared.refresh_token(), "new-refresh");
        assert!(
            !shared
                .memory
                .raw(CHATGPT_SECRET_NAME)
                .unwrap()
                .contains("new-access")
        );
        assert!(!shared.lock.exists());
    }

    /// "serializes independent stores and rereads the latest refresh token inside the lock" /
    /// "uses the latest refresh token after waiting for the credential lock"
    #[tokio::test]
    async fn uses_the_latest_refresh_token_after_waiting_for_the_credential_lock() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(body_string_contains("refresh_token=rotated-by-first"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;
        let shared = shared();
        let first = shared.store(&server);
        let second = shared.store(&server);
        first
            .replace(&live("access", "refresh", 2_000_000_000_000))
            .await
            .unwrap();

        let (entered, release) = shared.storage.gate_next_save();
        let rotated = live("access", "rotated-by-first", 2_000_000_000_000);
        let rotation = first.replace(&rotated);
        let resolution = second.resolve_token(true, 1_800_000_000_000);
        let driver = async {
            entered.await.unwrap();
            assert!(shared.lock.exists());
            // The second store waits on the shared lock, not its own in-process mutex.
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(
                shared
                    .storage
                    .saves
                    .load(std::sync::atomic::Ordering::SeqCst),
                2
            );
            release.notify_one();
        };
        let (rotation, resolution, ()) = tokio::join!(rotation, resolution, driver);
        rotation.unwrap();
        assert_eq!(resolution.unwrap().token, "new-access");
        assert_eq!(shared.refresh_token(), "new-refresh");
        assert!(!shared.lock.exists());
    }

    /// "keeps the prior session and releases the lock if refresh fails"
    #[tokio::test]
    async fn keeps_the_prior_session_and_releases_the_lock_if_refresh_fails() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503).set_body_string("secret"))
            .mount(&server)
            .await;
        let shared = shared();
        let store = shared.store(&server);
        store.replace(&live("stale", "refresh", 1)).await.unwrap();
        let saved = shared.memory.raw(CHATGPT_SECRET_NAME);
        let error = store.resolve_token(false, 1_000).await.unwrap_err();
        assert!(!error.to_string().contains("secret"));
        assert_eq!(shared.memory.raw(CHATGPT_SECRET_NAME), saved);
        assert!(!shared.lock.exists());
        // The lock is free for the next attempt.
        store
            .replace(&live("access", "refresh", 2_000_000_000_000))
            .await
            .unwrap();
    }

    /// "does not steal a pending native write's lock after the former two-minute stale threshold"
    #[tokio::test]
    async fn does_not_steal_a_pending_writes_lock_after_two_minutes() {
        let server = MockServer::start().await;
        let shared = shared();
        let first = shared.store(&server);
        let second = shared.store(&server);
        let (entered, release) = shared.storage.gate_next_save();
        let credentials = live("access", "refresh", 2_000_000_000_000);
        let first_update = first.replace(&credentials);
        let replacement = live("access", "refresh-rotated", 2_000_000_000_000);
        let second_update = async {
            entered_signal(&shared.lock).await;
            second.replace(&replacement).await
        };
        let driver = async {
            entered.await.unwrap();
            let old = std::time::SystemTime::now() - Duration::from_secs(121);
            std::fs::File::open(&shared.lock)
                .unwrap()
                .set_modified(old)
                .unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            // Still held: the second store never reached its write.
            assert_eq!(
                shared
                    .storage
                    .saves
                    .load(std::sync::atomic::Ordering::SeqCst),
                1
            );
            release.notify_one();
        };
        let (first_update, second_update, ()) = tokio::join!(first_update, second_update, driver);
        first_update.unwrap();
        second_update.unwrap();
        assert_eq!(shared.refresh_token(), "refresh-rotated");
        assert!(!shared.lock.exists());
    }

    /// Waits until the first writer holds the lock.
    async fn entered_signal(lock: &std::path::Path) {
        while !lock.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn gives_up_on_a_held_lock_with_a_fixed_message() {
        let server = MockServer::start().await;
        let shared = shared();
        std::fs::create_dir_all(&shared.lock).unwrap();
        let mut store = shared.store(&server);
        store.lock_wait = Duration::from_millis(250);
        let error = store
            .replace(&live("access-secret", "refresh-secret", 2_000_000_000_000))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), CHATGPT_LOCK_BUSY);
        assert!(shared.memory.raw(CHATGPT_SECRET_NAME).is_none());
    }

    #[tokio::test]
    async fn rejects_a_malformed_stored_session() {
        let server = MockServer::start().await;
        let (memory, store) = store(&server);
        memory.insert(CHATGPT_SECRET_NAME, "{\"sessionId\":1}");
        let error = store.read().await.unwrap_err();
        assert!(error.to_string().contains("invalid"));
    }

    /// "preserves warm access across rotation but invalidates it after a replacement login".
    /// adam's [`ChatGptCredentialStore::replace`] always mints a fresh session id (it is eve's
    /// `update(callback, {replace: true})`, the only public replace entry point), so unlike eve
    /// this ports as: a sign-in from `second` invalidates `first`'s warm access cache once the
    /// session id changes, leaving only the newly stored refresh token visible.
    #[tokio::test]
    async fn preserves_warm_access_across_rotation_but_invalidates_it_after_a_replacement_login() {
        let server = MockServer::start().await;
        let shared = shared();
        let first = shared.store(&server);
        let second = shared.store(&server);
        first
            .replace(&live("access", "refresh", 2_000_000_000_000))
            .await
            .unwrap();
        assert_eq!(
            first.resolve_token(false, 1_000).await.unwrap().token,
            "access"
        );
        let initial_id = shared.session_id();

        let rotated = live("second-access", "rotated", 2_000_000_000_000);
        second.replace(&rotated).await.unwrap();
        assert_ne!(shared.session_id(), initial_id);
        match first.read().await.unwrap() {
            Some(ChatGptStoredCredentials::Refresh(refresh)) => {
                assert_eq!(refresh.refresh_token, "rotated");
            }
            other => panic!("expected refresh-only credentials after rotation, got {other:?}"),
        }

        let replacement = live(
            "replacement-access",
            "replacement-refresh",
            2_000_000_000_000,
        );
        let rotated_id = shared.session_id();
        second.replace(&replacement).await.unwrap();
        assert_ne!(shared.session_id(), rotated_id);
        match first.read().await.unwrap() {
            Some(ChatGptStoredCredentials::Refresh(refresh)) => {
                assert_eq!(refresh.refresh_token, "replacement-refresh");
            }
            other => panic!("expected refresh-only credentials after replacement, got {other:?}"),
        }
    }

    /// "clears warm credentials when the OS entry is deleted"
    #[tokio::test]
    async fn clears_warm_credentials_when_the_os_entry_is_deleted() {
        let server = MockServer::start().await;
        let (memory, store) = store(&server);
        store
            .replace(&live("access", "refresh", 2_000_000_000_000))
            .await
            .unwrap();
        assert_eq!(
            store.resolve_token(false, 1_000).await.unwrap().token,
            "access"
        );
        let saved = memory.raw(CHATGPT_SECRET_NAME).unwrap();

        memory.remove(CHATGPT_SECRET_NAME);
        assert!(store.read().await.unwrap().is_none());

        memory.insert(CHATGPT_SECRET_NAME, &saved);
        match store.read().await.unwrap() {
            Some(ChatGptStoredCredentials::Refresh(refresh)) => {
                assert_eq!(refresh.refresh_token, "refresh");
            }
            other => panic!("expected refresh-only credentials, got {other:?}"),
        }
    }

    /// "rejects oversized UTF-8 refresh records before any native write"
    #[tokio::test]
    async fn rejects_oversized_utf8_refresh_records_before_any_native_write() {
        let server = MockServer::start().await;
        let shared = shared();
        let store = shared.store(&server);
        let oversized_refresh_token: String = "\u{e9}".repeat(1300);
        let credentials = live("access", &oversized_refresh_token, 2_000_000_000_000);
        let error = store.replace(&credentials).await.unwrap_err();
        assert!(error.to_string().contains("2,560-byte limit"));
        assert!(shared.memory.raw(CHATGPT_SECRET_NAME).is_none());
        assert!(!shared.lock.exists());
    }

    /// "refreshes an expiring owned token inside the credential lock"
    #[tokio::test]
    async fn refreshes_an_expiring_owned_token_inside_the_credential_lock() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(body_string_contains("refresh_token=refresh"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;
        let shared = shared();
        let store = shared.store(&server);
        let now = 1_800_000_000_000;
        store
            .replace(&live("stale-access", "refresh", now + 100))
            .await
            .unwrap();
        let token = store.resolve_token(false, now).await.unwrap();
        assert_eq!(token.token, "new-access");
        assert_eq!(shared.refresh_token(), "new-refresh");
    }

    struct FailThenRecover(std::sync::atomic::AtomicUsize);

    impl Respond for FailThenRecover {
        fn respond(&self, _request: &Request) -> ResponseTemplate {
            if self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                ResponseTemplate::new(503).set_body_string("secret")
            } else {
                ResponseTemplate::new(200).set_body_json(json!({
                    "access_token": "recovered-access",
                    "refresh_token": "recovered-refresh",
                    "expires_in": 3600
                }))
            }
        }
    }

    /// "preserves owned credentials across a temporary refresh failure and retry"
    #[tokio::test]
    async fn preserves_owned_credentials_across_a_temporary_refresh_failure_and_retry() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .respond_with(FailThenRecover(std::sync::atomic::AtomicUsize::new(0)))
            .expect(2)
            .mount(&server)
            .await;
        let shared = shared();
        let store = shared.store(&server);
        store.replace(&live("stale", "refresh", 1)).await.unwrap();
        let saved = shared.memory.raw(CHATGPT_SECRET_NAME);

        let error = store.resolve_token(false, 1_000).await.unwrap_err();
        assert!(error.to_string().contains("HTTP 503"));
        assert_eq!(shared.memory.raw(CHATGPT_SECRET_NAME), saved);

        let token = store.resolve_token(false, 1_000).await.unwrap();
        assert_eq!(token.token, "recovered-access");
        assert_eq!(shared.refresh_token(), "recovered-refresh");
    }
}
