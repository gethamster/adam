//! adam-owned ChatGPT credentials, used only when the `codex` binary is not installed
//! (`public/models/openai/chatgpt/credential-store.ts`).
//!
//! eve keeps `{sessionId, refreshToken, accountId, accountLabel}` in the OS secret store and the
//! access token only in memory. adam keeps the same refresh/rotation logic behind
//! [`ChatGptSessionStorage`]: [`SecretChatGptSessionStorage`] is eve's layout over a
//! `ModelSecrets` store, and `adam-setup` supplies the
//! storage over its encrypted OAuth vault (where adam's `/login` records the ChatGPT sign-in).

use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;

use adam_definitions::BoxFuture;
use parking_lot::Mutex;
use serde_json::{Value, json};

use super::oauth::{
    CHATGPT_LOGIN_HINT, ChatGptCredentials, ChatGptRefreshCredentials, ChatGptTokenRequest,
    request_chatgpt_tokens,
};
use super::token::{ChatGptToken, is_chatgpt_token_fresh};
use crate::model_auth::store::{MAX_MODEL_SECRET_BYTES, ModelSecrets};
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

/// eve's rotation-aware store over any [`ChatGptSessionStorage`] (`createChatGptCredentialStore`).
pub struct SessionChatGptCredentialStore {
    storage: Arc<dyn ChatGptSessionStorage>,
    token_url: Option<String>,
    cached: Mutex<Option<(String, ChatGptCredentials)>>,
    update: tokio::sync::Mutex<()>,
}

impl SessionChatGptCredentialStore {
    pub fn new(storage: Arc<dyn ChatGptSessionStorage>) -> Self {
        Self {
            storage,
            token_url: None,
            cached: Mutex::new(None),
            update: tokio::sync::Mutex::new(()),
        }
    }

    /// Points refreshes at another token endpoint (tests).
    pub fn with_token_url(mut self, url: impl Into<String>) -> Self {
        self.token_url = Some(url.into());
        self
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
                let _guard = self.update.lock().await;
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
            let _guard = self.update.lock().await;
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

#[cfg(test)]
mod tests {
    //! Ports the rotation cases of `credential-store.scenario.test.ts` over the secret layout.

    use serde_json::json;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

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

    #[tokio::test]
    async fn rejects_a_malformed_stored_session() {
        let server = MockServer::start().await;
        let (memory, store) = store(&server);
        memory.insert(CHATGPT_SECRET_NAME, "{\"sessionId\":1}");
        let error = store.read().await.unwrap_err();
        assert!(error.to_string().contains("invalid"));
    }
}
