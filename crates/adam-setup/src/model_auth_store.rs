//! adam's secure stores behind `adam_model::model_auth` (eve keeps these secrets in the OS secret
//! store under service `eve`; `internal/model-auth/store.ts`,
//! `public/models/openai/chatgpt/credential-store.ts`).
//!
//! - [`KeyringModelSecretStore`] maps eve's named model secrets onto the OS keychain entries
//!   `/login` already writes: `ai-gateway-key` is the project's gateway key
//!   ([`crate::credentials::KEYRING_SERVICE`] / [`crate::credentials::keyring_account`]); every
//!   other name (`openai-key`, `anthropic-key`, `vercel`, ...) is its own entry under that service,
//!   suffixed onto the same project account.
//! - [`VaultChatGptSessionStorage`] reads and writes the ChatGPT session where
//!   [`crate::flows::chatgpt_auth`] stores it: the encrypted OAuth vault, scope
//!   [`CHATGPT_VAULT_SCOPE`].
//!
//! Neither ever puts a credential value in an error.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_model::model_auth::chatgpt::auth::{
    extract_codex_account_id_from_token, extract_codex_account_label_from_token,
};
use adam_model::model_auth::chatgpt::credential_store::{
    ChatGptSessionStorage, StoredChatGptSession,
};
use adam_model::model_auth::chatgpt::oauth::{ChatGptCredentials, ChatGptRefreshCredentials};
use adam_model::model_auth::store::ModelSecretStore;
use adam_model::model_auth::vercel_cli::CliKeyringReader;
use adam_model::model_auth::{ModelAuthError, ModelAuthResult, token_sha256_hex};
use adam_oauth::vault::{StoredToken, TokenVault};

use crate::credentials::{CredentialKeyring, KEYRING_SERVICE, keyring_account};
use crate::flows::chatgpt_auth::{CHATGPT_VAULT_PRINCIPAL, CHATGPT_VAULT_SCOPE};

/// The keychain account a named model secret is stored under for `project_root`.
pub fn model_secret_account(project_root: &Path, name: &str) -> String {
    let account = keyring_account(project_root);
    if name == "ai-gateway-key" {
        account
    } else {
        format!("{account}#{name}")
    }
}

/// eve's named model secrets over the OS keychain.
pub struct KeyringModelSecretStore {
    keyring: Arc<dyn CredentialKeyring>,
    project_root: PathBuf,
}

impl KeyringModelSecretStore {
    pub fn new(keyring: Arc<dyn CredentialKeyring>, project_root: impl Into<PathBuf>) -> Self {
        Self {
            keyring,
            project_root: project_root.into(),
        }
    }
}

impl ModelSecretStore for KeyringModelSecretStore {
    fn get(&self, name: &str) -> BoxFuture<'_, Result<Option<String>, ()>> {
        let keyring = self.keyring.clone();
        let account = model_secret_account(&self.project_root, name);
        Box::pin(async move {
            // Keychain access can wait on an OS prompt; keep it off the async workers.
            tokio::task::spawn_blocking(move || {
                keyring
                    .get_password(KEYRING_SERVICE, &account)
                    .map_err(|_| ())
            })
            .await
            .map_err(|_| ())?
        })
    }

    fn set(&self, name: &str, value: &str) -> BoxFuture<'_, Result<(), ()>> {
        let keyring = self.keyring.clone();
        let account = model_secret_account(&self.project_root, name);
        let value = value.to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                keyring
                    .set_password(KEYRING_SERVICE, &account, &value)
                    .map_err(|_| ())
            })
            .await
            .map_err(|_| ())?
        })
    }
}

/// Reads the Vercel CLI's own keychain entries (read-only).
pub fn vercel_cli_keyring_reader(keyring: Arc<dyn CredentialKeyring>) -> CliKeyringReader {
    Arc::new(move |service, account| keyring.get_password(service, account).map_err(|_| ()))
}

fn vault_error() -> ModelAuthError {
    ModelAuthError::message(
        "Could not access the ChatGPT session in adam's credential vault. Retry from /login.",
    )
}

/// The ChatGPT session in the encrypted OAuth vault. The vault persists the access token too
/// (sealed), so the session id is derived from the refresh token: a rotation by another process
/// yields a new id and invalidates this process's cached access token, as eve's session id does.
pub struct VaultChatGptSessionStorage {
    vault: Arc<TokenVault>,
}

impl VaultChatGptSessionStorage {
    pub fn new(vault: Arc<TokenVault>) -> Self {
        Self { vault }
    }
}

fn now_ms() -> u64 {
    adam_model::model_auth::vercel::now_ms()
}

impl ChatGptSessionStorage for VaultChatGptSessionStorage {
    fn load(&self) -> BoxFuture<'_, ModelAuthResult<Option<StoredChatGptSession>>> {
        Box::pin(async move {
            let Some(token) = self
                .vault
                .get(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL)
                .await
                .map_err(|_| vault_error())?
            else {
                return Ok(None);
            };
            let Some(refresh_token) = token.refresh_token.filter(|token| !token.is_empty()) else {
                return Err(ModelAuthError::message(
                    "The ChatGPT session in adam's credential vault is invalid. Sign in again from /login to replace it.",
                ));
            };
            let access = Some(token.access_token.as_str()).filter(|token| !token.is_empty());
            let account_id = token
                .provider_subject
                .clone()
                .or_else(|| extract_codex_account_id_from_token(access));
            let account_label = extract_codex_account_label_from_token(access);
            let live = match (access, token.expires_at) {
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
            let token = StoredToken {
                access_token: credentials.access_token.clone(),
                refresh_token: Some(credentials.refresh_token.clone()),
                expires_at: Some(credentials.expires_at),
                scope: None,
                provider_subject: credentials.account_id.clone(),
                token_type: Some("Bearer".to_string()),
            };
            self.vault
                .put(
                    CHATGPT_VAULT_SCOPE,
                    CHATGPT_VAULT_PRINCIPAL,
                    &token,
                    now_ms(),
                )
                .await
                .map_err(|_| vault_error())
        })
    }
}

#[cfg(test)]
mod tests {
    use adam_model::model_auth::chatgpt::credential_store::{
        ChatGptCredentialStore, SessionChatGptCredentialStore,
    };
    use adam_model::model_auth::store::ModelSecrets;
    use adam_oauth::vault::VaultKey;

    use super::*;
    use crate::credentials::FakeKeyring;

    #[tokio::test]
    async fn maps_the_gateway_key_onto_the_login_keychain_entry() {
        let keyring = Arc::new(FakeKeyring::new());
        let root = std::env::temp_dir();
        crate::credentials::write_gateway_api_key_to_keyring(keyring.as_ref(), &root, "gw-key")
            .unwrap();
        let secrets = ModelSecrets::new(Arc::new(KeyringModelSecretStore::new(
            keyring.clone(),
            &root,
        )));
        assert_eq!(
            secrets.read_model_secret("ai-gateway-key").await.unwrap(),
            Some("gw-key".to_string())
        );
        secrets
            .write_model_secret("openai-key", "sk-openai")
            .await
            .unwrap();
        assert_eq!(
            keyring
                .get_password(KEYRING_SERVICE, &model_secret_account(&root, "openai-key"))
                .unwrap()
                .as_deref(),
            Some("sk-openai")
        );
        assert_eq!(
            crate::credentials::read_gateway_api_key_from_keyring(keyring.as_ref(), &root)
                .unwrap()
                .as_deref(),
            Some("gw-key")
        );
    }

    async fn vault() -> Arc<TokenVault> {
        let pool = adam_oauth::db::open_in_memory().await.unwrap();
        Arc::new(TokenVault::new(pool, VaultKey::derive("test-secret")))
    }

    #[tokio::test]
    async fn resolves_the_vaulted_chatgpt_sign_in() {
        let vault = vault().await;
        let access = adam_model::model_auth::chatgpt::auth::create_unsigned_jwt(
            &serde_json::json!({ "email": "alice@example.com", "chatgpt_account_id": "acct-1" }),
        );
        vault
            .put(
                CHATGPT_VAULT_SCOPE,
                CHATGPT_VAULT_PRINCIPAL,
                &StoredToken {
                    access_token: access.clone(),
                    refresh_token: Some("refresh".into()),
                    expires_at: Some(now_ms() + 3_600_000),
                    ..StoredToken::default()
                },
                now_ms(),
            )
            .await
            .unwrap();
        let store =
            SessionChatGptCredentialStore::new(Arc::new(VaultChatGptSessionStorage::new(vault)));
        let token = store.resolve_token(false, now_ms()).await.unwrap();
        assert_eq!(token.token, access);
        assert_eq!(token.account_id.as_deref(), Some("acct-1"));
        assert_eq!(token.account_label.as_deref(), Some("alice@example.com"));
    }

    #[tokio::test]
    async fn reports_signed_out_without_a_vaulted_session() {
        let store = SessionChatGptCredentialStore::new(Arc::new(VaultChatGptSessionStorage::new(
            vault().await,
        )));
        assert!(matches!(
            store.resolve_token(false, now_ms()).await,
            Err(ModelAuthError::ChatGptSignedOut(_))
        ));
    }
}
