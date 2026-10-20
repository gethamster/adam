//! adam's secure stores behind `adam_model::model_auth` (eve keeps these secrets in the OS secret
//! store under service `eve`; `internal/model-auth/store.ts`,
//! `public/models/openai/chatgpt/credential-store.ts`).
//!
//! - [`KeyringModelSecretStore`] maps eve's named model secrets onto the OS keychain entries
//!   `/login` already writes: `ai-gateway-key` is the project's gateway key
//!   ([`crate::credentials::KEYRING_SERVICE`] / [`crate::credentials::keyring_account`]); every
//!   other name (`openai-key`, `anthropic-key`, `vercel`, ...) is its own entry under that service,
//!   suffixed onto the same project account.
//! - [`TokenVaultChatGptSession`] adapts the encrypted OAuth vault (scope [`CHATGPT_VAULT_SCOPE`],
//!   where [`crate::flows::chatgpt_auth`] stores the ChatGPT session) to `adam_model`'s
//!   [`ChatGptSessionVault`] seam; [`vault_chatgpt_session_storage`] wraps it in the
//!   [`VaultChatGptSessionStorage`] the token broker's credential store reads.
//!
//! Neither ever puts a credential value in an error.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_definitions::BoxFuture;
pub use adam_model::model_auth::chatgpt::credential_store::VaultChatGptSessionStorage;
use adam_model::model_auth::chatgpt::credential_store::{
    CHATGPT_VAULT_PRINCIPAL, CHATGPT_VAULT_SCOPE, ChatGptSessionVault, SealedChatGptSession,
};
use adam_model::model_auth::store::ModelSecretStore;
use adam_model::model_auth::vercel_cli::CliKeyringReader;
use adam_oauth::vault::{StoredToken, TokenVault};

use crate::credentials::{CredentialKeyring, KEYRING_SERVICE, keyring_account};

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

/// The ChatGPT sign-in slot of adam's encrypted OAuth vault.
pub struct TokenVaultChatGptSession {
    vault: Arc<TokenVault>,
}

impl TokenVaultChatGptSession {
    pub fn new(vault: Arc<TokenVault>) -> Self {
        Self { vault }
    }
}

impl ChatGptSessionVault for TokenVaultChatGptSession {
    fn get(&self) -> BoxFuture<'_, Result<Option<SealedChatGptSession>, ()>> {
        Box::pin(async move {
            let token = self
                .vault
                .get(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL)
                .await
                .map_err(|_| ())?;
            Ok(token.map(|token| SealedChatGptSession {
                access_token: token.access_token,
                refresh_token: token.refresh_token,
                expires_at: token.expires_at,
                account_id: token.provider_subject,
            }))
        })
    }

    fn put<'a>(&'a self, session: &'a SealedChatGptSession) -> BoxFuture<'a, Result<(), ()>> {
        Box::pin(async move {
            let token = StoredToken {
                authorization_server: None,
                access_token: session.access_token.clone(),
                refresh_token: session.refresh_token.clone(),
                expires_at: session.expires_at,
                scope: None,
                provider_subject: session.account_id.clone(),
                token_type: Some("Bearer".to_string()),
            };
            self.vault
                .put(
                    CHATGPT_VAULT_SCOPE,
                    CHATGPT_VAULT_PRINCIPAL,
                    &token,
                    adam_model::model_auth::vercel::now_ms(),
                )
                .await
                .map_err(|_| ())
        })
    }
}

/// The ChatGPT session storage over `vault`, where `/login` records the sign-in.
pub fn vault_chatgpt_session_storage(vault: Arc<TokenVault>) -> VaultChatGptSessionStorage {
    VaultChatGptSessionStorage::new(Arc::new(TokenVaultChatGptSession::new(vault)))
}

#[cfg(test)]
mod tests {
    use adam_model::model_auth::ModelAuthError;
    use adam_model::model_auth::chatgpt::credential_store::{
        ChatGptCredentialStore, SessionChatGptCredentialStore,
    };
    use adam_model::model_auth::store::ModelSecrets;
    use adam_model::model_auth::vercel::now_ms;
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
            SessionChatGptCredentialStore::new(Arc::new(vault_chatgpt_session_storage(vault)));
        let token = store.resolve_token(false, now_ms()).await.unwrap();
        assert_eq!(token.token, access);
        assert_eq!(token.account_id.as_deref(), Some("acct-1"));
        assert_eq!(token.account_label.as_deref(), Some("alice@example.com"));
    }

    #[tokio::test]
    async fn reports_signed_out_without_a_vaulted_session() {
        let store = SessionChatGptCredentialStore::new(Arc::new(vault_chatgpt_session_storage(
            vault().await,
        )));
        assert!(matches!(
            store.resolve_token(false, now_ms()).await,
            Err(ModelAuthError::ChatGptSignedOut(_))
        ));
    }
}
