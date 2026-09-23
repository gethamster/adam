//! Channel credentials held in the agent's encrypted vault.
//!
//! eve's managed channel setups (Discord, Teams, GitHub, Linq, Photon, Slack) hand the pasted or
//! provisioned credentials to a Vercel Connect connector, and the generated channel module reads
//! them back through `connect<Provider>Credentials("<uid>")`. adam has no connector service, so
//! `adam integration setup` stores the same credentials here, in the agent's own
//! [`TokenVault`] (`<app_root>/.adam/oauth.db`), and the generated module reads them through
//! `adam::channels::credential("<provider>")`.
//!
//! One provider's credentials are a flat map keyed by the **environment variable** each value
//! would otherwise come from (`DISCORD_BOT_TOKEN`, `LINQ_API_KEY`, ...). That keeps the runtime
//! fallback trivial: a key missing from the vault is read from the environment variable of the
//! same name. The map is sealed as the `access_token` of one [`StoredToken`] under scope
//! `channel:<provider>`, principal [`CHANNEL_CREDENTIAL_PRINCIPAL`].
//!
//! This module is the single definition of that layout, shared by the writer (`adam-setup`) and
//! the reader (the `adam` facade).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::error::OAuthError;
use crate::vault::{StoredToken, TokenVault, VaultKey};

/// The environment variable carrying the vault's encryption secret.
pub const OAUTH_SECRET_ENV: &str = "ADAM_OAUTH_SECRET";
/// The directory under the agent root that holds the vault.
pub const VAULT_DIR: &str = ".adam";
/// The vault database file inside [`VAULT_DIR`].
pub const VAULT_DB_FILE: &str = "oauth.db";
/// The generated vault secret inside [`VAULT_DIR`], used when [`OAUTH_SECRET_ENV`] is unset.
pub const VAULT_SECRET_FILE: &str = "oauth.secret";
/// The vault principal channel credentials are stored under: they belong to the app, not a user.
pub const CHANNEL_CREDENTIAL_PRINCIPAL: &str = "app";
/// The `token_type` marking a vault row as a channel credential bundle.
pub const CHANNEL_CREDENTIAL_TOKEN_TYPE: &str = "channel-credentials";

/// One provider's credentials, keyed by environment variable name.
pub type ChannelCredentials = BTreeMap<String, String>;

/// The vault scope a provider's credentials are stored under.
pub fn channel_credential_scope(provider: &str) -> String {
    format!("channel:{provider}")
}

/// Stores (replacing) `provider`'s credentials.
pub async fn put_channel_credentials(
    vault: &TokenVault,
    provider: &str,
    credentials: &ChannelCredentials,
    now_ms: u64,
) -> Result<(), OAuthError> {
    let encoded = serde_json::to_string(credentials)
        .map_err(|error| OAuthError::Vault(format!("encoding channel credentials: {error}")))?;
    let token = StoredToken {
        access_token: encoded,
        token_type: Some(CHANNEL_CREDENTIAL_TOKEN_TYPE.to_string()),
        ..StoredToken::default()
    };
    vault
        .put(
            &channel_credential_scope(provider),
            CHANNEL_CREDENTIAL_PRINCIPAL,
            &token,
            now_ms,
        )
        .await
}

/// Reads `provider`'s credentials; `None` when none were stored.
pub async fn get_channel_credentials(
    vault: &TokenVault,
    provider: &str,
) -> Result<Option<ChannelCredentials>, OAuthError> {
    let Some(token) = vault
        .get(
            &channel_credential_scope(provider),
            CHANNEL_CREDENTIAL_PRINCIPAL,
        )
        .await?
    else {
        return Ok(None);
    };
    serde_json::from_str(&token.access_token)
        .map(Some)
        .map_err(|_| OAuthError::Vault(format!("the stored {provider} credentials are not valid")))
}

/// Where an agent's vault lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppVaultLocation {
    pub dir: PathBuf,
    pub database: PathBuf,
    pub secret_file: PathBuf,
}

impl AppVaultLocation {
    pub fn new(app_root: &Path) -> Self {
        let dir = app_root.join(VAULT_DIR);
        Self {
            database: dir.join(VAULT_DB_FILE),
            secret_file: dir.join(VAULT_SECRET_FILE),
            dir,
        }
    }
}

fn non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Opens the agent's vault the way the deployed agent does (`adam::connections::open_oauth_store`):
/// the key comes from `secret` (the caller's [`OAUTH_SECRET_ENV`] value), else the persisted
/// [`VAULT_SECRET_FILE`].
///
/// With `create` the directory, database and a generated secret are created as needed. Without
/// it, a missing database or secret means there is no vault to read, and `Ok(None)` is returned
/// with nothing written.
pub async fn open_app_vault(
    app_root: &Path,
    secret: Option<&str>,
    create: bool,
) -> Result<Option<TokenVault>, OAuthError> {
    let location = AppVaultLocation::new(app_root);
    let io = |error: std::io::Error| OAuthError::Vault(error.to_string());
    let secret = match non_empty(secret) {
        Some(secret) => Some(secret),
        None => non_empty(
            std::fs::read_to_string(&location.secret_file)
                .ok()
                .as_deref(),
        ),
    };
    if !create && (secret.is_none() || !location.database.is_file()) {
        return Ok(None);
    }
    std::fs::create_dir_all(&location.dir).map_err(io)?;
    let secret = match secret {
        Some(secret) => secret,
        None => {
            let generated = crate::pkce::random_token(32);
            std::fs::write(&location.secret_file, &generated).map_err(io)?;
            generated
        }
    };
    let pool = crate::db::open_database(&location.database.to_string_lossy()).await?;
    Ok(Some(TokenVault::new(pool, VaultKey::derive(&secret))))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn vault() -> TokenVault {
        TokenVault::new(
            crate::db::open_in_memory().await.unwrap(),
            VaultKey::derive("s"),
        )
    }

    fn bundle(pairs: &[(&str, &str)]) -> ChannelCredentials {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn round_trips_a_providers_credentials_under_its_own_scope() {
        let vault = vault().await;
        let discord = bundle(&[("DISCORD_BOT_TOKEN", "bot"), ("DISCORD_PUBLIC_KEY", "pk")]);
        put_channel_credentials(&vault, "discord", &discord, 1)
            .await
            .unwrap();
        assert_eq!(
            get_channel_credentials(&vault, "discord").await.unwrap(),
            Some(discord)
        );
        assert_eq!(
            get_channel_credentials(&vault, "teams").await.unwrap(),
            None
        );
        let row = vault.get("channel:discord", "app").await.unwrap().unwrap();
        assert_eq!(row.token_type.as_deref(), Some("channel-credentials"));
    }

    #[tokio::test]
    async fn a_second_write_replaces_the_first() {
        let vault = vault().await;
        put_channel_credentials(&vault, "linq", &bundle(&[("LINQ_API_KEY", "a")]), 1)
            .await
            .unwrap();
        put_channel_credentials(&vault, "linq", &bundle(&[("LINQ_API_KEY", "b")]), 2)
            .await
            .unwrap();
        assert_eq!(
            get_channel_credentials(&vault, "linq").await.unwrap(),
            Some(bundle(&[("LINQ_API_KEY", "b")]))
        );
    }

    #[tokio::test]
    async fn reading_without_create_never_creates_a_vault() {
        let dir = tempfile_dir();
        assert!(open_app_vault(&dir, None, false).await.unwrap().is_none());
        assert!(!dir.join(VAULT_DIR).exists());
    }

    #[tokio::test]
    async fn a_created_vault_is_readable_with_its_persisted_secret() {
        let dir = tempfile_dir();
        let writer = open_app_vault(&dir, None, true).await.unwrap().unwrap();
        put_channel_credentials(&writer, "teams", &bundle(&[("MICROSOFT_APP_ID", "id")]), 1)
            .await
            .unwrap();
        let reader = open_app_vault(&dir, None, false).await.unwrap().unwrap();
        assert_eq!(
            get_channel_credentials(&reader, "teams").await.unwrap(),
            Some(bundle(&[("MICROSOFT_APP_ID", "id")]))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn tempfile_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "adam-oauth-channel-credentials-{}",
            crate::pkce::random_token(8)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
}
