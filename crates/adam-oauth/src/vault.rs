//! The encrypted SQLite token vault, keyed by session principal.
//!
//! Tokens are sealed with XChaCha20-Poly1305 under a key derived from an injected secret, so a
//! stolen database file is useless without the deployment's secret. The plaintext never touches
//! the durable workflow payload: connections read through the per-step cache in
//! `adam-connections`, and this vault is the only cross-step store.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chacha20poly1305::aead::{Aead, KeyInit, OsRng, rand_core::RngCore};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::db::OAuthPool;
use crate::error::OAuthError;
use crate::registration::RegisteredClient;

#[path = "vault_generation.rs"]
mod generation;

/// The authorization server that issued a stored OAuth grant. This binding is app-owned
/// credential provenance, independent of a later MCP resource's discovery metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationServerBinding {
    pub issuer: String,
    pub token_endpoint: String,
}

/// One stored credential.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredToken {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_server: Option<AuthorizationServerBinding>,
    pub access_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    /// Absolute expiry in milliseconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_type: Option<String>,
}

impl StoredToken {
    /// Whether the access token is expired at `now_ms`, with a skew allowance.
    pub fn is_expired(&self, now_ms: u64, skew_ms: u64) -> bool {
        self.expires_at
            .is_some_and(|expires_at| expires_at.saturating_sub(skew_ms) <= now_ms)
    }
}

/// The AEAD key for the vault, derived from the deployment secret.
#[derive(Clone)]
pub struct VaultKey([u8; 32]);

impl std::fmt::Debug for VaultKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VaultKey(<redacted>)")
    }
}

impl VaultKey {
    /// Derives the key as `SHA-256("adam.oauth.vault.v1" || secret)`.
    pub fn derive(secret: &str) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"adam.oauth.vault.v1");
        hasher.update(secret.as_bytes());
        Self(hasher.finalize().into())
    }

    fn cipher(&self) -> XChaCha20Poly1305 {
        XChaCha20Poly1305::new((&self.0).into())
    }

    /// Seals `value` as `(nonce, ciphertext)`.
    pub fn seal<T: Serialize>(&self, value: &T) -> Result<(Vec<u8>, Vec<u8>), OAuthError> {
        let plaintext =
            serde_json::to_vec(value).map_err(|error| OAuthError::Vault(error.to_string()))?;
        let mut nonce_bytes = [0u8; 24];
        OsRng.fill_bytes(&mut nonce_bytes);
        let nonce = XNonce::from_slice(&nonce_bytes);
        let ciphertext = self
            .cipher()
            .encrypt(nonce, plaintext.as_ref())
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok((nonce_bytes.to_vec(), ciphertext))
    }

    /// Opens a sealed value.
    pub fn open<T: for<'de> Deserialize<'de>>(
        &self,
        nonce: &[u8],
        ciphertext: &[u8],
    ) -> Result<T, OAuthError> {
        if nonce.len() != 24 {
            return Err(OAuthError::Vault("malformed nonce".into()));
        }
        let plaintext = self
            .cipher()
            .decrypt(XNonce::from_slice(nonce), ciphertext)
            .map_err(|_| OAuthError::Vault("the vault key does not open this record".into()))?;
        serde_json::from_slice(&plaintext).map_err(|error| OAuthError::Vault(error.to_string()))
    }

    /// A stable, non-secret fingerprint of the key, for diagnostics.
    pub fn fingerprint(&self) -> String {
        URL_SAFE_NO_PAD.encode(&Sha256::digest(self.0)[..8])
    }
}

/// The encrypted token store.
pub struct TokenVault {
    pool: OAuthPool,
    key: VaultKey,
    /// Set when a host keeps the vault (ADR 0008); every operation is forwarded there.
    remote: Option<std::sync::Arc<crate::remote::RemoteStore>>,
}

impl TokenVault {
    pub fn new(pool: OAuthPool, key: VaultKey) -> Self {
        Self {
            pool,
            key,
            remote: None,
        }
    }

    /// A vault kept by a host. Nothing is persisted locally: the private in-memory pool and
    /// throwaway key exist only so [`TokenVault::pool`] keeps its signature, and are never used.
    pub async fn remote(
        store: std::sync::Arc<crate::remote::RemoteStore>,
    ) -> Result<Self, OAuthError> {
        let throwaway = format!(
            "{:?}{:?}",
            std::time::SystemTime::now(),
            std::thread::current().id()
        );
        Ok(Self {
            pool: crate::db::open_in_memory().await?,
            key: VaultKey::derive(&throwaway),
            remote: Some(store),
        })
    }

    /// Whether operations are forwarded to a host.
    pub fn is_remote(&self) -> bool {
        self.remote.is_some()
    }

    pub fn pool(&self) -> &OAuthPool {
        &self.pool
    }

    /// Reads the credential for `(scope, principal_key)`.
    pub async fn get(
        &self,
        scope: &str,
        principal_key: &str,
    ) -> Result<Option<StoredToken>, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call(
                    "vault.get",
                    serde_json::json!({"scope":scope,"principal":principal_key}),
                )
                .await;
        }
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT nonce, ciphertext FROM oauth_tokens WHERE scope = ? AND principal_key = ?",
        )
        .bind(scope)
        .bind(principal_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        row.map(|(nonce, ciphertext)| self.key.open(&nonce, &ciphertext))
            .transpose()
    }

    /// Writes (or replaces) the credential for `(scope, principal_key)`.
    pub async fn put(
        &self,
        scope: &str,
        principal_key: &str,
        token: &StoredToken,
        now_ms: u64,
    ) -> Result<(), OAuthError> {
        if let Some(remote) = &self.remote {
            return remote.call("vault.put", serde_json::json!({"scope":scope,"principal":principal_key,"token":token,"now":now_ms})).await;
        }
        let (nonce, ciphertext) = self.key.seal(token)?;
        sqlx::query(
            "INSERT INTO oauth_tokens (scope, principal_key, nonce, ciphertext, expires_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (scope, principal_key) DO UPDATE SET
               nonce = excluded.nonce,
               ciphertext = excluded.ciphertext,
               expires_at = excluded.expires_at,
               updated_at = excluded.updated_at",
        )
        .bind(scope)
        .bind(principal_key)
        .bind(nonce)
        .bind(ciphertext)
        .bind(token.expires_at.map(|value| value as i64))
        .bind(now_ms as i64)
        .execute(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(())
    }

    /// Expires a rejected access token without destroying its refresh grant. The encrypted
    /// row identity is compared in SQL so a concurrent refresh cannot be overwritten.
    pub async fn invalidate_access_token(
        &self,
        scope: &str,
        principal_key: &str,
        rejected: &str,
        now_ms: u64,
    ) -> Result<bool, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote.call("vault.invalidate", serde_json::json!({"scope":scope,"principal":principal_key,"rejected":rejected,"now":now_ms})).await;
        }
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT nonce, ciphertext FROM oauth_tokens WHERE scope = ? AND principal_key = ?",
        )
        .bind(scope)
        .bind(principal_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        let Some((old_nonce, old_ciphertext)) = row else {
            return Ok(false);
        };
        let current: StoredToken = self.key.open(&old_nonce, &old_ciphertext)?;
        if current.access_token != rejected {
            return Ok(false);
        }
        let expired = StoredToken {
            expires_at: Some(0),
            ..current
        };
        let (nonce, ciphertext) = self.key.seal(&expired)?;
        let result = sqlx::query(
            "UPDATE oauth_tokens SET nonce = ?, ciphertext = ?, expires_at = 0, updated_at = ?
             WHERE scope = ? AND principal_key = ? AND nonce = ? AND ciphertext = ?",
        )
        .bind(nonce)
        .bind(ciphertext)
        .bind(now_ms as i64)
        .bind(scope)
        .bind(principal_key)
        .bind(old_nonce)
        .bind(old_ciphertext)
        .execute(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(result.rows_affected() > 0)
    }

    /// Drops the credential for `(scope, principal_key)`.
    pub async fn delete(&self, scope: &str, principal_key: &str) -> Result<bool, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call(
                    "vault.delete",
                    serde_json::json!({"scope":scope,"principal":principal_key}),
                )
                .await;
        }
        let result = sqlx::query("DELETE FROM oauth_tokens WHERE scope = ? AND principal_key = ?")
            .bind(scope)
            .bind(principal_key)
            .execute(&self.pool)
            .await
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(result.rows_affected() > 0)
    }

    /// Reads a cached dynamically-registered client.
    pub async fn get_client(
        &self,
        issuer: &str,
        redirect_uri: &str,
    ) -> Result<Option<RegisteredClient>, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call(
                    "vault.get_client",
                    serde_json::json!({"issuer":issuer,"redirect":redirect_uri}),
                )
                .await;
        }
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT nonce, ciphertext FROM oauth_clients WHERE issuer = ? AND redirect_uri = ?",
        )
        .bind(issuer)
        .bind(redirect_uri)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        row.map(|(nonce, ciphertext)| self.key.open(&nonce, &ciphertext))
            .transpose()
    }

    /// Caches a dynamically-registered client.
    pub async fn put_client(
        &self,
        issuer: &str,
        redirect_uri: &str,
        client: &RegisteredClient,
        now_ms: u64,
    ) -> Result<(), OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call(
                    "vault.put_client",
                    serde_json::json!({"issuer":issuer,"redirect":redirect_uri,"client":client,"now":now_ms}),
                )
                .await;
        }
        let (nonce, ciphertext) = self.key.seal(client)?;
        sqlx::query(
            "INSERT INTO oauth_clients (issuer, redirect_uri, nonce, ciphertext, updated_at)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT (issuer, redirect_uri) DO UPDATE SET
               nonce = excluded.nonce,
               ciphertext = excluded.ciphertext,
               updated_at = excluded.updated_at",
        )
        .bind(issuer)
        .bind(redirect_uri)
        .bind(nonce)
        .bind(ciphertext)
        .bind(now_ms as i64)
        .execute(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::db::open_in_memory;

    use super::*;

    fn token(access: &str, expires_at: Option<u64>) -> StoredToken {
        StoredToken {
            authorization_server: None,
            access_token: access.into(),
            refresh_token: Some("refresh".into()),
            expires_at,
            scope: Some("read".into()),
            provider_subject: Some("user-1".into()),
            token_type: Some("Bearer".into()),
        }
    }

    async fn vault(secret: &str) -> TokenVault {
        TokenVault::new(
            open_in_memory().await.expect("a database"),
            VaultKey::derive(secret),
        )
    }

    #[tokio::test]
    async fn rejection_expires_only_the_matching_access_token_and_preserves_refresh() {
        let vault = TokenVault::new(open_in_memory().await.unwrap(), VaultKey::derive("test"));
        vault
            .put("scope", "user", &token("old", None), 1)
            .await
            .unwrap();
        assert!(
            !vault
                .invalidate_access_token("scope", "user", "different", 2)
                .await
                .unwrap()
        );
        assert_eq!(
            vault.get("scope", "user").await.unwrap().unwrap(),
            token("old", None)
        );
        assert!(
            vault
                .invalidate_access_token("scope", "user", "old", 2)
                .await
                .unwrap()
        );
        let expired = vault.get("scope", "user").await.unwrap().unwrap();
        assert!(expired.is_expired(2, 0));
        assert_eq!(expired.refresh_token.as_deref(), Some("refresh"));
        vault
            .put("scope", "user", &token("new", None), 3)
            .await
            .unwrap();
        assert!(
            !vault
                .invalidate_access_token("scope", "user", "old", 4)
                .await
                .unwrap()
        );
        assert_eq!(
            vault.get("scope", "user").await.unwrap().unwrap(),
            token("new", None)
        );
    }

    #[test]
    fn legacy_token_json_remains_readable_without_inventing_an_issuer_binding() {
        let legacy = serde_json::json!({ "accessToken": "legacy" });
        let token: StoredToken = serde_json::from_value(legacy.clone()).unwrap();
        assert!(token.authorization_server.is_none());
        assert_eq!(serde_json::to_value(token).unwrap(), legacy);
    }

    #[test]
    fn derives_a_stable_key_from_the_secret() {
        assert_eq!(
            VaultKey::derive("s3cret").fingerprint(),
            VaultKey::derive("s3cret").fingerprint()
        );
        assert_ne!(
            VaultKey::derive("s3cret").fingerprint(),
            VaultKey::derive("other").fingerprint()
        );
    }

    #[test]
    fn never_prints_the_key() {
        assert_eq!(
            format!("{:?}", VaultKey::derive("s3cret")),
            "VaultKey(<redacted>)"
        );
    }

    #[test]
    fn seals_and_opens_a_round_trip() {
        let key = VaultKey::derive("s3cret");
        let (nonce, ciphertext) = key.seal(&token("at", Some(10))).expect("sealed");
        assert_eq!(nonce.len(), 24);
        assert_eq!(
            key.open::<StoredToken>(&nonce, &ciphertext)
                .expect("opened"),
            token("at", Some(10))
        );
    }

    #[test]
    fn the_ciphertext_never_contains_the_plaintext() {
        let key = VaultKey::derive("s3cret");
        let (_nonce, ciphertext) = key
            .seal(&token("super-secret-token", None))
            .expect("sealed");
        assert!(
            !String::from_utf8_lossy(&ciphertext).contains("super-secret-token"),
            "the access token leaked into the ciphertext"
        );
    }

    #[test]
    fn refuses_to_open_with_the_wrong_key() {
        let (nonce, ciphertext) = VaultKey::derive("a")
            .seal(&token("at", None))
            .expect("sealed");
        let error = VaultKey::derive("b")
            .open::<StoredToken>(&nonce, &ciphertext)
            .expect_err("rejected");
        assert!(
            error.to_string().contains("does not open this record"),
            "{error}"
        );
    }

    #[test]
    fn rejects_a_malformed_nonce() {
        let error = VaultKey::derive("a")
            .open::<StoredToken>(&[0u8; 3], &[0u8; 8])
            .expect_err("rejected");
        assert!(error.to_string().contains("malformed nonce"), "{error}");
    }

    #[test]
    fn reports_expiry_with_a_skew_allowance() {
        let expiring = token("at", Some(10_000));
        assert!(!expiring.is_expired(8_000, 1_000));
        assert!(expiring.is_expired(9_000, 1_000));
        assert!(!token("at", None).is_expired(u64::MAX, 0));
    }

    #[tokio::test]
    async fn stores_and_reads_a_token_per_principal() {
        let vault = vault("s3cret").await;
        vault
            .put("linear", "app", &token("app-token", None), 0)
            .await
            .expect("stored");
        vault
            .put(
                "linear",
                "[\"user\",null,\"u1\"]",
                &token("user-token", None),
                0,
            )
            .await
            .expect("stored");

        assert_eq!(
            vault
                .get("linear", "app")
                .await
                .expect("read")
                .map(|t| t.access_token),
            Some("app-token".to_string())
        );
        assert_eq!(
            vault
                .get("linear", "[\"user\",null,\"u1\"]")
                .await
                .expect("read")
                .map(|t| t.access_token),
            Some("user-token".to_string())
        );
        assert_eq!(vault.get("notion", "app").await.expect("read"), None);
    }

    #[tokio::test]
    async fn replaces_an_existing_token() {
        let vault = vault("s3cret").await;
        vault
            .put("linear", "app", &token("first", None), 0)
            .await
            .expect("stored");
        vault
            .put("linear", "app", &token("second", None), 1)
            .await
            .expect("stored");
        assert_eq!(
            vault
                .get("linear", "app")
                .await
                .expect("read")
                .map(|t| t.access_token),
            Some("second".to_string())
        );
    }

    #[tokio::test]
    async fn deletes_only_the_named_principal() {
        let vault = vault("s3cret").await;
        vault
            .put("linear", "app", &token("app", None), 0)
            .await
            .expect("stored");
        vault
            .put("linear", "user", &token("user", None), 0)
            .await
            .expect("stored");
        assert!(vault.delete("linear", "app").await.expect("deleted"));
        assert!(!vault.delete("linear", "app").await.expect("deleted"));
        assert!(vault.get("linear", "user").await.expect("read").is_some());
    }

    #[tokio::test]
    async fn rows_are_unreadable_with_a_different_secret() {
        let pool = open_in_memory().await.expect("a database");
        let writer = TokenVault::new(pool.clone(), VaultKey::derive("a"));
        writer
            .put("linear", "app", &token("at", None), 0)
            .await
            .expect("stored");
        let reader = TokenVault::new(pool, VaultKey::derive("b"));
        assert!(reader.get("linear", "app").await.is_err());
    }

    #[tokio::test]
    async fn caches_a_registered_client() {
        let vault = vault("s3cret").await;
        let client = RegisteredClient {
            client_id: "client-1".into(),
            client_secret: Some("shh".into()),
            ..Default::default()
        };
        assert_eq!(
            vault
                .get_client("https://idp.example", "https://a/cb")
                .await
                .expect("read"),
            None
        );
        vault
            .put_client("https://idp.example", "https://a/cb", &client, 0)
            .await
            .expect("stored");
        assert_eq!(
            vault
                .get_client("https://idp.example", "https://a/cb")
                .await
                .expect("read"),
            Some(client)
        );
    }
}
