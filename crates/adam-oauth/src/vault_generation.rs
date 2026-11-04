//! Conditional credential-generation writes without replacing another broker's grant.
use super::*;

impl StoredToken {
    pub(crate) fn same_generation(&self, other: &Self) -> bool {
        self.access_token == other.access_token
            && self.refresh_token == other.refresh_token
            && self.authorization_server == other.authorization_server
    }
}

impl TokenVault {
    /// Saves a refresh response only while the attempted token/binding identity remains
    /// current. A missing row is never recreated, and a post-read rewrite defeats the CAS.
    pub(crate) async fn save_refreshed_generation(
        &self,
        scope: &str,
        principal: &str,
        attempted: &StoredToken,
        replacement: &StoredToken,
        now_ms: u64,
    ) -> Result<bool, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote.call("vault.save_refreshed_generation", serde_json::json!({"scope":scope,"principal":principal,"attempted":attempted,"replacement":replacement,"now":now_ms})).await;
        }
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT nonce, ciphertext FROM oauth_tokens WHERE scope = ? AND principal_key = ?",
        )
        .bind(scope)
        .bind(principal)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        let Some((nonce, ciphertext)) = row else {
            return Ok(false);
        };
        let current: StoredToken = self.key.open(&nonce, &ciphertext)?;
        if !current.same_generation(attempted) {
            return Ok(false);
        }
        self.replace_generation(scope, principal, &nonce, &ciphertext, replacement, now_ms)
            .await
    }

    /// Removes only the attempted generation's credential material. Both plaintext identity
    /// and encrypted row identity are checked. Replacements with different token/binding
    /// identity survive; re-encryption/expiry changes alone remain the rejected generation.
    pub(crate) async fn retire_generation(
        &self,
        scope: &str,
        principal: &str,
        attempted: &StoredToken,
        retained_binding: Option<&AuthorizationServerBinding>,
        now_ms: u64,
    ) -> Result<bool, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote.call("vault.retire_generation", serde_json::json!({"scope":scope,"principal":principal,"attempted":attempted,"retained_binding":retained_binding,"now":now_ms})).await;
        }
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT nonce, ciphertext FROM oauth_tokens WHERE scope = ? AND principal_key = ?",
        )
        .bind(scope)
        .bind(principal)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        let Some((nonce, ciphertext)) = row else {
            return Ok(false);
        };
        let current: StoredToken = self.key.open(&nonce, &ciphertext)?;
        if !current.same_generation(attempted) {
            return Ok(false);
        }
        // Same existing JSON shape, with no usable access/refresh token. Existing readers
        // already treat expires_at=0 + no refresh token as requiring authorization.
        let retired = StoredToken {
            access_token: String::new(),
            refresh_token: None,
            expires_at: Some(0),
            authorization_server: retained_binding.cloned(),
            ..current
        };
        self.replace_generation(scope, principal, &nonce, &ciphertext, &retired, now_ms)
            .await
    }

    async fn replace_generation(
        &self,
        scope: &str,
        principal: &str,
        old_nonce: &[u8],
        old_ciphertext: &[u8],
        replacement: &StoredToken,
        now_ms: u64,
    ) -> Result<bool, OAuthError> {
        let (nonce, ciphertext) = self.key.seal(replacement)?;
        let result = sqlx::query(
            "UPDATE oauth_tokens SET nonce = ?, ciphertext = ?, expires_at = ?, updated_at = ?
             WHERE scope = ? AND principal_key = ? AND nonce = ? AND ciphertext = ?",
        )
        .bind(nonce)
        .bind(ciphertext)
        .bind(replacement.expires_at.map(|v| v as i64))
        .bind(now_ms as i64)
        .bind(scope)
        .bind(principal)
        .bind(old_nonce)
        .bind(old_ciphertext)
        .execute(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(access: &str, refresh: &str, issuer: &str) -> StoredToken {
        StoredToken {
            access_token: access.into(),
            refresh_token: Some(refresh.into()),
            authorization_server: Some(AuthorizationServerBinding {
                issuer: issuer.into(),
                token_endpoint: format!("{issuer}/token"),
            }),
            expires_at: Some(1),
            ..Default::default()
        }
    }
    async fn vault() -> TokenVault {
        TokenVault::new(
            crate::db::open_in_memory().await.unwrap(),
            VaultKey::derive("synthetic-test-key"),
        )
    }

    #[tokio::test]
    async fn retirement_compares_both_tokens_issuer_and_associated_identity() {
        let vault = vault().await;
        let attempted = token("old", "refresh", "https://original.example");
        for replacement in [
            token("new", "refresh", "https://original.example"),
            token("old", "rotated", "https://original.example"),
            token("old", "refresh", "https://other.example"),
        ] {
            vault.put("scope", "alice", &replacement, 1).await.unwrap();
            assert!(
                !vault
                    .retire_generation(
                        "scope",
                        "alice",
                        &attempted,
                        attempted.authorization_server.as_ref(),
                        2
                    )
                    .await
                    .unwrap()
            );
            assert_eq!(
                vault.get("scope", "alice").await.unwrap(),
                Some(replacement)
            );
        }
        vault.put("scope", "alice", &attempted, 3).await.unwrap();
        vault.put("scope", "bob", &attempted, 3).await.unwrap();
        vault
            .put("other-scope", "alice", &attempted, 3)
            .await
            .unwrap();
        assert!(
            !vault
                .retire_generation(
                    "missing",
                    "alice",
                    &attempted,
                    attempted.authorization_server.as_ref(),
                    4
                )
                .await
                .unwrap()
        );
        assert!(
            vault
                .retire_generation(
                    "scope",
                    "alice",
                    &attempted,
                    attempted.authorization_server.as_ref(),
                    4
                )
                .await
                .unwrap()
        );
        for (scope, principal) in [("scope", "bob"), ("other-scope", "alice")] {
            assert_eq!(
                vault.get(scope, principal).await.unwrap(),
                Some(attempted.clone())
            );
        }
        let retired = vault.get("scope", "alice").await.unwrap().unwrap();
        assert_eq!(retired.authorization_server, attempted.authorization_server);
        assert!(
            retired.access_token.is_empty()
                && retired.refresh_token.is_none()
                && retired.is_expired(4, 0)
        );
    }

    #[tokio::test]
    async fn stale_encrypted_row_cas_cannot_replace_a_concurrent_winner() {
        let vault = vault().await;
        let old = token("old", "old-refresh", "https://original.example");
        let winner = token("winner", "rotated", "https://original.example");
        vault.put("scope", "alice", &old, 1).await.unwrap();
        let (nonce, ciphertext): (Vec<u8>, Vec<u8>) = sqlx::query_as(
            "SELECT nonce,ciphertext FROM oauth_tokens WHERE scope = ? AND principal_key = ?",
        )
        .bind("scope")
        .bind("alice")
        .fetch_one(vault.pool())
        .await
        .unwrap();
        vault.put("scope", "alice", &winner, 2).await.unwrap();
        let retired = StoredToken {
            access_token: String::new(),
            refresh_token: None,
            expires_at: Some(0),
            ..old
        };
        assert!(
            !vault
                .replace_generation("scope", "alice", &nonce, &ciphertext, &retired, 3)
                .await
                .unwrap()
        );
        assert_eq!(vault.get("scope", "alice").await.unwrap(), Some(winner));
    }

    #[tokio::test]
    async fn successful_save_requires_exact_existing_token_binding_and_associated_identity() {
        let vault = vault().await;
        let attempted = token("old", "refresh", "https://original.example");
        let renewed = token("renewed", "rotated", "https://original.example");
        let changed_endpoint = StoredToken {
            authorization_server: Some(AuthorizationServerBinding {
                issuer: "https://original.example".into(),
                token_endpoint: "https://original.example/other-token".into(),
            }),
            ..attempted.clone()
        };
        for replacement in [
            token("other", "refresh", "https://original.example"),
            token("old", "other", "https://original.example"),
            token("old", "refresh", "https://other.example"),
            changed_endpoint,
        ] {
            vault.put("scope", "alice", &replacement, 1).await.unwrap();
            assert!(
                !vault
                    .save_refreshed_generation("scope", "alice", &attempted, &renewed, 2)
                    .await
                    .unwrap()
            );
            assert_eq!(
                vault.get("scope", "alice").await.unwrap(),
                Some(replacement)
            );
        }
        vault.put("scope", "alice", &attempted, 3).await.unwrap();
        vault.put("scope", "bob", &attempted, 3).await.unwrap();
        vault.put("other", "alice", &attempted, 3).await.unwrap();
        assert!(
            !vault
                .save_refreshed_generation("missing", "alice", &attempted, &renewed, 4)
                .await
                .unwrap()
        );
        assert!(
            vault
                .save_refreshed_generation("scope", "alice", &attempted, &renewed, 4)
                .await
                .unwrap()
        );
        assert_eq!(vault.get("scope", "alice").await.unwrap(), Some(renewed));
        assert_eq!(
            vault.get("scope", "bob").await.unwrap(),
            Some(attempted.clone())
        );
        assert_eq!(vault.get("other", "alice").await.unwrap(), Some(attempted));
        assert_eq!(vault.get("missing", "alice").await.unwrap(), None);
    }
}
