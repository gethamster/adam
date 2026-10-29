//! The `state`-indexed pending table that bridges the stable redirect to eve's per-attempt hook
//! route (decision 11).
//!
//! eve mints one callback URL per authorization attempt
//! (`/eve/v1/connections/:name/callback/:attemptId/:token`) and hands it to the IdP. Most
//! identity providers require every redirect URI to be pre-registered, which a per-attempt path
//! cannot satisfy, so adam registers exactly one stable redirect
//! (`<public_url>/eve/v1/oauth/callback`) and remembers, per `state`, which per-attempt hook
//! route the callback belongs to.

use serde::{Deserialize, Serialize};

use crate::db::OAuthPool;
use crate::error::OAuthError;

/// One in-flight authorization request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingAuthorization {
    /// The opaque `state` the IdP echoes back.
    pub state: String,
    /// The authorization scope (connection name, or a tool's auth key).
    pub scope: String,
    pub principal_key: String,
    /// eve's per-attempt hook route, which resumes the parked turn.
    pub hook_url: String,
    pub attempt_id: Option<String>,
    pub instance_id: Option<String>,
    pub code_verifier: Option<String>,
    /// The stable redirect registered with the IdP.
    pub redirect_uri: String,
    #[serde(default)]
    pub issuer: Option<String>,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub client_id: String,
    pub client_secret: Option<String>,
    /// RFC 8707 resource indicator (the MCP server URL).
    pub resource: Option<String>,
    pub scopes: Vec<String>,
    pub created_at: u64,
    pub expires_at: u64,
}

/// The `state`-indexed pending table.
pub struct PendingStore {
    pool: OAuthPool,
    /// Set when a host keeps pending authorizations (ADR 0008).
    remote: Option<std::sync::Arc<crate::remote::RemoteStore>>,
}

impl PendingStore {
    pub fn new(pool: OAuthPool) -> Self {
        Self { pool, remote: None }
    }

    /// Pending authorizations kept by a host; nothing is persisted locally.
    pub async fn remote(
        store: std::sync::Arc<crate::remote::RemoteStore>,
    ) -> Result<Self, OAuthError> {
        Ok(Self {
            pool: crate::db::open_in_memory().await?,
            remote: Some(store),
        })
    }

    pub fn pool(&self) -> &OAuthPool {
        &self.pool
    }

    /// Records one in-flight authorization request.
    pub async fn insert(&self, pending: &PendingAuthorization) -> Result<(), OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call("pending.insert", serde_json::json!({"pending":pending}))
                .await;
        }
        sqlx::query(
            "INSERT INTO oauth_pending (
                state, scope, principal_key, hook_url, attempt_id, instance_id, code_verifier,
                redirect_uri, authorization_endpoint, token_endpoint, client_id, client_secret,
                resource, scopes, created_at, expires_at, issuer
              ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&pending.state)
        .bind(&pending.scope)
        .bind(&pending.principal_key)
        .bind(&pending.hook_url)
        .bind(&pending.attempt_id)
        .bind(&pending.instance_id)
        .bind(&pending.code_verifier)
        .bind(&pending.redirect_uri)
        .bind(&pending.authorization_endpoint)
        .bind(&pending.token_endpoint)
        .bind(&pending.client_id)
        .bind(&pending.client_secret)
        .bind(&pending.resource)
        .bind(pending.scopes.join(" "))
        .bind(pending.created_at as i64)
        .bind(pending.expires_at as i64)
        .bind(&pending.issuer)
        .execute(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(())
    }

    /// Reads a pending request without consuming it (the callback route needs the hook URL
    /// before the workflow resumes and completes the exchange).
    pub async fn get(&self, state: &str) -> Result<Option<PendingAuthorization>, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call("pending.get", serde_json::json!({"state":state}))
                .await;
        }
        let row = sqlx::query_as::<_, PendingRow>(
            "SELECT state, scope, principal_key, hook_url, attempt_id, instance_id, code_verifier,
                    redirect_uri, authorization_endpoint, token_endpoint, client_id, client_secret,
                    resource, scopes, created_at, expires_at, issuer
             FROM oauth_pending WHERE state = ?",
        )
        .bind(state)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(row.map(PendingRow::into_pending))
    }

    /// Reads and removes a pending request, rejecting one that has expired.
    pub async fn take(&self, state: &str, now_ms: u64) -> Result<PendingAuthorization, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call(
                    "pending.take",
                    serde_json::json!({"state":state,"now":now_ms}),
                )
                .await;
        }
        let row = sqlx::query_as::<_, PendingRow>(
            "DELETE FROM oauth_pending WHERE state = ? RETURNING state, scope, principal_key,
             hook_url, attempt_id, instance_id, code_verifier, redirect_uri, authorization_endpoint,
             token_endpoint, client_id, client_secret, resource, scopes, created_at, expires_at, issuer",
        )
        .bind(state)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
        let pending = row
            .map(PendingRow::into_pending)
            .ok_or_else(|| OAuthError::UnknownState(state.to_owned()))?;
        if pending.expires_at <= now_ms {
            return Err(OAuthError::Expired);
        }
        Ok(pending)
    }

    /// Consumes only the request owned by this exact broker scope and principal. A refusal
    /// leaves the original request available to its legitimate callback.
    pub async fn take_for(
        &self,
        state: &str,
        now_ms: u64,
        scope: &str,
        principal_key: &str,
    ) -> Result<PendingAuthorization, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote.call("pending.take_for", serde_json::json!({"state":state,"now":now_ms,"scope":scope,"principal":principal_key})).await;
        }
        let pending = self
            .get(state)
            .await?
            .ok_or_else(|| OAuthError::UnknownState(state.to_owned()))?;
        if pending.scope != scope || pending.principal_key != principal_key {
            return Err(OAuthError::AccessDenied);
        }
        let row = sqlx::query_as::<_, PendingRow>(
            "DELETE FROM oauth_pending WHERE state = ? AND scope = ? AND principal_key = ?
             RETURNING state, scope, principal_key, hook_url, attempt_id, instance_id, code_verifier,
             redirect_uri, authorization_endpoint, token_endpoint, client_id, client_secret,
             resource, scopes, created_at, expires_at, issuer",
        ).bind(state).bind(scope).bind(principal_key).fetch_optional(&self.pool).await
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
        let pending = row
            .map(PendingRow::into_pending)
            .ok_or_else(|| OAuthError::UnknownState(state.to_owned()))?;
        if pending.expires_at <= now_ms {
            return Err(OAuthError::Expired);
        }
        Ok(pending)
    }

    /// Removes one pending request.
    pub async fn remove(&self, state: &str) -> Result<bool, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call("pending.remove", serde_json::json!({"state":state}))
                .await;
        }
        let result = sqlx::query("DELETE FROM oauth_pending WHERE state = ?")
            .bind(state)
            .execute(&self.pool)
            .await
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(result.rows_affected() > 0)
    }

    /// Drops every request that expired at or before `now_ms`.
    pub async fn purge_expired(&self, now_ms: u64) -> Result<u64, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote
                .call("pending.purge_expired", serde_json::json!({"now":now_ms}))
                .await;
        }
        let result = sqlx::query("DELETE FROM oauth_pending WHERE expires_at <= ?")
            .bind(now_ms as i64)
            .execute(&self.pool)
            .await
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(result.rows_affected())
    }

    /// How many requests are currently pending.
    pub async fn len(&self) -> Result<u64, OAuthError> {
        if let Some(remote) = &self.remote {
            return remote.call("pending.len", serde_json::json!({})).await;
        }
        let row: (i64,) = sqlx::query_as("SELECT count(*) FROM oauth_pending")
            .fetch_one(&self.pool)
            .await
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
        Ok(row.0 as u64)
    }

    /// Whether the table is empty.
    pub async fn is_empty(&self) -> Result<bool, OAuthError> {
        Ok(self.len().await? == 0)
    }
}

#[derive(sqlx::FromRow)]
struct PendingRow {
    state: String,
    scope: String,
    principal_key: String,
    hook_url: String,
    attempt_id: Option<String>,
    instance_id: Option<String>,
    code_verifier: Option<String>,
    redirect_uri: String,
    issuer: Option<String>,
    authorization_endpoint: String,
    token_endpoint: String,
    client_id: String,
    client_secret: Option<String>,
    resource: Option<String>,
    scopes: String,
    created_at: i64,
    expires_at: i64,
}

impl PendingRow {
    fn into_pending(self) -> PendingAuthorization {
        PendingAuthorization {
            state: self.state,
            scope: self.scope,
            principal_key: self.principal_key,
            hook_url: self.hook_url,
            attempt_id: self.attempt_id,
            instance_id: self.instance_id,
            code_verifier: self.code_verifier,
            redirect_uri: self.redirect_uri,
            issuer: self.issuer,
            authorization_endpoint: self.authorization_endpoint,
            token_endpoint: self.token_endpoint,
            client_id: self.client_id,
            client_secret: self.client_secret,
            resource: self.resource,
            scopes: self.scopes.split_whitespace().map(str::to_string).collect(),
            created_at: self.created_at as u64,
            expires_at: self.expires_at as u64,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::db::open_in_memory;

    use super::*;

    fn pending(state: &str, expires_at: u64) -> PendingAuthorization {
        PendingAuthorization {
            state: state.into(),
            scope: "linear".into(),
            principal_key: "[\"user\",null,\"u1\"]".into(),
            hook_url: "https://agent.example/eve/v1/connections/linear/callback/attempt-1/tok"
                .into(),
            attempt_id: Some("attempt-1".into()),
            instance_id: Some("connection:abc".into()),
            code_verifier: Some("verifier".into()),
            redirect_uri: "https://agent.example/eve/v1/oauth/callback".into(),
            issuer: Some("https://idp.example".into()),
            authorization_endpoint: "https://idp.example/authorize".into(),
            token_endpoint: "https://idp.example/token".into(),
            client_id: "client-1".into(),
            client_secret: None,
            resource: Some("https://mcp.linear.app/mcp".into()),
            scopes: vec!["read".into(), "write".into()],
            created_at: 1_000,
            expires_at,
        }
    }

    async fn store() -> PendingStore {
        PendingStore::new(open_in_memory().await.expect("a database"))
    }

    #[tokio::test]
    async fn round_trips_a_pending_request() {
        let store = store().await;
        store
            .insert(&pending("state-1", 10_000))
            .await
            .expect("inserted");
        assert_eq!(
            store.get("state-1").await.expect("read"),
            Some(pending("state-1", 10_000))
        );
    }

    #[tokio::test]
    async fn reading_does_not_consume_the_request() {
        let store = store().await;
        store
            .insert(&pending("state-1", 10_000))
            .await
            .expect("inserted");
        assert!(store.get("state-1").await.expect("read").is_some());
        assert!(store.get("state-1").await.expect("read").is_some());
        assert_eq!(store.len().await.expect("count"), 1);
    }

    #[tokio::test]
    async fn taking_consumes_the_request() {
        let store = store().await;
        store
            .insert(&pending("state-1", 10_000))
            .await
            .expect("inserted");
        let taken = store.take("state-1", 2_000).await.expect("taken");
        assert_eq!(taken.hook_url, pending("state-1", 10_000).hook_url);
        assert!(store.is_empty().await.expect("count"));
    }

    #[tokio::test]
    async fn rejects_an_unknown_state() {
        let store = store().await;
        let error = store.take("missing", 0).await.expect_err("rejected");
        assert!(matches!(error, OAuthError::UnknownState(state) if state == "missing"));
    }

    #[tokio::test]
    async fn rejects_and_consumes_an_expired_request() {
        let store = store().await;
        store
            .insert(&pending("state-1", 1_500))
            .await
            .expect("inserted");
        let error = store.take("state-1", 2_000).await.expect_err("rejected");
        assert!(matches!(error, OAuthError::Expired));
        assert!(
            store.is_empty().await.expect("count"),
            "a replayed state is not reusable"
        );
    }

    #[tokio::test]
    async fn purges_only_expired_requests() {
        let store = store().await;
        store
            .insert(&pending("old", 1_000))
            .await
            .expect("inserted");
        store
            .insert(&pending("new", 9_000))
            .await
            .expect("inserted");
        assert_eq!(store.purge_expired(5_000).await.expect("purged"), 1);
        assert!(store.get("old").await.expect("read").is_none());
        assert!(store.get("new").await.expect("read").is_some());
    }

    #[tokio::test]
    async fn rejects_a_duplicate_state() {
        let store = store().await;
        store
            .insert(&pending("state-1", 10_000))
            .await
            .expect("inserted");
        assert!(store.insert(&pending("state-1", 10_000)).await.is_err());
    }

    #[tokio::test]
    async fn preserves_the_scope_list_across_the_round_trip() {
        let store = store().await;
        let mut request = pending("state-1", 10_000);
        request.scopes = vec![];
        store.insert(&request).await.expect("inserted");
        assert_eq!(
            store
                .get("state-1")
                .await
                .expect("read")
                .expect("a row")
                .scopes,
            Vec::<String>::new()
        );
    }
}

#[cfg(test)]
mod concurrent_take_tests {
    use super::*;
    #[tokio::test]
    async fn only_one_concurrent_callback_can_consume_a_pending_attempt() {
        let store = PendingStore::new(crate::db::open_in_memory().await.unwrap());
        store
            .insert(&PendingAuthorization {
                state: "one-shot".into(),
                scope: "scope".into(),
                principal_key: "user".into(),
                expires_at: 1000,
                ..Default::default()
            })
            .await
            .unwrap();
        let (first, second) = tokio::join!(
            store.take_for("one-shot", 1, "scope", "user"),
            store.take_for("one-shot", 1, "scope", "user")
        );
        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    }
}
