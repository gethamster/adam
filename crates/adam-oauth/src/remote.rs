//! A token vault and pending store kept by a host outside the harness (ADR 0008).
//!
//! Inside a sandbox the harness persists no OAuth state: [`TokenVault::remote`] and
//! [`PendingStore::remote`] forward every operation to a host endpoint, which runs it with
//! [`serve`] against its own SQLite vault and key. The host authenticates the caller; this
//! module only carries operations and preserves the errors callers match on.

use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::OAuthError;
use crate::pending::{PendingAuthorization, PendingStore};
use crate::registration::RegisteredClient;
use crate::vault::{AuthorizationServerBinding, StoredToken, TokenVault};

/// Request body for one forwarded operation.
#[derive(Debug, Serialize, Deserialize)]
pub struct Operation {
    pub op: String,
    pub args: Value,
}

/// Errors that keep their meaning across the hop; everything else is a vault error.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WireError {
    UnknownState { state: String },
    Expired,
    Vault { message: String },
}

impl From<OAuthError> for WireError {
    fn from(error: OAuthError) -> Self {
        match error {
            OAuthError::UnknownState(state) => Self::UnknownState { state },
            OAuthError::Expired => Self::Expired,
            other => Self::Vault {
                message: other.to_string(),
            },
        }
    }
}

impl From<WireError> for OAuthError {
    fn from(error: WireError) -> Self {
        match error {
            WireError::UnknownState { state } => Self::UnknownState(state),
            WireError::Expired => Self::Expired,
            WireError::Vault { message } => Self::Vault(message),
        }
    }
}

/// Connection to a host's OAuth store.
pub struct RemoteStore {
    http: reqwest::Client,
    url: String,
    bearer: String,
    headers: Vec<(String, String)>,
}

impl RemoteStore {
    /// `ca_pem` pins the host's TLS authority; `headers` identify the caller to the host.
    pub fn new(
        url: impl Into<String>,
        bearer: impl Into<String>,
        headers: Vec<(String, String)>,
        ca_pem: Option<&[u8]>,
    ) -> Result<Arc<Self>, OAuthError> {
        let mut builder = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .no_proxy();
        if let Some(pem) = ca_pem {
            let ca = reqwest::Certificate::from_pem(pem)
                .map_err(|e| OAuthError::Vault(format!("invalid vault CA: {e}")))?;
            builder = builder.add_root_certificate(ca);
        }
        let http = builder
            .build()
            .map_err(|e| OAuthError::Vault(format!("vault client: {e}")))?;
        Ok(Arc::new(Self {
            http,
            url: url.into(),
            bearer: bearer.into(),
            headers,
        }))
    }

    pub(crate) async fn call<T: DeserializeOwned>(
        &self,
        op: &str,
        args: Value,
    ) -> Result<T, OAuthError> {
        let mut request = self
            .http
            .post(&self.url)
            .bearer_auth(&self.bearer)
            .json(&Operation {
                op: op.into(),
                args,
            });
        for (name, value) in &self.headers {
            request = request.header(name, value);
        }
        let response = request
            .send()
            .await
            .map_err(|e| OAuthError::Vault(format!("vault unreachable: {e}")))?;
        let status = response.status();
        let body: Value = response
            .json()
            .await
            .map_err(|e| OAuthError::Vault(format!("vault response unreadable ({status}): {e}")))?;
        if let Some(error) = body.get("error") {
            let error: WireError =
                serde_json::from_value(error.clone()).unwrap_or(WireError::Vault {
                    message: format!("vault refused ({status})"),
                });
            return Err(error.into());
        }
        serde_json::from_value(body["ok"].clone())
            .map_err(|e| OAuthError::Vault(format!("vault result unreadable: {e}")))
    }
}

fn arg<T: DeserializeOwned>(args: &Value, name: &str) -> Result<T, OAuthError> {
    serde_json::from_value(args[name].clone())
        .map_err(|_| OAuthError::Vault(format!("vault operation is missing {name}")))
}

/// Runs one forwarded operation against a host's local stores. Returns the response body:
/// `{"ok": result}` or `{"error": {...}}`.
pub async fn serve(vault: &TokenVault, pending: &PendingStore, operation: Operation) -> Value {
    match dispatch(vault, pending, &operation.op, &operation.args).await {
        Ok(value) => json!({ "ok": value }),
        Err(error) => json!({ "error": WireError::from(error) }),
    }
}

async fn dispatch(
    vault: &TokenVault,
    pending: &PendingStore,
    op: &str,
    a: &Value,
) -> Result<Value, OAuthError> {
    let s = |name| arg::<String>(a, name);
    let n = |name| arg::<u64>(a, name);
    let value = match op {
        "vault.get" => json!(vault.get(&s("scope")?, &s("principal")?).await?),
        "vault.put" => {
            let token: StoredToken = arg(a, "token")?;
            json!(
                vault
                    .put(&s("scope")?, &s("principal")?, &token, n("now")?)
                    .await?
            )
        }
        "vault.invalidate" => json!(
            vault
                .invalidate_access_token(&s("scope")?, &s("principal")?, &s("rejected")?, n("now")?)
                .await?
        ),
        "vault.save_refreshed_generation" => {
            let attempted: StoredToken = arg(a, "attempted")?;
            let replacement: StoredToken = arg(a, "replacement")?;
            json!(
                vault
                    .save_refreshed_generation(
                        &s("scope")?,
                        &s("principal")?,
                        &attempted,
                        &replacement,
                        n("now")?
                    )
                    .await?
            )
        }
        "vault.retire_generation" => {
            let attempted: StoredToken = arg(a, "attempted")?;
            let retained: Option<AuthorizationServerBinding> = arg(a, "retained_binding")?;
            json!(
                vault
                    .retire_generation(
                        &s("scope")?,
                        &s("principal")?,
                        &attempted,
                        retained.as_ref(),
                        n("now")?
                    )
                    .await?
            )
        }
        "vault.delete" => json!(vault.delete(&s("scope")?, &s("principal")?).await?),
        "vault.get_client" => json!(vault.get_client(&s("issuer")?, &s("redirect")?).await?),
        "vault.put_client" => {
            let client: RegisteredClient = arg(a, "client")?;
            json!(
                vault
                    .put_client(&s("issuer")?, &s("redirect")?, &client, n("now")?)
                    .await?
            )
        }
        "pending.insert" => {
            let record: PendingAuthorization = arg(a, "pending")?;
            json!(pending.insert(&record).await?)
        }
        "pending.get" => json!(pending.get(&s("state")?).await?),
        "pending.take" => json!(pending.take(&s("state")?, n("now")?).await?),
        "pending.take_for" => json!(
            pending
                .take_for(&s("state")?, n("now")?, &s("scope")?, &s("principal")?)
                .await?
        ),
        "pending.remove" => json!(pending.remove(&s("state")?).await?),
        "pending.purge_expired" => json!(pending.purge_expired(n("now")?).await?),
        "pending.len" => json!(pending.len().await?),
        other => {
            return Err(OAuthError::Vault(format!(
                "unknown vault operation {other}"
            )));
        }
    };
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::open_in_memory;
    use crate::vault::VaultKey;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A minimal host: one HTTP/1.1 request per connection, answered by [`serve`].
    async fn host(bearer: &'static str) -> (String, Arc<TokenVault>) {
        let pool = open_in_memory().await.unwrap();
        let vault = Arc::new(TokenVault::new(
            pool.clone(),
            VaultKey::derive("host-only-key"),
        ));
        let pending = Arc::new(PendingStore::new(pool));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/vault", listener.local_addr().unwrap());
        let served = vault.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (vault, pending) = (served.clone(), pending.clone());
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    let (head, body) = loop {
                        let n = socket.read(&mut buf).await.unwrap();
                        raw.extend_from_slice(&buf[..n]);
                        if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&raw[..end]).to_lowercase();
                            let length: usize = head
                                .lines()
                                .find_map(|l| l.strip_prefix("content-length: "))
                                .map(|v| v.trim().parse().unwrap())
                                .unwrap_or(0);
                            while raw.len() < end + 4 + length {
                                let n = socket.read(&mut buf).await.unwrap();
                                raw.extend_from_slice(&buf[..n]);
                            }
                            break (head, raw[end + 4..end + 4 + length].to_vec());
                        }
                    };
                    let reply = if head.contains(&format!("authorization: bearer {bearer}")) {
                        serve(&vault, &pending, serde_json::from_slice(&body).unwrap()).await
                    } else {
                        json!({"error":{"kind":"vault","message":"unauthenticated"}})
                    };
                    let body = reply.to_string();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                });
            }
        });
        (url, vault)
    }

    fn token(access: &str) -> StoredToken {
        StoredToken {
            access_token: access.into(),
            refresh_token: Some("refresh-held-by-host".into()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn remote_vault_round_trips_through_the_host_and_keeps_nothing_locally() {
        let (url, host_vault) = host("binding-key").await;
        let store = RemoteStore::new(&url, "binding-key", vec![], None).unwrap();
        let vault = TokenVault::remote(store.clone()).await.unwrap();
        let pending = PendingStore::remote(store).await.unwrap();
        assert!(vault.is_remote());

        vault.put("github", "alice", &token("a1"), 1).await.unwrap();
        let read = vault.get("github", "alice").await.unwrap().unwrap();
        assert_eq!(read.access_token, "a1");
        assert_eq!(
            host_vault
                .get("github", "alice")
                .await
                .unwrap()
                .unwrap()
                .access_token,
            "a1",
            "the host holds the credential"
        );
        let local: i64 = sqlx::query_scalar("SELECT count(*) FROM oauth_tokens")
            .fetch_one(vault.pool())
            .await
            .unwrap();
        assert_eq!(local, 0, "a remote vault persists nothing locally");
        assert!(vault.delete("github", "alice").await.unwrap());
        assert!(vault.get("github", "alice").await.unwrap().is_none());

        // Errors callers match on keep their meaning across the hop.
        assert!(matches!(
            pending.take("missing-state", 1).await,
            Err(OAuthError::UnknownState(state)) if state == "missing-state"
        ));
        assert_eq!(pending.len().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn remote_refresh_compare_and_swap_reaches_the_host() {
        let (url, host_vault) = host("binding-key").await;
        let store = RemoteStore::new(&url, "binding-key", vec![], None).unwrap();
        let vault = TokenVault::remote(store).await.unwrap();
        vault.put("github", "alice", &token("a1"), 1).await.unwrap();

        assert!(
            vault
                .save_refreshed_generation("github", "alice", &token("a1"), &token("a2"), 2)
                .await
                .unwrap()
        );
        assert_eq!(
            host_vault
                .get("github", "alice")
                .await
                .unwrap()
                .unwrap()
                .access_token,
            "a2",
            "the host holds the refreshed generation"
        );
        assert!(
            !vault
                .save_refreshed_generation("github", "alice", &token("a1"), &token("a3"), 3)
                .await
                .unwrap(),
            "a stale generation cannot replace the current one"
        );

        let binding = AuthorizationServerBinding {
            issuer: "https://github.example".into(),
            token_endpoint: "https://github.example/token".into(),
        };
        assert!(
            vault
                .retire_generation("github", "alice", &token("a2"), Some(&binding), 4)
                .await
                .unwrap()
        );
        let retired = host_vault.get("github", "alice").await.unwrap().unwrap();
        assert!(retired.access_token.is_empty() && retired.refresh_token.is_none());
        assert_eq!(
            retired.authorization_server,
            Some(binding),
            "the retained binding survives the hop"
        );
    }

    #[tokio::test]
    async fn the_host_refuses_callers_it_cannot_authenticate() {
        let (url, _) = host("binding-key").await;
        let vault = TokenVault::remote(RemoteStore::new(&url, "wrong", vec![], None).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            vault.get("github", "alice").await,
            Err(OAuthError::Vault(message)) if message == "unauthenticated"
        ));
    }
}
