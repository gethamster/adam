//! Retry verified release observations from the transactional Run event journal.
//! Signals availability never participates in the Release decision or deployment.
use crate::store::{RunError, RunStore};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct ObservationPublisher {
    base: url::Url,
    tokens: Arc<HashMap<String, String>>,
    client: reqwest::Client,
    cycle: Arc<Mutex<()>>,
}
impl ObservationPublisher {
    pub fn new(
        base: &str,
        tokens: HashMap<String, String>,
        local: bool,
    ) -> Result<Self, &'static str> {
        let base = url::Url::parse(base).map_err(|_| "invalid observation transport")?;
        let private = base.host_str().is_some_and(|host| {
            matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]")
                || (local && host == "signals")
                || host.ends_with(".svc.cluster.local")
        });
        if (base.scheme() != "https" && !(base.scheme() == "http" && private))
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.path() != "/"
            || base.query().is_some()
            || base.fragment().is_some()
            || tokens.is_empty()
            || tokens.iter().any(|(tenant, token)| {
                !id(tenant)
                    || token.len() < 32
                    || token.len() > 8192
                    || token.chars().any(char::is_whitespace)
            })
        {
            return Err("invalid observation transport");
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "invalid observation transport")?;
        Ok(Self {
            base,
            tokens: Arc::new(tokens),
            client,
            cycle: Arc::new(Mutex::new(())),
        })
    }
    pub async fn reconcile_once(&self, store: &RunStore) -> Result<usize, RunError> {
        let _cycle = self.cycle.lock().await;
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS release_observation_outbox (event_seq INTEGER PRIMARY KEY, tenant_id TEXT NOT NULL, operation_key TEXT NOT NULL, body TEXT NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, error TEXT);").execute(&store.pool).await?;
        self.enqueue(store).await?;
        let rows=sqlx::query("SELECT event_seq,tenant_id,operation_key,body FROM release_observation_outbox WHERE state='pending' ORDER BY attempts,event_seq LIMIT 10").fetch_all(&store.pool).await?;
        let mut delivered = 0;
        for row in rows {
            let seq: i64 = row.get("event_seq");
            let tenant: String = row.get("tenant_id");
            let key: String = row.get("operation_key");
            let body: String = row.get("body");
            sqlx::query(
                "UPDATE release_observation_outbox SET attempts=attempts+1 WHERE event_seq=?",
            )
            .bind(seq)
            .execute(&store.pool)
            .await?;
            let result = self.publish(&tenant, &key, &body).await;
            let (state, error) = match result {
                Ok(()) => {
                    delivered += 1;
                    ("delivered", None)
                }
                Err(reason) => ("pending", Some(reason)),
            };
            sqlx::query("UPDATE release_observation_outbox SET state=?,error=? WHERE event_seq=?")
                .bind(state)
                .bind(error)
                .bind(seq)
                .execute(&store.pool)
                .await?;
        }
        Ok(delivered)
    }
    async fn enqueue(&self, store: &RunStore) -> Result<(), RunError> {
        let rows=sqlx::query("SELECT e.* FROM events e LEFT JOIN release_observation_outbox o ON o.event_seq=e.seq WHERE e.event_type='run.released' AND o.event_seq IS NULL ORDER BY e.seq LIMIT 100").fetch_all(&store.pool).await?;
        for row in rows {
            let tenant: String = row.get("tenant_id");
            let project: String = row.get("project_id");
            let release: String = row.get("idempotency_key");
            let key = release_key(&tenant, &project, &release);
            let body = observation(&row);
            let (state, error) = if body.is_some() {
                ("pending", None)
            } else {
                (
                    "invalid",
                    Some("release event lacks verified source identity"),
                )
            };
            sqlx::query("INSERT INTO release_observation_outbox (event_seq,tenant_id,operation_key,body,state,error) VALUES (?,?,?,?,?,?) ON CONFLICT(event_seq) DO NOTHING").bind(row.get::<i64,_>("seq")).bind(tenant).bind(key).bind(body.map(|v|v.to_string()).unwrap_or_default()).bind(state).bind(error).execute(&store.pool).await?;
        }
        Ok(())
    }
    async fn publish(&self, tenant: &str, key: &str, body: &str) -> Result<(), &'static str> {
        let token = self
            .tokens
            .get(tenant)
            .ok_or("observation tenant is not configured")?;
        let response = self
            .client
            .post(
                self.base
                    .join("v1/observations")
                    .map_err(|_| "observation transport unavailable")?,
            )
            .bearer_auth(token)
            .header("X-Tenant-ID", tenant)
            .header("Idempotency-Key", key)
            .header("Content-Type", "application/json")
            .body(body.to_owned())
            .send()
            .await
            .map_err(|_| "observation transport unavailable")?;
        if !response.status().is_success() {
            return Err("observation service did not acknowledge delivery");
        }
        if response
            .content_length()
            .is_some_and(|length| length > 16384)
        {
            return Err("invalid observation acknowledgement");
        }
        let mut response = response;
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "observation acknowledgement interrupted")?
        {
            if bytes.len() + chunk.len() > 16384 {
                return Err("invalid observation acknowledgement");
            }
            bytes.extend(chunk);
        }
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|_| "invalid observation acknowledgement")?;
        if value
            .get("id")
            .and_then(Value::as_str)
            .is_none_or(|v| !id(v))
        {
            return Err("invalid observation acknowledgement");
        }
        Ok(())
    }
    pub async fn run_forever(self, store: RunStore) {
        let mut interval = tokio::time::interval(Duration::from_secs(20));
        loop {
            interval.tick().await;
            if let Err(error) = self.reconcile_once(&store).await {
                tracing::warn!(%error,"release observation reconciliation failed")
            }
        }
    }
}
fn id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || matches!(v, b'-' | b'_' | b'.' | b':'))
}
fn sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|v| v.is_ascii_hexdigit())
}
fn release_key(tenant: &str, project: &str, release: &str) -> String {
    hex::encode(Sha256::digest(format!("{tenant}\0{project}\0{release}")))
}
fn observation(row: &sqlx::sqlite::SqliteRow) -> Option<Value> {
    let payload: Value = serde_json::from_str(&row.get::<String, _>("payload")).ok()?;
    let association = payload.get("association")?;
    let mut identity = json!({"schema_version":1,"module":"Discovery"});
    for field in [
        "tenant_id",
        "project_id",
        "thread_id",
        "brief_id",
        "run_id",
        "branch_ref",
        "idempotency_key",
    ] {
        identity[field] = json!(row.get::<String, _>(field));
    }
    for field in [
        "validated_tree_sha",
        "merge_commit_sha",
        "expected_main_head",
    ] {
        let v = association.get(field)?.as_str()?;
        if !sha(v) {
            return None;
        }
        identity[field] = json!(v);
    }
    let commit = row.get::<Option<String>, _>("commit_sha")?;
    if !sha(&commit) || association.get("built_commit_sha")?.as_str()? != commit {
        return None;
    }
    identity["commit_sha"] = json!(commit);
    let release = payload.get("release_id")?.as_str()?;
    if !id(release) || identity["idempotency_key"] != release {
        return None;
    }
    identity["release_id"] = json!(release);
    let digest = payload.get("artifact_digest")?.as_str()?;
    let (_, hash) = digest.rsplit_once("@sha256:")?;
    if hash.len() != 64 || !hash.bytes().all(|v| v.is_ascii_hexdigit()) {
        return None;
    }
    identity["artifact_digest"] = json!(digest);
    for field in ["actor_id", "validation_id", "preview_id"] {
        let v = association.get(field)?.as_str()?;
        if !id(v) {
            return None;
        }
        identity[field] = json!(v);
    }
    let tenant = identity["tenant_id"].as_str()?;
    let project = identity["project_id"].as_str()?;
    Some(
        json!({"project_id":project,"thread_id":identity["thread_id"],"brief_id":identity["brief_id"],"run_id":identity["run_id"],"kind":"discovery.run.released","severity":"low","source_ref":format!("discovery:run-release:{}",release_key(tenant,project,release)),"message":identity.to_string()}),
    )
}
