use std::path::Path;

use base64::Engine as _;
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, Sqlite, SqlitePool, Transaction};
use thiserror::Error;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS runs (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL,
  thread_id TEXT NOT NULL, brief_id TEXT NOT NULL, branch_ref TEXT NOT NULL,
  head_sha TEXT NOT NULL, initial_sha TEXT NOT NULL, create_key TEXT NOT NULL,
  validated_sha TEXT, validation_id TEXT,
  state TEXT NOT NULL DEFAULT 'open', release_id TEXT, release_key TEXT, released_sha TEXT, released_digest TEXT,
  preview_url TEXT, preview_sha TEXT, preview_id TEXT, artifact_digest TEXT,
  preview_failed_sha TEXT, preview_error TEXT,
  PRIMARY KEY (tenant_id, project_id, run_id),
  UNIQUE (tenant_id, project_id, brief_id),
  UNIQUE (tenant_id, project_id, branch_ref)
);
CREATE TABLE IF NOT EXISTS head_history (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL, commit_sha TEXT NOT NULL,
  PRIMARY KEY (tenant_id, project_id, run_id, commit_sha),
  FOREIGN KEY (tenant_id, project_id, run_id) REFERENCES runs(tenant_id, project_id, run_id)
);
CREATE TABLE IF NOT EXISTS head_events (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL, expected_sha TEXT NOT NULL, commit_sha TEXT NOT NULL,
  PRIMARY KEY (tenant_id, project_id, run_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS feedback (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL,
  feedback_id TEXT NOT NULL, idempotency_key TEXT NOT NULL, actor_id TEXT NOT NULL,
  commit_sha TEXT NOT NULL, body TEXT NOT NULL, path TEXT, line INTEGER,
  delivery_state TEXT NOT NULL DEFAULT 'pending',
  PRIMARY KEY (tenant_id, project_id, run_id, feedback_id),
  UNIQUE (tenant_id, project_id, run_id, idempotency_key),
  FOREIGN KEY (tenant_id, project_id, run_id) REFERENCES runs(tenant_id, project_id, run_id)
);
CREATE TABLE IF NOT EXISTS feedback_targets (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL,
  feedback_id TEXT NOT NULL, worker_id TEXT NOT NULL,
  PRIMARY KEY (tenant_id, project_id, run_id, feedback_id),
  FOREIGN KEY (tenant_id, project_id, run_id, feedback_id)
    REFERENCES feedback(tenant_id, project_id, run_id, feedback_id)
);
CREATE TABLE IF NOT EXISTS preview_attempts (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL, kind TEXT NOT NULL, commit_sha TEXT NOT NULL,
  artifact_digest TEXT, preview_id TEXT, url TEXT, error TEXT,
  PRIMARY KEY (tenant_id, project_id, run_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS validation_events (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL, commit_sha TEXT NOT NULL, validation_id TEXT NOT NULL,
  PRIMARY KEY (tenant_id, project_id, run_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS acceptances (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, run_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL, actor_id TEXT NOT NULL, commit_sha TEXT NOT NULL,
  validation_id TEXT NOT NULL, preview_id TEXT NOT NULL, artifact_digest TEXT NOT NULL,
  payload_b64 TEXT NOT NULL, signature_hex TEXT NOT NULL,
  PRIMARY KEY (tenant_id, project_id, run_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, thread_id TEXT NOT NULL,
  brief_id TEXT NOT NULL, run_id TEXT NOT NULL, branch_ref TEXT NOT NULL,
  commit_sha TEXT, event_type TEXT NOT NULL, idempotency_key TEXT NOT NULL,
  occurred_at TEXT NOT NULL, payload TEXT NOT NULL,
  UNIQUE (tenant_id, project_id, run_id, event_type, idempotency_key)
);
CREATE INDEX IF NOT EXISTS events_by_run ON events (tenant_id, project_id, run_id, seq);
CREATE TABLE IF NOT EXISTS action_intents (
  tenant_id TEXT NOT NULL, project_id TEXT NOT NULL, intent_id TEXT NOT NULL,
  request_hash TEXT NOT NULL, run_id TEXT,
  PRIMARY KEY (tenant_id, project_id, intent_id)
);
CREATE TABLE IF NOT EXISTS promotion_intents (
 tenant_id TEXT NOT NULL,project_id TEXT NOT NULL,run_id TEXT NOT NULL,operation_key TEXT NOT NULL,commit_sha TEXT NOT NULL,acceptance_signature TEXT NOT NULL,
 PRIMARY KEY(tenant_id,project_id,run_id)
);
"#;

#[derive(Debug, Error)]
pub enum RunError {
    #[error("invalid {0}")]
    Invalid(&'static str),
    #[error("Run not found")]
    NotFound,
    #[error("Run state conflicts with this request")]
    Conflict,
    #[error("storage error: {0}")]
    Storage(#[from] sqlx::Error),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RunScope {
    pub tenant_id: String,
    pub project_id: String,
    pub run_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct RunEvent {
    pub schema_version: u8,
    pub event_id: String,
    pub event_type: String,
    pub occurred_at: String,
    pub tenant_id: String,
    pub project_id: String,
    pub thread_id: String,
    pub brief_id: String,
    pub run_id: String,
    pub branch_ref: String,
    pub commit_sha: Option<String>,
    pub idempotency_key: String,
    pub payload: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct EventPage {
    pub events: Vec<RunEvent>,
    pub next_cursor: i64,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionIntentState {
    pub run_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CreateRun {
    pub tenant_id: String,
    pub project_id: String,
    pub run_id: String,
    pub thread_id: String,
    pub brief_id: String,
    pub branch_ref: String,
    #[serde(rename = "head_commit_sha")]
    pub commit_sha: String,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct HeadUpdate {
    pub tenant_id: String,
    pub project_id: String,
    pub expected_sha: String,
    pub commit_sha: String,
    pub idempotency_key: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ValidationInput {
    pub tenant_id: String,
    pub project_id: String,
    pub idempotency_key: String,
    pub commit_sha: String,
    pub validation_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct FeedbackInput {
    pub tenant_id: String,
    pub project_id: String,
    pub feedback_id: String,
    pub idempotency_key: String,
    #[serde(rename = "target_commit_sha")]
    pub commit_sha: String,
    pub body: String,
    pub path: Option<String>,
    pub line: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Feedback {
    pub feedback_id: String,
    pub actor_id: String,
    #[serde(rename = "target_commit_sha")]
    pub commit_sha: String,
    pub body: String,
    pub path: Option<String>,
    pub line: Option<u32>,
    pub stale: bool,
    pub delivery_state: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PreviewInput {
    pub tenant_id: String,
    pub project_id: String,
    pub idempotency_key: String,
    pub commit_sha: String,
    pub preview_id: String,
    pub artifact_digest: String,
    pub url: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PreviewFailure {
    pub tenant_id: String,
    pub project_id: String,
    pub idempotency_key: String,
    pub commit_sha: String,
    pub error: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Preview {
    pub url: String,
    pub access_state: String,
    pub commit_sha: String,
    pub preview_id: String,
    pub artifact_digest: String,
    pub stale: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AcceptanceInput {
    pub tenant_id: String,
    pub project_id: String,
    pub idempotency_key: String,
    pub commit_sha: String,
    pub validation_id: String,
    pub preview_id: String,
    pub artifact_digest: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AcceptanceProof {
    pub payload_b64: String,
    pub signature_hex: String,
    pub algorithm: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptanceRecord {
    pub actor_id: String,
    pub commit_sha: String,
    pub validation_id: String,
    pub preview_id: String,
    pub artifact_digest: String,
    pub proof: AcceptanceProof,
}

#[derive(Serialize)]
struct AcceptancePayload<'a> {
    tenant_id: &'a str,
    project_id: &'a str,
    thread_id: &'a str,
    brief_id: &'a str,
    run_id: &'a str,
    branch_ref: &'a str,
    commit_sha: &'a str,
    validation_id: &'a str,
    preview_id: &'a str,
    artifact_digest: &'a str,
    decision: &'static str,
    actor_id: &'a str,
    accepted_at: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ReleaseClosure {
    pub tenant_id: String,
    pub project_id: String,
    pub release_id: String,
    pub idempotency_key: String,
    pub commit_sha: String,
    pub artifact_digest: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Run {
    pub tenant_id: String,
    pub project_id: String,
    pub run_id: String,
    pub thread_id: String,
    pub brief_id: String,
    pub branch_ref: String,
    #[serde(rename = "head_commit_sha")]
    pub commit_sha: String,
    pub validated_sha: Option<String>,
    pub validation_id: Option<String>,
    pub state: String,
    pub release_id: Option<String>,
    pub released_sha: Option<String>,
    pub released_digest: Option<String>,
    pub release_association: Option<Value>,
    pub preview: Option<Preview>,
    pub preview_failed_sha: Option<String>,
    pub preview_error: Option<String>,
    pub feedback: Vec<Feedback>,
}

#[derive(Clone)]
pub struct RunStore {
    pub(crate) pool: SqlitePool,
    local_previews: bool,
}

impl RunStore {
    pub fn with_local_previews(mut self, enabled: bool) -> Self {
        self.local_previews = enabled;
        self
    }

    pub async fn begin_action_intent(
        &self,
        tenant_id: &str,
        project_id: &str,
        intent_id: &str,
        request_hash: &str,
    ) -> Result<ActionIntentState, RunError> {
        valid_scope(tenant_id, project_id, intent_id)?;
        if request_hash.len() != 64 || !request_hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(RunError::Invalid("request_hash"));
        }
        sqlx::query("INSERT OR IGNORE INTO action_intents (tenant_id, project_id, intent_id, request_hash) VALUES (?, ?, ?, ?)")
            .bind(tenant_id).bind(project_id).bind(intent_id).bind(request_hash).execute(&self.pool).await?;
        let row = sqlx::query("SELECT request_hash, run_id FROM action_intents WHERE tenant_id = ? AND project_id = ? AND intent_id = ?")
            .bind(tenant_id).bind(project_id).bind(intent_id).fetch_one(&self.pool).await?;
        if row.get::<String, _>("request_hash") != request_hash {
            return Err(RunError::Conflict);
        }
        Ok(ActionIntentState {
            run_id: row.get("run_id"),
        })
    }

    pub async fn complete_action_intent(
        &self,
        tenant_id: &str,
        project_id: &str,
        intent_id: &str,
        request_hash: &str,
        run_id: &str,
    ) -> Result<(), RunError> {
        valid_scope(tenant_id, project_id, intent_id)?;
        valid_id(run_id, "run_id")?;
        let result = sqlx::query("UPDATE action_intents SET run_id = ? WHERE tenant_id = ? AND project_id = ? AND intent_id = ? AND request_hash = ? AND (run_id IS NULL OR run_id = ?)")
            .bind(run_id).bind(tenant_id).bind(project_id).bind(intent_id).bind(request_hash).bind(run_id)
            .execute(&self.pool).await?;
        if result.rows_affected() != 1 {
            return Err(RunError::Conflict);
        }
        Ok(())
    }
    async fn record_event(
        tx: &mut Transaction<'_, Sqlite>,
        scope: &RunScope,
        event_type: &str,
        idempotency_key: &str,
        commit_sha: Option<&str>,
        payload: Value,
    ) -> Result<(), RunError> {
        let payload =
            serde_json::to_string(&payload).map_err(|_| RunError::Invalid("event payload"))?;
        sqlx::query("INSERT INTO events (tenant_id, project_id, thread_id, brief_id, run_id, branch_ref, commit_sha, event_type, idempotency_key, occurred_at, payload) SELECT tenant_id, project_id, thread_id, brief_id, run_id, branch_ref, ?, ?, ?, ?, ? FROM runs WHERE tenant_id = ? AND project_id = ? AND run_id = ?")
            .bind(commit_sha).bind(event_type).bind(idempotency_key)
            .bind(Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).bind(payload)
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .execute(&mut **tx).await?;
        Ok(())
    }

    pub async fn events(
        &self,
        scope: &RunScope,
        after: i64,
        limit: i64,
    ) -> Result<EventPage, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        self.get(scope).await?;
        if after < 0 {
            return Err(RunError::Invalid("after"));
        }
        let limit = limit.clamp(1, 1000);
        let rows = sqlx::query("SELECT seq, tenant_id, project_id, thread_id, brief_id, run_id, branch_ref, commit_sha, event_type, idempotency_key, occurred_at, payload FROM events WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND seq > ? ORDER BY seq LIMIT ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .bind(after).bind(limit + 1).fetch_all(&self.pool).await?;
        let has_more = rows.len() > limit as usize;
        let events = rows
            .into_iter()
            .take(limit as usize)
            .map(|row| {
                let seq: i64 = row.get("seq");
                let run_id: String = row.get("run_id");
                let payload: String = row.get("payload");
                Ok(RunEvent {
                    schema_version: 1,
                    event_id: format!("adam:{run_id}:{seq}"),
                    event_type: row.get("event_type"),
                    occurred_at: row.get("occurred_at"),
                    tenant_id: row.get("tenant_id"),
                    project_id: row.get("project_id"),
                    thread_id: row.get("thread_id"),
                    brief_id: row.get("brief_id"),
                    run_id,
                    branch_ref: row.get("branch_ref"),
                    commit_sha: row.get("commit_sha"),
                    idempotency_key: row.get("idempotency_key"),
                    payload: serde_json::from_str(&payload)
                        .map_err(|_| RunError::Invalid("stored event"))?,
                })
            })
            .collect::<Result<Vec<_>, RunError>>()?;
        let next_cursor = events
            .last()
            .and_then(|event| event.event_id.rsplit(':').next())
            .and_then(|seq| seq.parse::<i64>().ok())
            .unwrap_or(after);
        Ok(EventPage {
            events,
            next_cursor,
            has_more,
        })
    }
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, RunError> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self {
            pool,
            local_previews: false,
        })
    }

    pub async fn create(&self, input: &CreateRun) -> Result<Run, RunError> {
        valid_scope(&input.tenant_id, &input.project_id, &input.run_id)?;
        valid_id(&input.thread_id, "thread_id")?;
        valid_id(&input.brief_id, "brief_id")?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_branch(&input.branch_ref)?;
        if input.branch_ref != format!("refs/heads/horde/{}", input.run_id) {
            return Err(RunError::Invalid("branch_ref"));
        }
        valid_sha(&input.commit_sha)?;
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query("INSERT INTO runs (tenant_id, project_id, run_id, thread_id, brief_id, branch_ref, head_sha, initial_sha, create_key) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(&input.tenant_id).bind(&input.project_id).bind(&input.run_id)
            .bind(&input.thread_id).bind(&input.brief_id).bind(&input.branch_ref)
            .bind(&input.commit_sha).bind(&input.commit_sha).bind(&input.idempotency_key)
            .execute(&mut *tx).await;
        match result {
            Ok(_) => {
                sqlx::query("INSERT INTO head_history (tenant_id, project_id, run_id, commit_sha) VALUES (?, ?, ?, ?)")
                    .bind(&input.tenant_id).bind(&input.project_id).bind(&input.run_id)
                    .bind(&input.commit_sha).execute(&mut *tx).await?;
                Self::record_event(
                    &mut tx,
                    &RunScope {
                        tenant_id: input.tenant_id.clone(),
                        project_id: input.project_id.clone(),
                        run_id: input.run_id.clone(),
                    },
                    "run.created",
                    &input.idempotency_key,
                    Some(&input.commit_sha),
                    json!({"branch_ref": input.branch_ref}),
                )
                .await?;
                tx.commit().await?;
            }
            Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {
                drop(tx);
                let row = sqlx::query("SELECT thread_id, brief_id, branch_ref, initial_sha, create_key FROM runs WHERE tenant_id = ? AND project_id = ? AND run_id = ?")
                    .bind(&input.tenant_id).bind(&input.project_id).bind(&input.run_id)
                    .fetch_optional(&self.pool).await?.ok_or(RunError::Conflict)?;
                if row.get::<String, _>("thread_id") != input.thread_id
                    || row.get::<String, _>("brief_id") != input.brief_id
                    || row.get::<String, _>("branch_ref") != input.branch_ref
                    || row.get::<String, _>("initial_sha") != input.commit_sha
                    || row.get::<String, _>("create_key") != input.idempotency_key
                {
                    return Err(RunError::Conflict);
                }
                return self
                    .get(&RunScope {
                        tenant_id: input.tenant_id.clone(),
                        project_id: input.project_id.clone(),
                        run_id: input.run_id.clone(),
                    })
                    .await;
            }
            Err(error) => return Err(error.into()),
        }
        self.get(&RunScope {
            tenant_id: input.tenant_id.clone(),
            project_id: input.project_id.clone(),
            run_id: input.run_id.clone(),
        })
        .await
    }

    pub async fn get(&self, scope: &RunScope) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        let row = sqlx::query("SELECT thread_id, brief_id, branch_ref, head_sha, validated_sha, validation_id, state, release_id, released_sha, released_digest, preview_url, preview_sha, preview_id, artifact_digest, preview_failed_sha, preview_error FROM runs WHERE tenant_id = ? AND project_id = ? AND run_id = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .fetch_optional(&self.pool).await?.ok_or(RunError::NotFound)?;
        let commit_sha: String = row.get("head_sha");
        let preview = row.try_get::<Option<String>, _>("preview_url")?.map(|url| {
            let preview_sha: String = row.get("preview_sha");
            Preview {
                url,
                access_state: "private".into(),
                stale: preview_sha != commit_sha,
                commit_sha: preview_sha,
                preview_id: row.get("preview_id"),
                artifact_digest: row.get("artifact_digest"),
            }
        });
        let feedback_rows = sqlx::query("SELECT feedback_id, actor_id, commit_sha, body, path, line, delivery_state FROM feedback WHERE tenant_id = ? AND project_id = ? AND run_id = ? ORDER BY rowid")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .fetch_all(&self.pool).await?;
        let feedback = feedback_rows
            .into_iter()
            .map(|item| {
                let feedback_sha: String = item.get("commit_sha");
                Feedback {
                    feedback_id: item.get("feedback_id"),
                    actor_id: item.get("actor_id"),
                    stale: feedback_sha != commit_sha,
                    commit_sha: feedback_sha,
                    body: item.get("body"),
                    path: item.get("path"),
                    line: item.get::<Option<i64>, _>("line").map(|n| n as u32),
                    delivery_state: item.get("delivery_state"),
                }
            })
            .collect();
        let release_payload: Option<String> = sqlx::query_scalar("SELECT payload FROM events WHERE tenant_id=? AND project_id=? AND run_id=? AND event_type='run.released' ORDER BY rowid DESC LIMIT 1")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).fetch_optional(&self.pool).await?;
        let release_association = release_payload
            .and_then(|p| serde_json::from_str::<Value>(&p).ok())
            .and_then(|p| p.get("association").cloned())
            .filter(|p| !p.is_null());
        Ok(Run {
            tenant_id: scope.tenant_id.clone(),
            project_id: scope.project_id.clone(),
            run_id: scope.run_id.clone(),
            thread_id: row.get("thread_id"),
            brief_id: row.get("brief_id"),
            branch_ref: row.get("branch_ref"),
            commit_sha,
            validated_sha: row.get("validated_sha"),
            validation_id: row.get("validation_id"),
            state: row.get("state"),
            release_id: row.get("release_id"),
            released_sha: row.get("released_sha"),
            released_digest: row.get("released_digest"),
            release_association,
            preview,
            preview_failed_sha: row.get("preview_failed_sha"),
            preview_error: row.get("preview_error"),
            feedback,
        })
    }

    pub async fn open_runs(&self, limit: i64) -> Result<Vec<Run>, RunError> {
        Ok(self.open_runs_page(limit, 0).await?.0)
    }

    /// Cursor pagination lets the preview reconciler visit every open Run without
    /// repeatedly starving newer rows when the installation has many Runs.
    pub async fn open_runs_page(
        &self,
        limit: i64,
        after_rowid: i64,
    ) -> Result<(Vec<Run>, Option<i64>), RunError> {
        let limit = limit.clamp(1, 1000);
        let rows = sqlx::query("SELECT rowid, tenant_id, project_id, run_id FROM runs WHERE state = 'open' AND rowid > ? ORDER BY rowid LIMIT ?")
            .bind(after_rowid.max(0)).bind(limit).fetch_all(&self.pool).await?;
        let next = if rows.len() == limit as usize {
            rows.last().map(|row| row.get::<i64, _>("rowid"))
        } else {
            None
        };
        let mut runs = Vec::with_capacity(rows.len());
        for row in rows {
            let scope = RunScope {
                tenant_id: row.get("tenant_id"),
                project_id: row.get("project_id"),
                run_id: row.get("run_id"),
            };
            runs.push(self.get(&scope).await?);
        }
        Ok((runs, next))
    }

    pub async fn advance_head(
        &self,
        scope: &RunScope,
        input: &HeadUpdate,
    ) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        same_project(scope, &input.tenant_id, &input.project_id)?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_sha(&input.expected_sha)?;
        valid_sha(&input.commit_sha)?;
        let mut tx = self.pool.begin().await?;
        let prior = sqlx::query("SELECT expected_sha, commit_sha FROM head_events WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND idempotency_key = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .fetch_optional(&mut *tx).await?;
        if let Some(prior) = prior {
            if prior.get::<String, _>("expected_sha") != input.expected_sha
                || prior.get::<String, _>("commit_sha") != input.commit_sha
            {
                return Err(RunError::Conflict);
            }
            drop(tx);
            return self.get(scope).await;
        }
        let result = sqlx::query("UPDATE runs SET head_sha = ? WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND head_sha = ? AND state = 'open'")
            .bind(&input.commit_sha).bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .bind(&input.expected_sha).execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            return Err(RunError::Conflict);
        }
        sqlx::query("INSERT OR IGNORE INTO head_history (tenant_id, project_id, run_id, commit_sha) VALUES (?, ?, ?, ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.commit_sha)
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO head_events (tenant_id, project_id, run_id, idempotency_key, expected_sha, commit_sha) VALUES (?, ?, ?, ?, ?, ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .bind(&input.expected_sha).bind(&input.commit_sha).execute(&mut *tx).await?;
        Self::record_event(
            &mut tx,
            scope,
            "run.head_advanced",
            &input.idempotency_key,
            Some(&input.commit_sha),
            json!({"previous_commit_sha":input.expected_sha}),
        )
        .await?;
        tx.commit().await?;
        self.get(scope).await
    }

    pub async fn add_feedback(
        &self,
        scope: &RunScope,
        actor_id: &str,
        input: &FeedbackInput,
    ) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        same_project(scope, &input.tenant_id, &input.project_id)?;
        valid_id(actor_id, "actor_id")?;
        valid_id(&input.feedback_id, "feedback_id")?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_sha(&input.commit_sha)?;
        if input.body.trim().is_empty() || input.body.len() > 65_536 {
            return Err(RunError::Invalid("body"));
        }
        if input.line.is_some() && input.path.is_none() {
            return Err(RunError::Invalid("line"));
        }
        if let Some(path) = &input.path {
            valid_path(path)?;
        }
        let mut tx = self.pool.begin().await?;
        let run = sqlx::query(
            "SELECT state FROM runs WHERE tenant_id = ? AND project_id = ? AND run_id = ?",
        )
        .bind(&scope.tenant_id)
        .bind(&scope.project_id)
        .bind(&scope.run_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(RunError::NotFound)?;
        if run.get::<String, _>("state") != "open" {
            return Err(RunError::Conflict);
        }
        let prior = sqlx::query("SELECT feedback_id, actor_id, commit_sha, body, path, line FROM feedback WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND idempotency_key = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .fetch_optional(&mut *tx).await?;
        if let Some(prior) = prior {
            if prior.get::<String, _>("feedback_id") != input.feedback_id
                || prior.get::<String, _>("actor_id") != actor_id
                || prior.get::<String, _>("commit_sha") != input.commit_sha
                || prior.get::<String, _>("body") != input.body
                || prior.get::<Option<String>, _>("path") != input.path
                || prior.get::<Option<i64>, _>("line") != input.line.map(i64::from)
            {
                return Err(RunError::Conflict);
            }
            drop(tx);
            return self.get(scope).await;
        }
        let promoting:i64=sqlx::query_scalar("SELECT COUNT(*) FROM promotion_intents WHERE tenant_id=? AND project_id=? AND run_id=?").bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).fetch_one(&mut *tx).await?;
        if promoting != 0 {
            return Err(RunError::Conflict);
        }
        let known = sqlx::query("SELECT 1 FROM head_history WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND commit_sha = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.commit_sha)
            .fetch_optional(&mut *tx).await?.is_some();
        if !known {
            return Err(RunError::Conflict);
        }
        let result = sqlx::query("INSERT INTO feedback (tenant_id, project_id, run_id, feedback_id, idempotency_key, actor_id, commit_sha, body, path, line) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.feedback_id)
            .bind(&input.idempotency_key).bind(actor_id).bind(&input.commit_sha).bind(&input.body)
            .bind(&input.path).bind(input.line.map(i64::from)).execute(&mut *tx).await;
        match result {
            Ok(_) => {}
            Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {
                return Err(RunError::Conflict);
            }
            Err(error) => return Err(error.into()),
        }
        Self::record_event(&mut tx, scope, "run.feedback_added", &input.idempotency_key,
            Some(&input.commit_sha), json!({"feedback_id":input.feedback_id,"actor_id":actor_id,"target_commit_sha":input.commit_sha,"path":input.path,"line":input.line})).await?;
        tx.commit().await?;
        self.get(scope).await
    }

    /// Bind a feedback message to one Horde worker before calling the bridge.
    /// The binding survives a lost response and keeps the retry payload identical.
    pub async fn feedback_target(
        &self,
        scope: &RunScope,
        feedback_id: &str,
    ) -> Result<Option<String>, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        valid_id(feedback_id, "feedback_id")?;
        let row = sqlx::query("SELECT worker_id FROM feedback_targets WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND feedback_id = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(feedback_id)
            .fetch_optional(&self.pool).await?;
        Ok(row.map(|row| row.get("worker_id")))
    }

    pub async fn bind_feedback_target(
        &self,
        scope: &RunScope,
        feedback_id: &str,
        worker_id: &str,
    ) -> Result<String, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        valid_id(feedback_id, "feedback_id")?;
        valid_id(worker_id, "worker_id")?;
        sqlx::query("INSERT OR IGNORE INTO feedback_targets (tenant_id, project_id, run_id, feedback_id, worker_id) SELECT tenant_id, project_id, run_id, feedback_id, ? FROM feedback WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND feedback_id = ? AND delivery_state = 'pending'")
            .bind(worker_id).bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(feedback_id)
            .execute(&self.pool).await?;
        self.feedback_target(scope, feedback_id)
            .await?
            .ok_or(RunError::NotFound)
    }

    pub async fn mark_feedback_delivered(
        &self,
        scope: &RunScope,
        feedback_id: &str,
    ) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        valid_id(feedback_id, "feedback_id")?;
        let result = sqlx::query("UPDATE feedback SET delivery_state = 'delivered' WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND feedback_id = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(feedback_id)
            .execute(&self.pool).await?;
        if result.rows_affected() != 1 {
            return Err(RunError::NotFound);
        }
        self.get(scope).await
    }

    /// Small bounded batch for retrying durable feedback delivery after a bridge outage.
    pub async fn pending_feedback(&self, limit: i64) -> Result<Vec<(Run, Feedback)>, RunError> {
        let rows = sqlx::query("SELECT tenant_id, project_id, run_id, feedback_id FROM feedback WHERE delivery_state = 'pending' ORDER BY rowid LIMIT ?")
            .bind(limit.clamp(1, 100)).fetch_all(&self.pool).await?;
        let mut pending = Vec::with_capacity(rows.len());
        for row in rows {
            let scope = RunScope {
                tenant_id: row.get("tenant_id"),
                project_id: row.get("project_id"),
                run_id: row.get("run_id"),
            };
            let feedback_id: String = row.get("feedback_id");
            let run = self.get(&scope).await?;
            if let Some(feedback) = run
                .feedback
                .iter()
                .find(|feedback| feedback.feedback_id == feedback_id)
            {
                pending.push((run.clone(), feedback.clone()));
            }
        }
        Ok(pending)
    }

    pub async fn set_validation(
        &self,
        scope: &RunScope,
        input: &ValidationInput,
    ) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        same_project(scope, &input.tenant_id, &input.project_id)?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_id(&input.validation_id, "validation_id")?;
        valid_sha(&input.commit_sha)?;
        let mut tx = self.pool.begin().await?;
        if let Some(prior) = sqlx::query("SELECT commit_sha, validation_id FROM validation_events WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND idempotency_key = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .fetch_optional(&mut *tx).await? {
            if prior.get::<String, _>("commit_sha") != input.commit_sha
                || prior.get::<String, _>("validation_id") != input.validation_id { return Err(RunError::Conflict); }
            drop(tx);
            return self.get(scope).await;
        }
        let updated = sqlx::query("UPDATE runs SET validated_sha = ?, validation_id = ? WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND head_sha = ? AND state = 'open'")
            .bind(&input.commit_sha).bind(&input.validation_id).bind(&scope.tenant_id)
            .bind(&scope.project_id).bind(&scope.run_id).bind(&input.commit_sha)
            .execute(&mut *tx).await?;
        if updated.rows_affected() != 1 {
            return Err(RunError::Conflict);
        }
        sqlx::query("INSERT INTO validation_events (tenant_id, project_id, run_id, idempotency_key, commit_sha, validation_id) VALUES (?, ?, ?, ?, ?, ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .bind(&input.idempotency_key).bind(&input.commit_sha).bind(&input.validation_id)
            .execute(&mut *tx).await?;
        Self::record_event(
            &mut tx,
            scope,
            "run.checkpoint_validated",
            &input.idempotency_key,
            Some(&input.commit_sha),
            json!({"validation_id":input.validation_id}),
        )
        .await?;
        tx.commit().await?;
        self.get(scope).await
    }

    pub async fn set_preview(
        &self,
        scope: &RunScope,
        input: &PreviewInput,
    ) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        same_project(scope, &input.tenant_id, &input.project_id)?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_id(&input.preview_id, "preview_id")?;
        valid_sha(&input.commit_sha)?;
        valid_digest(&input.artifact_digest)?;
        let url = url::Url::parse(&input.url).map_err(|_| RunError::Invalid("url"))?;
        if url.scheme() != "https"
            && !(self.local_previews
                && url.scheme() == "http"
                && matches!(url.host_str(), Some("localhost" | "127.0.0.1")))
            || url.host_str().is_none()
            || url.username() != ""
            || url.password().is_some()
        {
            return Err(RunError::Invalid("url"));
        }
        let mut tx = self.pool.begin().await?;
        if let Some(prior) = sqlx::query("SELECT kind, commit_sha, artifact_digest, preview_id, url FROM preview_attempts WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND idempotency_key = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .fetch_optional(&mut *tx).await? {
            if prior.get::<String, _>("kind") != "ready" || prior.get::<String, _>("commit_sha") != input.commit_sha
                || prior.get::<Option<String>, _>("artifact_digest") != Some(input.artifact_digest.clone())
                || prior.get::<Option<String>, _>("preview_id") != Some(input.preview_id.clone())
                || prior.get::<Option<String>, _>("url") != Some(input.url.clone()) { return Err(RunError::Conflict); }
            drop(tx);
            return self.get(scope).await;
        }
        let result = sqlx::query("UPDATE runs SET preview_url = ?, preview_sha = ?, preview_id = ?, artifact_digest = ?, preview_failed_sha = NULL, preview_error = NULL WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND head_sha = ? AND validated_sha = ? AND state = 'open' AND (preview_url IS NULL OR preview_url = ?)")
            .bind(&input.url).bind(&input.commit_sha).bind(&input.preview_id).bind(&input.artifact_digest)
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.commit_sha)
            .bind(&input.commit_sha)
            .bind(&input.url)
            .execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            return Err(RunError::Conflict);
        }
        sqlx::query("INSERT INTO preview_attempts (tenant_id, project_id, run_id, idempotency_key, kind, commit_sha, artifact_digest, preview_id, url) VALUES (?, ?, ?, ?, 'ready', ?, ?, ?, ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .bind(&input.commit_sha).bind(&input.artifact_digest).bind(&input.preview_id).bind(&input.url).execute(&mut *tx).await?;
        Self::record_event(&mut tx, scope, "run.preview_ready", &input.idempotency_key,
            Some(&input.commit_sha), json!({"preview_id":input.preview_id,"artifact_digest":input.artifact_digest,"url":input.url,"access_state":"private"})).await?;
        tx.commit().await?;
        self.get(scope).await
    }

    pub async fn fail_preview(
        &self,
        scope: &RunScope,
        input: &PreviewFailure,
    ) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        same_project(scope, &input.tenant_id, &input.project_id)?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_sha(&input.commit_sha)?;
        if input.error.trim().is_empty() || input.error.len() > 2048 {
            return Err(RunError::Invalid("error"));
        }
        let mut tx = self.pool.begin().await?;
        if let Some(prior) = sqlx::query("SELECT kind, commit_sha, error FROM preview_attempts WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND idempotency_key = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .fetch_optional(&mut *tx).await? {
            if prior.get::<String, _>("kind") != "failed" || prior.get::<String, _>("commit_sha") != input.commit_sha
                || prior.get::<Option<String>, _>("error") != Some(input.error.clone()) { return Err(RunError::Conflict); }
            drop(tx);
            return self.get(scope).await;
        }
        let result = sqlx::query("UPDATE runs SET preview_failed_sha = ?, preview_error = ? WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND head_sha = ? AND state = 'open'")
            .bind(&input.commit_sha).bind(&input.error).bind(&scope.tenant_id).bind(&scope.project_id)
            .bind(&scope.run_id).bind(&input.commit_sha).execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            return Err(RunError::Conflict);
        }
        sqlx::query("INSERT INTO preview_attempts (tenant_id, project_id, run_id, idempotency_key, kind, commit_sha, error) VALUES (?, ?, ?, ?, 'failed', ?, ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .bind(&input.commit_sha).bind(&input.error).execute(&mut *tx).await?;
        Self::record_event(
            &mut tx,
            scope,
            "run.preview_failed",
            &input.idempotency_key,
            Some(&input.commit_sha),
            json!({"reason":input.error}),
        )
        .await?;
        tx.commit().await?;
        self.get(scope).await
    }

    /// Signs a human or explicitly granted routine-policy decision over one ready checkpoint.
    #[allow(clippy::disallowed_methods)] // An HTTP decision timestamp is not workflow execution.
    pub async fn accept(
        &self,
        scope: &RunScope,
        actor_id: &str,
        input: &AcceptanceInput,
        key: &[u8],
    ) -> Result<AcceptanceProof, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        same_project(scope, &input.tenant_id, &input.project_id)?;
        valid_id(actor_id, "actor_id")?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_id(&input.validation_id, "validation_id")?;
        valid_id(&input.preview_id, "preview_id")?;
        valid_sha(&input.commit_sha)?;
        valid_digest(&input.artifact_digest)?;
        if key.len() != 32 {
            return Err(RunError::Invalid("acceptance_key"));
        }
        let mut tx = self.pool.begin().await?;
        if let Some(prior) = sqlx::query("SELECT actor_id, commit_sha, validation_id, preview_id, artifact_digest, payload_b64, signature_hex FROM acceptances WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND idempotency_key = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .fetch_optional(&mut *tx).await? {
            if prior.get::<String, _>("actor_id") != actor_id
                || prior.get::<String, _>("commit_sha") != input.commit_sha
                || prior.get::<String, _>("validation_id") != input.validation_id
                || prior.get::<String, _>("preview_id") != input.preview_id
                || prior.get::<String, _>("artifact_digest") != input.artifact_digest { return Err(RunError::Conflict); }
            return Ok(AcceptanceProof { payload_b64: prior.get("payload_b64"), signature_hex: prior.get("signature_hex"), algorithm: "hmac-sha256".into() });
        }
        let row = sqlx::query("SELECT thread_id, brief_id, branch_ref, head_sha, validated_sha, validation_id, preview_sha, preview_id, artifact_digest, preview_error, state FROM runs WHERE tenant_id = ? AND project_id = ? AND run_id = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .fetch_optional(&mut *tx).await?.ok_or(RunError::NotFound)?;
        if row.get::<String, _>("state") != "open"
            || row.get::<String, _>("head_sha") != input.commit_sha
            || row.get::<Option<String>, _>("validated_sha") != Some(input.commit_sha.clone())
            || row.get::<Option<String>, _>("validation_id") != Some(input.validation_id.clone())
            || row.get::<Option<String>, _>("preview_sha") != Some(input.commit_sha.clone())
            || row.get::<Option<String>, _>("preview_id") != Some(input.preview_id.clone())
            || row.get::<Option<String>, _>("artifact_digest")
                != Some(input.artifact_digest.clone())
            || row.get::<Option<String>, _>("preview_error").is_some()
        {
            return Err(RunError::Conflict);
        }
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM feedback WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND (delivery_state = 'pending' OR commit_sha = ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.commit_sha)
            .fetch_one(&mut *tx).await?;
        if pending != 0 {
            return Err(RunError::Conflict);
        }
        let thread_id: String = row.get("thread_id");
        let brief_id: String = row.get("brief_id");
        let branch_ref: String = row.get("branch_ref");
        let payload = AcceptancePayload {
            tenant_id: &scope.tenant_id,
            project_id: &scope.project_id,
            thread_id: &thread_id,
            brief_id: &brief_id,
            run_id: &scope.run_id,
            branch_ref: &branch_ref,
            commit_sha: &input.commit_sha,
            validation_id: &input.validation_id,
            preview_id: &input.preview_id,
            artifact_digest: &input.artifact_digest,
            decision: "accept",
            actor_id,
            accepted_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        };
        let bytes = serde_json::to_vec(&payload).map_err(|_| RunError::Invalid("acceptance"))?;
        let proof = AcceptanceProof {
            payload_b64: base64::engine::general_purpose::STANDARD.encode(&bytes),
            signature_hex: sign_acceptance_payload(key, &bytes)?,
            algorithm: "hmac-sha256".into(),
        };
        sqlx::query("INSERT INTO acceptances (tenant_id, project_id, run_id, idempotency_key, actor_id, commit_sha, validation_id, preview_id, artifact_digest, payload_b64, signature_hex) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(&input.idempotency_key)
            .bind(actor_id).bind(&input.commit_sha).bind(&input.validation_id).bind(&input.preview_id)
            .bind(&input.artifact_digest).bind(&proof.payload_b64).bind(&proof.signature_hex)
            .execute(&mut *tx).await?;
        Self::record_event(&mut tx, scope, "run.accepted", &input.idempotency_key,
            Some(&input.commit_sha), json!({"actor_id":actor_id,"validation_id":input.validation_id,"preview_id":input.preview_id,"artifact_digest":input.artifact_digest})).await?;
        tx.commit().await?;
        Ok(proof)
    }

    pub async fn get_acceptance(
        &self,
        scope: &RunScope,
        idempotency_key: &str,
    ) -> Result<AcceptanceRecord, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        valid_id(idempotency_key, "idempotency_key")?;
        let row = sqlx::query("SELECT actor_id, commit_sha, validation_id, preview_id, artifact_digest, payload_b64, signature_hex FROM acceptances WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND idempotency_key = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id).bind(idempotency_key)
            .fetch_optional(&self.pool).await?.ok_or(RunError::NotFound)?;
        Ok(AcceptanceRecord {
            actor_id: row.get("actor_id"),
            commit_sha: row.get("commit_sha"),
            validation_id: row.get("validation_id"),
            preview_id: row.get("preview_id"),
            artifact_digest: row.get("artifact_digest"),
            proof: AcceptanceProof {
                payload_b64: row.get("payload_b64"),
                signature_hex: row.get("signature_hex"),
                algorithm: "hmac-sha256".into(),
            },
        })
    }

    /// Called only after Releases has verified that this exact digest is live and healthy.
    pub async fn close_released(
        &self,
        scope: &RunScope,
        input: &ReleaseClosure,
    ) -> Result<Run, RunError> {
        self.close_released_with_association(scope, input, None)
            .await
    }
    pub async fn close_released_with_association(
        &self,
        scope: &RunScope,
        input: &ReleaseClosure,
        association: Option<Value>,
    ) -> Result<Run, RunError> {
        valid_scope(&scope.tenant_id, &scope.project_id, &scope.run_id)?;
        same_project(scope, &input.tenant_id, &input.project_id)?;
        valid_id(&input.release_id, "release_id")?;
        valid_id(&input.idempotency_key, "idempotency_key")?;
        valid_sha(&input.commit_sha)?;
        valid_digest(&input.artifact_digest)?;
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("SELECT state, release_id, release_key, released_sha, released_digest, head_sha, preview_sha, artifact_digest FROM runs WHERE tenant_id = ? AND project_id = ? AND run_id = ?")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .fetch_optional(&mut *tx).await?.ok_or(RunError::NotFound)?;
        if row.get::<String, _>("state") == "released" {
            if row.get::<Option<String>, _>("release_id") == Some(input.release_id.clone())
                && row.get::<Option<String>, _>("release_key")
                    == Some(input.idempotency_key.clone())
                && row.get::<Option<String>, _>("released_sha") == Some(input.commit_sha.clone())
                && row.get::<Option<String>, _>("released_digest")
                    == Some(input.artifact_digest.clone())
            {
                drop(tx);
                return self.get(scope).await;
            }
            return Err(RunError::Conflict);
        }
        if row.get::<String, _>("head_sha") != input.commit_sha
            || row.get::<Option<String>, _>("preview_sha") != Some(input.commit_sha.clone())
            || row.get::<Option<String>, _>("artifact_digest")
                != Some(input.artifact_digest.clone())
        {
            return Err(RunError::Conflict);
        }
        let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM feedback WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND delivery_state = 'pending'")
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .fetch_one(&mut *tx).await?;
        if pending != 0 {
            return Err(RunError::Conflict);
        }
        sqlx::query("UPDATE runs SET state = 'released', release_id = ?, release_key = ?, released_sha = ?, released_digest = ? WHERE tenant_id = ? AND project_id = ? AND run_id = ? AND state = 'open'")
            .bind(&input.release_id).bind(&input.idempotency_key).bind(&input.commit_sha).bind(&input.artifact_digest)
            .bind(&scope.tenant_id).bind(&scope.project_id).bind(&scope.run_id)
            .execute(&mut *tx).await?;
        Self::record_event(
            &mut tx,
            scope,
            "run.released",
            &input.idempotency_key,
            Some(&input.commit_sha),
            json!({"release_id":input.release_id,"artifact_digest":input.artifact_digest,"association":association}),
        )
        .await?;
        tx.commit().await?;
        self.get(scope).await
    }
}

/// Shared wire contract with Releases: HMAC over the domain separator plus exact JSON bytes.
pub fn sign_acceptance_payload(key: &[u8], payload: &[u8]) -> Result<String, RunError> {
    if key.len() != 32 {
        return Err(RunError::Invalid("acceptance_key"));
    }
    let mut mac =
        Hmac::<Sha256>::new_from_slice(key).map_err(|_| RunError::Invalid("acceptance_key"))?;
    mac.update(b"adam-run-acceptance-v1\0");
    mac.update(payload);
    Ok(hex::encode(mac.finalize().into_bytes()))
}

fn valid_id(value: &str, field: &'static str) -> Result<(), RunError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err(RunError::Invalid(field));
    }
    Ok(())
}

fn valid_scope(tenant: &str, project: &str, run: &str) -> Result<(), RunError> {
    valid_id(tenant, "tenant_id")?;
    valid_id(project, "project_id")?;
    valid_id(run, "run_id")
}

fn same_project(scope: &RunScope, tenant: &str, project: &str) -> Result<(), RunError> {
    if scope.tenant_id != tenant || scope.project_id != project {
        return Err(RunError::Conflict);
    }
    Ok(())
}

fn valid_sha(sha: &str) -> Result<(), RunError> {
    if !matches!(sha.len(), 40 | 64) || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(RunError::Invalid("commit_sha"));
    }
    Ok(())
}

fn valid_digest(digest: &str) -> Result<(), RunError> {
    if digest.strip_prefix("sha256:").is_some_and(|hash| {
        hash.len() == 64
            && hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Ok(());
    }
    let Some((image, hex)) = digest.rsplit_once("@sha256:") else {
        return Err(RunError::Invalid("artifact_digest"));
    };
    let Some((registry, repository)) = image.split_once('/') else {
        return Err(RunError::Invalid("artifact_digest"));
    };
    if image.len() > 512
        || registry.is_empty()
        || repository.is_empty()
        || !(registry.contains('.') || registry.contains(':') || registry == "localhost")
        || !image
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/' | b':'))
        || image.contains("..")
        || image.contains("//")
        || hex.len() != 64
        || !hex.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(RunError::Invalid("artifact_digest"));
    }
    Ok(())
}

fn valid_branch(branch: &str) -> Result<(), RunError> {
    let Some(name) = branch.strip_prefix("refs/heads/") else {
        return Err(RunError::Invalid("branch_ref"));
    };
    if name.is_empty()
        || name.len() > 240
        || name.contains("..")
        || name.contains("@{")
        || name.ends_with('.')
        || name.ends_with('/')
        || name.ends_with(".lock")
        || name
            .split('/')
            .any(|part| part.is_empty() || part.starts_with('.'))
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'))
    {
        return Err(RunError::Invalid("branch_ref"));
    }
    Ok(())
}

fn valid_path(path: &str) -> Result<(), RunError> {
    if path.is_empty()
        || path.len() > 1024
        || path.starts_with('/')
        || path.contains('\\')
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(RunError::Invalid("path"));
    }
    Ok(())
}
