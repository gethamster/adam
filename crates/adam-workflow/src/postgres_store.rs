//! Postgres-backed [`WorldStore`] (the multi-worker deployment default): the same durable model
//! as [`crate::SqliteStore`], on `sqlx-postgres` so multiple worker processes can share one
//! database. Runs are claimed with `FOR UPDATE SKIP LOCKED` (workers never block each other on
//! contention) and same-run appends serialize on a per-row `FOR UPDATE` lock (the row-level
//! analogue of `SqliteStore`'s whole-database `BEGIN IMMEDIATE`). Change notifications use
//! `LISTEN`/`NOTIFY` over a dedicated connection so every store instance -- including ones in
//! other processes -- observes the same events; the worker's own poll loop
//! (`EngineConfig::poll_interval`) is the fallback when a notification is missed or the listener
//! connection is reconnecting.
//!
//! Hooks intentionally carry no DB-level "unique active token" constraint. A hook's liveness
//! ([`crate::materialize::hook_is_active`]) depends on its *owning run's* status, not on a column
//! of the `hooks` row itself, so a partial unique index keyed only on the row (e.g. `WHERE NOT
//! disposed`) would reject legitimate reuse of a token whose previous owner is a terminated,
//! never-explicitly-disposed run -- something `SqliteStore` and `MemoryStore` both allow. Instead
//! `PostgresStore` mirrors them exactly: it looks up the active owner (if any) inside the same
//! transaction as the write, with `SELECT ... FOR UPDATE` on the candidate rows so a concurrent
//! writer for the same token serializes behind it instead of racing it.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions, PgRow};
use sqlx::{PgPool, Row};
use tokio::sync::broadcast;

use crate::clock::{SharedClock, SystemClock};
use crate::error::{StructuredError, WorldError};
use crate::ids::create_run_id;
use crate::materialize::{EntityView, hook_is_active, materialize_append, materialize_run_created};
use crate::model::*;
use crate::store::*;

/// `LISTEN`/`NOTIFY` channel every `PostgresStore` against the same database shares.
const NOTIFY_CHANNEL: &str = "adam_workflow_notice";

fn storage(error: sqlx::Error) -> WorldError {
    WorldError::Storage(error.to_string())
}

fn json<T: serde::Serialize>(value: &T) -> Result<String, WorldError> {
    serde_json::to_string(value).map_err(|e| WorldError::Storage(e.to_string()))
}

fn parse<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, WorldError> {
    serde_json::from_str(text).map_err(|e| WorldError::Storage(e.to_string()))
}

fn row_to_run(row: &PgRow) -> Result<WorkflowRun, WorldError> {
    let status: String = row.try_get("status").map_err(storage)?;
    let attributes: String = row.try_get("attributes").map_err(storage)?;
    let retention: String = row.try_get("retention").map_err(storage)?;
    let input: String = row.try_get("input").map_err(storage)?;
    let output: Option<String> = row.try_get("output").map_err(storage)?;
    let error: Option<String> = row.try_get("error").map_err(storage)?;
    let execution_context: Option<String> = row.try_get("execution_context").map_err(storage)?;
    Ok(WorkflowRun {
        run_id: row.try_get("run_id").map_err(storage)?,
        deployment_id: row.try_get("deployment_id").map_err(storage)?,
        workflow_name: row.try_get("workflow_name").map_err(storage)?,
        status: RunStatus::parse(&status)
            .ok_or_else(|| WorldError::Storage(format!("invalid run status {status}")))?,
        input: parse(&input)?,
        output: output.as_deref().map(parse).transpose()?,
        error: error.as_deref().map(parse::<StructuredError>).transpose()?,
        error_code: row.try_get("error_code").map_err(storage)?,
        cancel_reason: row.try_get("cancel_reason").map_err(storage)?,
        attributes: parse::<BTreeMap<String, String>>(&attributes)?,
        execution_context: execution_context.as_deref().map(parse).transpose()?,
        spec_version: row.try_get::<i32, _>("spec_version").map_err(storage)? as u32,
        retention: RunRetention::from_attribute(Some(&retention)),
        created_at: row.try_get("created_at").map_err(storage)?,
        updated_at: row.try_get("updated_at").map_err(storage)?,
        started_at: row.try_get("started_at").map_err(storage)?,
        completed_at: row.try_get("completed_at").map_err(storage)?,
        expired_at: row.try_get("expired_at").map_err(storage)?,
        event_count: row.try_get::<i64, _>("event_count").map_err(storage)? as u64,
        retention_expires_at: row.try_get("retention_expires_at").map_err(storage)?,
    })
}

fn row_to_event(row: &PgRow) -> Result<Event, WorldError> {
    let data: String = row.try_get("data").map_err(storage)?;
    Ok(Event {
        event_id: row.try_get("event_id").map_err(storage)?,
        slot: row.try_get::<i64, _>("slot").map_err(storage)? as u64,
        run_id: row.try_get("run_id").map_err(storage)?,
        correlation_id: row.try_get("correlation_id").map_err(storage)?,
        created_at: row.try_get("created_at").map_err(storage)?,
        data: parse(&data)?,
        resume_id: row.try_get("resume_id").map_err(storage)?,
        spec_version: row.try_get::<i32, _>("spec_version").map_err(storage)? as u32,
    })
}

const RUN_COLUMNS: &str = "run_id, deployment_id, workflow_name, status, input, output, error, error_code, cancel_reason, attributes, execution_context, spec_version, retention, created_at, updated_at, started_at, completed_at, expired_at, event_count, retention_expires_at";
const EVENT_COLUMNS: &str =
    "run_id, slot, event_id, event_type, correlation_id, created_at, data, resume_id, spec_version";

/// Wire format for `NOTIFY adam_workflow_notice, '<payload>'`; kept separate from
/// [`StoreNotice`] so the on-the-wire shape does not have to track that enum's derives.
#[derive(Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum NotifyWire {
    RunEvent {
        run_id: String,
        slot: u64,
        event_type: EventType,
    },
    RunDue {
        run_id: String,
    },
    StreamChunk {
        run_id: String,
        name: String,
        index: u64,
    },
    StreamClosed {
        run_id: String,
        name: String,
    },
}

impl From<StoreNotice> for NotifyWire {
    fn from(notice: StoreNotice) -> Self {
        match notice {
            StoreNotice::RunEvent {
                run_id,
                slot,
                event_type,
            } => NotifyWire::RunEvent {
                run_id,
                slot,
                event_type,
            },
            StoreNotice::RunDue { run_id } => NotifyWire::RunDue { run_id },
            StoreNotice::StreamChunk {
                run_id,
                name,
                index,
            } => NotifyWire::StreamChunk {
                run_id,
                name,
                index,
            },
            StoreNotice::StreamClosed { run_id, name } => NotifyWire::StreamClosed { run_id, name },
        }
    }
}

impl From<NotifyWire> for StoreNotice {
    fn from(wire: NotifyWire) -> Self {
        match wire {
            NotifyWire::RunEvent {
                run_id,
                slot,
                event_type,
            } => StoreNotice::RunEvent {
                run_id,
                slot,
                event_type,
            },
            NotifyWire::RunDue { run_id } => StoreNotice::RunDue { run_id },
            NotifyWire::StreamChunk {
                run_id,
                name,
                index,
            } => StoreNotice::StreamChunk {
                run_id,
                name,
                index,
            },
            NotifyWire::StreamClosed { run_id, name } => StoreNotice::StreamClosed { run_id, name },
        }
    }
}

/// The Postgres store.
pub struct PostgresStore {
    pool: PgPool,
    notices: broadcast::Sender<StoreNotice>,
    clock: SharedClock,
    retention_ttl: chrono::Duration,
    listener: tokio::task::JoinHandle<()>,
}

impl Drop for PostgresStore {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl PostgresStore {
    /// Connects, running embedded migrations, and starts the `LISTEN` background task.
    pub async fn connect(url: &str) -> Result<Self, WorldError> {
        let options = PgConnectOptions::from_str(url).map_err(storage)?;
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect_with(options)
            .await
            .map_err(storage)?;
        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .map_err(|e| WorldError::Storage(e.to_string()))?;
        let (notices, _) = broadcast::channel(4096);
        let listener = spawn_listener(url.to_string(), notices.clone());
        Ok(Self {
            pool,
            notices,
            clock: Arc::new(SystemClock),
            retention_ttl: DEFAULT_RETENTION_TTL,
            listener,
        })
    }

    pub fn with_clock(mut self, clock: SharedClock) -> Self {
        self.clock = clock;
        self
    }

    /// Overrides how long a terminal run survives before the retention sweep may purge it.
    pub fn with_retention_ttl(mut self, ttl: chrono::Duration) -> Self {
        self.retention_ttl = ttl;
        self
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Publishes a change over `NOTIFY` so every store on this database observes it, including
    /// this process's own listener, which re-delivers it to `self.notices` -- this store's own
    /// `subscribe()` sees its writes on exactly the same path a remote process's notice takes.
    async fn publish<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
        executor: E,
        notice: StoreNotice,
    ) -> Result<(), WorldError> {
        let wire = NotifyWire::from(notice);
        let payload =
            serde_json::to_string(&wire).map_err(|e| WorldError::Storage(e.to_string()))?;
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(NOTIFY_CHANNEL)
            .bind(payload)
            .execute(executor)
            .await
            .map_err(storage)?;
        Ok(())
    }

    async fn load_run<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
        executor: E,
        run_id: &str,
        for_update: bool,
    ) -> Result<WorkflowRun, WorldError> {
        let sql = if for_update {
            format!("SELECT {RUN_COLUMNS} FROM runs WHERE run_id = $1 FOR UPDATE")
        } else {
            format!("SELECT {RUN_COLUMNS} FROM runs WHERE run_id = $1")
        };
        let row = sqlx::query(&sql)
            .bind(run_id)
            .fetch_optional(executor)
            .await
            .map_err(storage)?
            .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
        row_to_run(&row)
    }

    async fn write_run<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
        executor: E,
        run: &WorkflowRun,
        wake_at: Option<DateTime<Utc>>,
        insert: bool,
    ) -> Result<(), WorldError> {
        if insert {
            sqlx::query(
                "INSERT INTO runs (run_id, deployment_id, workflow_name, status, input, output, error, error_code, cancel_reason, attributes, execution_context, spec_version, retention, created_at, updated_at, started_at, completed_at, expired_at, event_count, retention_expires_at, wake_at, lease_worker, lease_expires_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,NULL,NULL)",
            )
            .bind(&run.run_id)
            .bind(&run.deployment_id)
            .bind(&run.workflow_name)
            .bind(run.status.as_str())
            .bind(json(&run.input)?)
            .bind(run.output.as_ref().map(json).transpose()?)
            .bind(run.error.as_ref().map(json).transpose()?)
            .bind(&run.error_code)
            .bind(&run.cancel_reason)
            .bind(json(&run.attributes)?)
            .bind(run.execution_context.as_ref().map(json).transpose()?)
            .bind(run.spec_version as i32)
            .bind(run.retention.attribute_value())
            .bind(run.created_at)
            .bind(run.updated_at)
            .bind(run.started_at)
            .bind(run.completed_at)
            .bind(run.expired_at)
            .bind(run.event_count as i64)
            .bind(run.retention_expires_at)
            .bind(wake_at)
            .execute(executor)
            .await
            .map_err(|e| {
                if e.as_database_error().is_some_and(|d| d.is_unique_violation()) {
                    WorldError::EntityConflict(format!(
                        "Workflow run \"{}\" already exists",
                        run.run_id
                    ))
                } else {
                    storage(e)
                }
            })?;
        } else {
            sqlx::query(
                "UPDATE runs SET deployment_id = $2, workflow_name = $3, status = $4, input = $5, output = $6, error = $7, error_code = $8, cancel_reason = $9, attributes = $10, execution_context = $11, spec_version = $12, retention = $13, created_at = $14, updated_at = $15, started_at = $16, completed_at = $17, expired_at = $18, event_count = $19, retention_expires_at = $20, wake_at = CASE WHEN $21::timestamptz IS NULL THEN wake_at WHEN wake_at IS NULL THEN $21 WHEN $21 < wake_at THEN $21 ELSE wake_at END WHERE run_id = $1",
            )
            .bind(&run.run_id)
            .bind(&run.deployment_id)
            .bind(&run.workflow_name)
            .bind(run.status.as_str())
            .bind(json(&run.input)?)
            .bind(run.output.as_ref().map(json).transpose()?)
            .bind(run.error.as_ref().map(json).transpose()?)
            .bind(&run.error_code)
            .bind(&run.cancel_reason)
            .bind(json(&run.attributes)?)
            .bind(run.execution_context.as_ref().map(json).transpose()?)
            .bind(run.spec_version as i32)
            .bind(run.retention.attribute_value())
            .bind(run.created_at)
            .bind(run.updated_at)
            .bind(run.started_at)
            .bind(run.completed_at)
            .bind(run.expired_at)
            .bind(run.event_count as i64)
            .bind(run.retention_expires_at)
            .bind(wake_at)
            .execute(executor)
            .await
            .map_err(storage)?;
        }
        Ok(())
    }

    async fn write_event<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
        executor: E,
        event: &Event,
    ) -> Result<(), WorldError> {
        sqlx::query(&format!(
            "INSERT INTO events ({EVENT_COLUMNS}) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)"
        ))
        .bind(&event.run_id)
        .bind(event.slot as i64)
        .bind(&event.event_id)
        .bind(event.event_type().as_str())
        .bind(&event.correlation_id)
        .bind(event.created_at)
        .bind(json(&event.data)?)
        .bind(&event.resume_id)
        .bind(event.spec_version as i32)
        .execute(executor)
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// The active hook owning `token`, locking every candidate row so a concurrent writer for
    /// the same token serializes behind this transaction (Postgres's analogue of `SqliteStore`'s
    /// whole-database `BEGIN IMMEDIATE` for this one check-then-insert).
    async fn active_token_owner(
        &self,
        tx: &mut sqlx::PgConnection,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<Hook>, WorldError> {
        let rows = sqlx::query("SELECT data, run_id FROM hooks WHERE token = $1 FOR UPDATE")
            .bind(token)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
        for row in rows {
            let data: String = row.try_get("data").map_err(storage)?;
            let hook: Hook = parse(&data)?;
            let run = Self::load_run(&mut *tx, &hook.run_id, false).await.ok();
            if hook_is_active(&hook, run.as_ref(), now) {
                return Ok(Some(hook));
            }
        }
        Ok(None)
    }
}

/// Runs the `LISTEN` loop on a dedicated connection, forwarding every notification into
/// `notices`. Reconnects with a short backoff on error; the worker's own poll loop covers the
/// gap while it is down.
fn spawn_listener(
    url: String,
    notices: broadcast::Sender<StoreNotice>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match PgListener::connect(&url).await {
                Ok(mut listener) => {
                    if let Err(error) = listener.listen(NOTIFY_CHANNEL).await {
                        tracing::warn!(%error, "adam-workflow: postgres LISTEN failed, retrying");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                    loop {
                        match listener.recv().await {
                            Ok(notification) => {
                                if let Ok(wire) =
                                    serde_json::from_str::<NotifyWire>(notification.payload())
                                {
                                    let _ = notices.send(wire.into());
                                }
                            }
                            Err(error) => {
                                tracing::warn!(%error, "adam-workflow: postgres listener connection lost, reconnecting");
                                break;
                            }
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "adam-workflow: postgres LISTEN connect failed, retrying");
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
}

impl WorldStore for PostgresStore {
    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            let now = self.clock.now();
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let result = match run_id {
                None => {
                    let run_id = params.run_id.clone().unwrap_or_else(create_run_id);
                    let (event, run) = materialize_run_created(&request, run_id, now)?;
                    Self::write_run(&mut *tx, &run, Some(now), true).await?;
                    Self::write_event(&mut *tx, &event).await?;
                    EventResult {
                        event,
                        skipped: Vec::new(),
                        run,
                        step: None,
                        hook: None,
                        wait: None,
                    }
                }
                Some(run_id) => {
                    // Locks the run row for the rest of this transaction: concurrent appends to
                    // the same run serialize here, the row-level analogue of SqliteStore's
                    // database-wide `BEGIN IMMEDIATE`.
                    let run = Self::load_run(&mut *tx, run_id, true).await?;
                    let correlation = request.correlation_id.clone();
                    let step = match &correlation {
                        Some(id) => {
                            sqlx::query("SELECT data FROM steps WHERE run_id = $1 AND step_id = $2")
                                .bind(run_id)
                                .bind(id)
                                .fetch_optional(&mut *tx)
                                .await
                                .map_err(storage)?
                                .map(|row| {
                                    row.try_get::<String, _>("data")
                                        .map_err(storage)
                                        .and_then(|d| parse::<Step>(&d))
                                })
                                .transpose()?
                        }
                        None => None,
                    };
                    let hook = match &correlation {
                        Some(id) => sqlx::query("SELECT data FROM hooks WHERE hook_id = $1")
                            .bind(id)
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(storage)?
                            .map(|row| {
                                row.try_get::<String, _>("data")
                                    .map_err(storage)
                                    .and_then(|d| parse::<Hook>(&d))
                            })
                            .transpose()?,
                        None => None,
                    };
                    let wait = match &correlation {
                        Some(id) => {
                            sqlx::query("SELECT data FROM waits WHERE run_id = $1 AND wait_id = $2")
                                .bind(run_id)
                                .bind(id)
                                .fetch_optional(&mut *tx)
                                .await
                                .map_err(storage)?
                                .map(|row| {
                                    row.try_get::<String, _>("data")
                                        .map_err(storage)
                                        .and_then(|d| parse::<Wait>(&d))
                                })
                                .transpose()?
                        }
                        None => None,
                    };
                    let token_owner = match &request.data {
                        EventData::HookCreated { token, .. } => {
                            self.active_token_owner(&mut tx, token, now).await?
                        }
                        _ => None,
                    };
                    let existing_resume_event = match &request.resume_id {
                        Some(resume_id) => sqlx::query(&format!(
                            "SELECT {EVENT_COLUMNS} FROM events WHERE run_id = $1 AND resume_id = $2 ORDER BY slot LIMIT 1"
                        ))
                        .bind(run_id)
                        .bind(resume_id)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(storage)?
                        .map(|row| row_to_event(&row))
                        .transpose()?,
                        None => None,
                    };
                    let view = EntityView {
                        run: run.clone(),
                        step,
                        hook,
                        token_owner,
                        wait,
                        existing_resume_event,
                    };
                    let materialized = materialize_append(view, request, now, self.retention_ttl)?;
                    if materialized.deduplicated {
                        tx.commit().await.map_err(storage)?;
                        return Ok(EventResult {
                            event: materialized.event,
                            skipped: Vec::new(),
                            run,
                            step: None,
                            hook: None,
                            wait: None,
                        });
                    }
                    Self::write_run(&mut *tx, &materialized.run, materialized.wake_at, false)
                        .await?;
                    Self::write_event(&mut *tx, &materialized.event).await?;
                    if let Some(step) = &materialized.step {
                        sqlx::query("INSERT INTO steps (run_id, step_id, data) VALUES ($1, $2, $3) ON CONFLICT(run_id, step_id) DO UPDATE SET data = excluded.data")
                            .bind(run_id)
                            .bind(&step.step_id)
                            .bind(json(step)?)
                            .execute(&mut *tx)
                            .await
                            .map_err(storage)?;
                    }
                    if let Some(hook) = &materialized.hook {
                        sqlx::query("INSERT INTO hooks (hook_id, run_id, token, data) VALUES ($1, $2, $3, $4) ON CONFLICT(hook_id) DO UPDATE SET data = excluded.data")
                            .bind(&hook.hook_id)
                            .bind(&hook.run_id)
                            .bind(&hook.token)
                            .bind(json(hook)?)
                            .execute(&mut *tx)
                            .await
                            .map_err(storage)?;
                    }
                    if let Some(wait) = &materialized.wait {
                        sqlx::query("INSERT INTO waits (run_id, wait_id, data) VALUES ($1, $2, $3) ON CONFLICT(run_id, wait_id) DO UPDATE SET data = excluded.data")
                            .bind(run_id)
                            .bind(&wait.wait_id)
                            .bind(json(wait)?)
                            .execute(&mut *tx)
                            .await
                            .map_err(storage)?;
                    }
                    let skipped = match params.event_count {
                        Some(count) if count + 1 < materialized.event.slot => {
                            let rows = sqlx::query(&format!(
                                "SELECT {EVENT_COLUMNS} FROM events WHERE run_id = $1 AND slot > $2 AND slot < $3 ORDER BY slot"
                            ))
                            .bind(run_id)
                            .bind(count as i64)
                            .bind(materialized.event.slot as i64)
                            .fetch_all(&mut *tx)
                            .await
                            .map_err(storage)?;
                            rows.iter()
                                .map(row_to_event)
                                .collect::<Result<Vec<_>, _>>()?
                        }
                        _ => Vec::new(),
                    };
                    EventResult {
                        event: materialized.event,
                        skipped,
                        run: materialized.run,
                        step: materialized.step,
                        hook: materialized.hook,
                        wait: materialized.wait,
                    }
                }
            };
            Self::publish(
                &mut *tx,
                StoreNotice::RunEvent {
                    run_id: result.run.run_id.clone(),
                    slot: result.event.slot,
                    event_type: result.event.event_type(),
                },
            )
            .await?;
            let also_due = matches!(
                result.event.event_type(),
                EventType::RunCreated | EventType::HookReceived | EventType::RunCancelled
            );
            if also_due {
                Self::publish(
                    &mut *tx,
                    StoreNotice::RunDue {
                        run_id: result.run.run_id.clone(),
                    },
                )
                .await?;
            }
            tx.commit().await.map_err(storage)?;
            Ok(result)
        })
    }

    fn list_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        Box::pin(async move {
            let run = Self::load_run(&self.pool, run_id, false).await?;
            if run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            let rows = sqlx::query(&format!(
                "SELECT {EVENT_COLUMNS} FROM events WHERE run_id = $1 AND slot > $2 ORDER BY slot LIMIT $3"
            ))
            .bind(run_id)
            .bind(after_slot as i64)
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
            rows.iter().map(row_to_event).collect()
        })
    }

    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        Box::pin(async move {
            let run = Self::load_run(&self.pool, run_id, false).await?;
            if run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            Ok(run)
        })
    }

    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>> {
        Box::pin(async move {
            let limit = if params.limit == 0 { 50 } else { params.limit };
            let rows = sqlx::query(&format!(
                "SELECT {RUN_COLUMNS} FROM runs WHERE expired_at IS NULL ORDER BY created_at DESC, run_id DESC"
            ))
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
            let mut runs = Vec::new();
            for row in &rows {
                let run = row_to_run(row)?;
                if params
                    .workflow_name
                    .as_deref()
                    .is_some_and(|name| run.workflow_name != name)
                {
                    continue;
                }
                if params.status.is_some_and(|status| run.status != status) {
                    continue;
                }
                if params
                    .deployment_id
                    .as_deref()
                    .is_some_and(|id| run.deployment_id != id)
                {
                    continue;
                }
                runs.push(run);
            }
            let start = match &params.cursor {
                Some(cursor) => runs
                    .iter()
                    .position(|run| &run.run_id == cursor)
                    .map_or(runs.len(), |i| i + 1),
                None => 0,
            };
            let page: Vec<WorkflowRun> = runs.iter().skip(start).take(limit).cloned().collect();
            let has_more = runs.len() > start + page.len();
            Ok(Page {
                cursor: if has_more {
                    page.last().map(|run| run.run_id.clone())
                } else {
                    None
                },
                data: page,
                has_more,
            })
        })
    }

    fn wait_for_terminal_status<'a>(
        &'a self,
        run_id: &'a str,
        timeout: Duration,
    ) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        Box::pin(async move {
            let mut notices = self.subscribe();
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let run = self.get_run(run_id).await?;
                if run.is_terminal() {
                    return Ok(run);
                }
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => return self.get_run(run_id).await,
                    notice = notices.recv() => match notice {
                        Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return self.get_run(run_id).await,
                    }
                }
            }
        })
    }

    fn set_attributes<'a>(
        &'a self,
        run_id: &'a str,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> BoxFuture<'a, StoreResult<BTreeMap<String, String>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let mut run = Self::load_run(&mut *tx, run_id, true).await?;
            let mut merged = run.attributes.clone();
            apply_attribute_changes(&mut merged, &changes);
            validate_attribute_changes(&changes, allow_reserved, merged.len())
                .map_err(WorldError::InvalidRequest)?;
            run.attributes = merged.clone();
            run.updated_at = self.clock.now();
            Self::write_run(&mut *tx, &run, None, false).await?;
            tx.commit().await.map_err(storage)?;
            Ok(merged)
        })
    }

    fn get_step<'a>(
        &'a self,
        run_id: &'a str,
        step_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Step>> {
        Box::pin(async move {
            let row = sqlx::query("SELECT data FROM steps WHERE run_id = $1 AND step_id = $2")
                .bind(run_id)
                .bind(step_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(storage)?
                .ok_or_else(|| WorldError::StepNotFound {
                    run_id: run_id.to_string(),
                    step_id: step_id.to_string(),
                })?;
            parse(&row.try_get::<String, _>("data").map_err(storage)?)
        })
    }

    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>> {
        Box::pin(async move {
            let rows = sqlx::query("SELECT data FROM steps WHERE run_id = $1 ORDER BY step_id")
                .bind(run_id)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            rows.iter()
                .map(|row| parse(&row.try_get::<String, _>("data").map_err(storage)?))
                .collect()
        })
    }

    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        Box::pin(async move {
            let row = sqlx::query("SELECT data FROM hooks WHERE hook_id = $1")
                .bind(hook_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(storage)?
                .ok_or_else(|| WorldError::HookNotFound(hook_id.to_string()))?;
            parse(&row.try_get::<String, _>("data").map_err(storage)?)
        })
    }

    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        Box::pin(async move {
            let now = self.clock.now();
            let rows = sqlx::query("SELECT data, run_id FROM hooks WHERE token = $1")
                .bind(token)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            for row in rows {
                let data: String = row.try_get("data").map_err(storage)?;
                let hook: Hook = parse(&data)?;
                let run = self.get_run(&hook.run_id).await.ok();
                if hook_is_active(&hook, run.as_ref(), now) {
                    return Ok(hook);
                }
            }
            Err(WorldError::HookNotFound(token.to_string()))
        })
    }

    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>> {
        Box::pin(async move {
            let rows = sqlx::query("SELECT data FROM hooks WHERE run_id = $1 ORDER BY hook_id")
                .bind(run_id)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            rows.iter()
                .map(|row| parse(&row.try_get::<String, _>("data").map_err(storage)?))
                .collect()
        })
    }

    fn list_waits<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Wait>>> {
        Box::pin(async move {
            let rows = sqlx::query("SELECT data FROM waits WHERE run_id = $1 ORDER BY wait_id")
                .bind(run_id)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            rows.iter()
                .map(|row| parse(&row.try_get::<String, _>("data").map_err(storage)?))
                .collect()
        })
    }

    fn stream_write<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            if let Ok(run) = Self::load_run(&mut *tx, run_id, false).await
                && run.expired_at.is_some()
            {
                return Err(WorldError::StreamExpired {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                });
            }
            let row = sqlx::query(
                "SELECT closed, chunk_count FROM streams WHERE run_id = $1 AND name = $2 FOR UPDATE",
            )
            .bind(run_id)
            .bind(name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
            let (closed, count) = match row {
                Some(row) => (
                    row.try_get::<bool, _>("closed").map_err(storage)?,
                    row.try_get::<i64, _>("chunk_count").map_err(storage)? as u64,
                ),
                None => (false, 0),
            };
            if closed {
                return Err(WorldError::EntityConflict(format!(
                    "Stream \"{name}\" of run \"{run_id}\" is closed"
                )));
            }
            let first = count;
            let mut index = count;
            for chunk in &chunks {
                sqlx::query(
                    "INSERT INTO stream_chunks (run_id, name, idx, bytes) VALUES ($1, $2, $3, $4)",
                )
                .bind(run_id)
                .bind(name)
                .bind(index as i64)
                .bind(chunk.as_ref())
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
                index += 1;
            }
            sqlx::query("INSERT INTO streams (run_id, name, closed, chunk_count) VALUES ($1, $2, false, $3) ON CONFLICT(run_id, name) DO UPDATE SET chunk_count = excluded.chunk_count")
                .bind(run_id)
                .bind(name)
                .bind(index as i64)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            for i in first..index {
                Self::publish(
                    &mut *tx,
                    StoreNotice::StreamChunk {
                        run_id: run_id.to_string(),
                        name: name.to_string(),
                        index: i,
                    },
                )
                .await?;
            }
            tx.commit().await.map_err(storage)?;
            Ok(first)
        })
    }

    fn stream_close<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            sqlx::query("INSERT INTO streams (run_id, name, closed, chunk_count) VALUES ($1, $2, true, 0) ON CONFLICT(run_id, name) DO UPDATE SET closed = true")
                .bind(run_id)
                .bind(name)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            Self::publish(
                &mut *tx,
                StoreNotice::StreamClosed {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                },
            )
            .await?;
            tx.commit().await.map_err(storage)?;
            Ok(())
        })
    }

    fn stream_info<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<StreamInfo>> {
        Box::pin(async move {
            if let Ok(run) = Self::load_run(&self.pool, run_id, false).await
                && run.expired_at.is_some()
            {
                return Err(WorldError::StreamExpired {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                });
            }
            let row = sqlx::query(
                "SELECT closed, chunk_count FROM streams WHERE run_id = $1 AND name = $2",
            )
            .bind(run_id)
            .bind(name)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
            Ok(match row {
                Some(row) => StreamInfo {
                    tail_index: row.try_get::<i64, _>("chunk_count").map_err(storage)? - 1,
                    done: row.try_get::<bool, _>("closed").map_err(storage)?,
                },
                None => StreamInfo {
                    tail_index: -1,
                    done: false,
                },
            })
        })
    }

    fn stream_chunks<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        start_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<StreamChunks>> {
        Box::pin(async move {
            let info = self.stream_info(run_id, name).await?;
            let rows = sqlx::query("SELECT bytes FROM stream_chunks WHERE run_id = $1 AND name = $2 AND idx >= $3 ORDER BY idx LIMIT $4")
                .bind(run_id)
                .bind(name)
                .bind(start_index as i64)
                .bind(limit as i64)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            let chunks: Vec<Bytes> = rows
                .iter()
                .map(|row| {
                    row.try_get::<Vec<u8>, _>("bytes")
                        .map(Bytes::from)
                        .map_err(storage)
                })
                .collect::<Result<_, _>>()?;
            let total = (info.tail_index + 1) as u64;
            Ok(StreamChunks {
                done: info.done && start_index + limit as u64 >= total,
                chunks,
                start_index,
            })
        })
    }

    fn list_streams<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        Box::pin(async move {
            let rows = sqlx::query("SELECT name FROM streams WHERE run_id = $1")
                .bind(run_id)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            rows.iter()
                .map(|row| row.try_get::<String, _>("name").map_err(storage))
                .collect()
        })
    }

    fn claim_due_runs<'a>(
        &'a self,
        worker_id: &'a str,
        deployment_id: Option<&'a str>,
        now: DateTime<Utc>,
        lease_ms: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<RunLease>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            // `SKIP LOCKED` means concurrent workers never block each other here: each gets a
            // disjoint set of due runs instead of queuing behind a lock.
            let rows = sqlx::query(
                "SELECT run_id FROM runs WHERE expired_at IS NULL AND status IN ('pending', 'running') AND (lease_expires_at IS NULL OR lease_expires_at <= $1) AND ((wake_at IS NOT NULL AND wake_at <= $1) OR lease_expires_at IS NOT NULL) AND ($2::text IS NULL OR deployment_id = $2) ORDER BY wake_at LIMIT $3 FOR UPDATE SKIP LOCKED",
            )
            .bind(now)
            .bind(deployment_id)
            .bind(limit as i64)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
            let run_ids: Vec<String> = rows
                .iter()
                .map(|row| row.try_get::<String, _>("run_id").map_err(storage))
                .collect::<Result<_, _>>()?;
            if run_ids.is_empty() {
                tx.commit().await.map_err(storage)?;
                return Ok(Vec::new());
            }
            let expires_at = now + chrono::Duration::milliseconds(lease_ms);
            sqlx::query(
                "UPDATE runs SET lease_worker = $1, lease_expires_at = $2, wake_at = NULL WHERE run_id = ANY($3)",
            )
            .bind(worker_id)
            .bind(expires_at)
            .bind(&run_ids)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            tx.commit().await.map_err(storage)?;
            Ok(run_ids
                .into_iter()
                .map(|run_id| RunLease {
                    run_id,
                    worker_id: worker_id.to_string(),
                    expires_at,
                })
                .collect())
        })
    }

    fn claim_run<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<Option<RunLease>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let run = Self::load_run(&mut *tx, run_id, true).await?;
            if run.is_terminal() || run.expired_at.is_some() {
                return Ok(None);
            }
            let row =
                sqlx::query("SELECT lease_worker, lease_expires_at FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
            let owner: Option<String> = row.try_get("lease_worker").map_err(storage)?;
            let expires: Option<DateTime<Utc>> =
                row.try_get("lease_expires_at").map_err(storage)?;
            if owner.as_deref().is_some_and(|o| o != worker_id) && expires.is_some_and(|e| e > now)
            {
                return Ok(None);
            }
            let expires_at = now + chrono::Duration::milliseconds(lease_ms);
            sqlx::query(
                "UPDATE runs SET lease_worker = $1, lease_expires_at = $2, wake_at = NULL WHERE run_id = $3",
            )
            .bind(worker_id)
            .bind(expires_at)
            .bind(run_id)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            tx.commit().await.map_err(storage)?;
            Ok(Some(RunLease {
                run_id: run_id.to_string(),
                worker_id: worker_id.to_string(),
                expires_at,
            }))
        })
    }

    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        Box::pin(async move {
            let expires_at = now + chrono::Duration::milliseconds(lease_ms);
            let result = sqlx::query(
                "UPDATE runs SET lease_expires_at = $1 WHERE run_id = $2 AND lease_worker = $3 AND lease_expires_at > $4",
            )
            .bind(expires_at)
            .bind(run_id)
            .bind(worker_id)
            .bind(now)
            .execute(&self.pool)
            .await
            .map_err(storage)?;
            Ok(result.rows_affected() == 1)
        })
    }

    fn release_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let now = self.clock.now();
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let Ok(run) = Self::load_run(&mut *tx, run_id, true).await else {
                return Ok(());
            };
            // Events the worker never saw mean the run must run again right away.
            let next_wake = if run.event_count > seen_event_count {
                Some(now)
            } else {
                wake_at
            };
            sqlx::query("UPDATE runs SET lease_worker = NULL, lease_expires_at = NULL, wake_at = $3 WHERE run_id = $1 AND (lease_worker = $2 OR lease_worker IS NULL)")
                .bind(run_id)
                .bind(worker_id)
                .bind(next_wake)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            if next_wake.is_some_and(|at| at <= now) {
                Self::publish(
                    &mut *tx,
                    StoreNotice::RunDue {
                        run_id: run_id.to_string(),
                    },
                )
                .await?;
            }
            tx.commit().await.map_err(storage)?;
            Ok(())
        })
    }

    fn wake_run<'a>(
        &'a self,
        run_id: &'a str,
        at: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let result = sqlx::query("UPDATE runs SET wake_at = CASE WHEN wake_at IS NULL OR $2 < wake_at THEN $2 ELSE wake_at END WHERE run_id = $1")
                .bind(run_id)
                .bind(at)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            if result.rows_affected() == 0 {
                return Err(WorldError::RunNotFound(run_id.to_string()));
            }
            Self::publish(
                &mut *tx,
                StoreNotice::RunDue {
                    run_id: run_id.to_string(),
                },
            )
            .await?;
            tx.commit().await.map_err(storage)?;
            Ok(())
        })
    }

    fn list_retention_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        Box::pin(async move {
            let rows = sqlx::query("SELECT run_id FROM runs WHERE expired_at IS NULL AND retention_expires_at IS NOT NULL AND retention_expires_at <= $1 ORDER BY retention_expires_at LIMIT $2")
                .bind(now)
                .bind(limit as i64)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            rows.iter()
                .map(|row| row.try_get::<String, _>("run_id").map_err(storage))
                .collect()
        })
    }

    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            sqlx::query(
                "UPDATE runs SET expired_at = $1, input = 'null', output = NULL WHERE run_id = $2",
            )
            .bind(now)
            .bind(run_id)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            for table in [
                "events",
                "steps",
                "waits",
                "hooks",
                "streams",
                "stream_chunks",
            ] {
                sqlx::query(&format!("DELETE FROM {table} WHERE run_id = $1"))
                    .bind(run_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
            }
            tx.commit().await.map_err(storage)?;
            Ok(())
        })
    }

    fn subscribe(&self) -> broadcast::Receiver<StoreNotice> {
        self.notices.subscribe()
    }
}
