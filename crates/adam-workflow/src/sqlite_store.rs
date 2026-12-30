//! SQLite-backed [`WorldStore`] (the single-binary default). Every append runs in one
//! `BEGIN IMMEDIATE` transaction, so a lost race leaves nothing behind.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow, SqliteSynchronous,
};
use sqlx::{Row, SqliteConnection, SqlitePool};
use tokio::sync::{Semaphore, broadcast};

use crate::clock::{SharedClock, SystemClock};
use crate::error::{StructuredError, WorldError};
use crate::ids::create_run_id;
use crate::materialize::{
    EntityView, hook_is_active, materialize_append, materialize_run_created, materialize_start_hook,
};
use crate::model::*;
use crate::retained::RetainedRuns;
use crate::sqlite_journal_values as journal_values;
use crate::store::*;

#[path = "sqlite_session_cursor.rs"]
mod session_cursor_store;
#[path = "sqlite_session_projection.rs"]
mod session_projection_store;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    deployment_id TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    status TEXT NOT NULL,
    input TEXT NOT NULL,
    output TEXT,
    error TEXT,
    error_code TEXT,
    cancel_reason TEXT,
    attributes TEXT NOT NULL,
    execution_context TEXT,
    spec_version INTEGER NOT NULL,
    retention TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    started_at TEXT,
    completed_at TEXT,
    expired_at TEXT,
    event_count INTEGER NOT NULL,
    wake_at TEXT,
    lease_worker TEXT,
    lease_expires_at TEXT,
    lease_generation TEXT,
    retention_expires_at TEXT
);
CREATE INDEX IF NOT EXISTS runs_due ON runs(status, wake_at);
CREATE INDEX IF NOT EXISTS runs_created ON runs(created_at);
CREATE INDEX IF NOT EXISTS runs_retention_due ON runs(retention_expires_at) WHERE retention_expires_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS events (
    run_id TEXT NOT NULL,
    slot INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    correlation_id TEXT,
    created_at TEXT NOT NULL,
    data TEXT NOT NULL,
    resume_id TEXT,
    spec_version INTEGER NOT NULL,
    PRIMARY KEY (run_id, slot)
);
CREATE INDEX IF NOT EXISTS events_resume ON events(run_id, resume_id);
CREATE INDEX IF NOT EXISTS events_source ON events(run_id, correlation_id, event_type);
CREATE INDEX IF NOT EXISTS events_identity ON events(run_id, event_id);
CREATE TABLE IF NOT EXISTS steps (
    run_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (run_id, step_id)
);
CREATE TABLE IF NOT EXISTS hooks (
    hook_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    token TEXT NOT NULL,
    data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS hooks_token ON hooks(token);
CREATE INDEX IF NOT EXISTS hooks_run ON hooks(run_id);
CREATE TABLE IF NOT EXISTS waits (
    run_id TEXT NOT NULL,
    wait_id TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (run_id, wait_id)
);
CREATE TABLE IF NOT EXISTS streams (
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    closed INTEGER NOT NULL DEFAULT 0,
    chunk_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, name)
);
CREATE TABLE IF NOT EXISTS worker_claims (
    worker_id TEXT PRIMARY KEY,
    deployments TEXT,
    seen_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stream_chunks (
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    idx INTEGER NOT NULL,
    bytes BLOB NOT NULL,
    PRIMARY KEY (run_id, name, idx)
);
-- Coverage is maintained with the stream write, not rebuilt when a Session resumes.
-- Existing runs deliberately have no marker and retain the verified legacy reader.
CREATE TABLE IF NOT EXISTS session_call_streams (
    run_id TEXT PRIMARY KEY
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_uncovered_call_chunks (
    run_id TEXT NOT NULL,
    idx INTEGER NOT NULL,
    PRIMARY KEY (run_id, idx)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS session_call_stream_created AFTER INSERT ON runs
BEGIN
    INSERT INTO session_call_streams(run_id) VALUES(NEW.run_id);
END;
CREATE TRIGGER IF NOT EXISTS session_call_chunk_inserted AFTER INSERT ON stream_chunks
WHEN NEW.name = 'default' AND CASE WHEN json_valid(CAST(NEW.bytes AS TEXT))
 THEN json_extract(CAST(NEW.bytes AS TEXT), '$.type') IN
 ('actions.requested','action.result','action.input.appended','action.partial')
 ELSE 1 END
BEGIN
    INSERT OR IGNORE INTO session_uncovered_call_chunks(run_id,idx)
    VALUES(NEW.run_id,NEW.idx);
END;
-- Out-of-contract mutation can deny coverage, never restore it.
CREATE TRIGGER IF NOT EXISTS session_call_chunk_changed AFTER UPDATE ON stream_chunks
WHEN OLD.name = 'default' OR NEW.name = 'default'
BEGIN
    INSERT OR IGNORE INTO session_uncovered_call_chunks(run_id,idx) VALUES(OLD.run_id,-1);
    INSERT OR IGNORE INTO session_uncovered_call_chunks(run_id,idx) VALUES(NEW.run_id,-1);
END;
CREATE TRIGGER IF NOT EXISTS session_call_chunk_deleted AFTER DELETE ON stream_chunks
WHEN OLD.name = 'default'
BEGIN
    INSERT OR IGNORE INTO session_uncovered_call_chunks(run_id,idx) VALUES(OLD.run_id,-1);
END;
"#;

/// The SQLite store.
pub struct SqliteStore {
    #[cfg(feature = "test-seams")]
    stream_read_bytes: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub(crate) publication_replay_reads: std::sync::atomic::AtomicUsize,
    pool: SqlitePool,
    notices: broadcast::Sender<StoreNotice>,
    clock: SharedClock,
    retention_ttl: chrono::Duration,
    /// Serializes every `BEGIN IMMEDIATE` writer in-process instead of letting up to
    /// `max_connections` pooled connections race SQLite's single OS-level write lock.
    ///
    /// SQLite allows only one writer at a time; racing several pooled connections for
    /// `BEGIN IMMEDIATE` leaves the loser's wait arbitrated by SQLite's busy handler, which is
    /// not FIFO. Under the nested-resume shape a hook resume (`resume_hook_with_id`) can trigger
    /// — answering a proxied child's HITL request appends an event to the child's run, which
    /// notifies the worker, which concurrently drives *another* run's own append — a losing
    /// writer can keep losing the busy-handler race to newer arrivals indefinitely, which looks
    /// exactly like a hang from the outside even though every individual `busy_timeout` wait is
    /// bounded. A single async permit (tokio's semaphore is FIFO) makes every writer queue in
    /// arrival order and always win the SQLite write lock on its first attempt once it holds the
    /// permit, so `busy_timeout`/SQLITE_BUSY never has anything left to arbitrate.
    write_lock: Arc<Semaphore>,
    /// For [`SqliteStore::in_memory`]: the private directory holding its throwaway database
    /// file, removed when the last clone of the store is dropped.
    _scratch: Option<Arc<tempfile::TempDir>>,
    /// Per run, the private journal records this store instance already verified, with the
    /// SHA-256 digest of the last one and its incrementally folded terminal state. A read reuses
    /// them only while that record is unchanged.
    /// Like the event and step caches, it holds a run until the run ends (see
    /// [`WorldStore::release_run_caches`]), within a byte budget.
    journal_prefixes: Arc<parking_lot::Mutex<RetainedRuns<String, JournalPrefix>>>,
    /// Per run, the non-step Session control/lifecycle events this store instance already parsed
    /// for Session journal checks.
    event_prefixes: Arc<parking_lot::Mutex<RetainedRuns<String, Arc<Vec<Event>>>>>,
    /// Per run, each step decoded from its exact stored encoding (see [`Self::run_steps_shared`]).
    step_memo: Arc<parking_lot::Mutex<RetainedRuns<String, StepMemo>>>,
    /// Runs whose caches were released because they ended, so a read that took an entry before
    /// the release does not keep it again. Bounded; an ended run is never read again.
    ended_runs: Arc<parking_lot::Mutex<RetainedRuns<String, ()>>>,
}

/// Ended runs remembered so their caches are not kept again.
const MAX_ENDED_RUNS: usize = 4096;

/// Each decoded step, by its exact stored encoding, with the bytes it holds in memory.
type StepMemo = std::collections::HashMap<(String, i64), (Arc<Step>, usize)>;

/// Runs whose verified journal, parsed events or decoded steps one store instance keeps.
const MAX_KEPT_RUNS: usize = 256;

/// The most journal bytes one store instance keeps verified across all runs. Each record of a
/// long session repeats its turn's step input, so a run's journal can reach hundreds of MB.
const MAX_KEPT_JOURNAL_BYTES: usize = if cfg!(test) { 1 << 20 } else { 256 << 20 };

/// The most bytes of parsed events, and of decoded steps, one store instance keeps.
const MAX_KEPT_EVENT_BYTES: usize = if cfg!(test) { 1 << 20 } else { 64 << 20 };
const MAX_KEPT_STEP_BYTES: usize = if cfg!(test) { 1 << 20 } else { 64 << 20 };

/// Journal records a read fetches from storage at a time.
const JOURNAL_RECORDS_PER_PAGE: i64 = 16;

/// SQL filter for events that Session journal folding and validation read without `ready.sources`.
const SESSION_CONTROL_EVENT_FILTER: &str = "event_type NOT IN ('step_created', 'step_started', 'step_completed', 'step_failed', 'step_retrying')";

struct JournalPrefix {
    records: Arc<Vec<SessionJournalRecord>>,
    keys: std::collections::HashSet<PublicationKey>,
    last_record_sha256: [u8; 32],
    terminal: Option<SessionTerminalState>,
    folded_len: usize,
}

fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(bytes);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// What a verified journal prefix holds, as [`SessionJournalRecord::retained_bytes`] counts it.
fn journal_bytes(records: &[SessionJournalRecord]) -> usize {
    records
        .iter()
        .map(SessionJournalRecord::retained_bytes)
        .sum::<usize>()
        + 32
}

fn storage(error: sqlx::Error) -> WorldError {
    WorldError::Storage(error.to_string())
}

async fn rollback_publication_write(
    tx: sqlx::Transaction<'_, sqlx::Sqlite>,
    error: sqlx::Error,
) -> WorldError {
    let physical_io = matches!(&error, sqlx::Error::Io(_))
        || error
            .as_database_error()
            .and_then(|error| error.code())
            .and_then(|code| code.parse::<u32>().ok())
            .is_some_and(|code| matches!(code & 0xff, 5 | 6 | 10 | 13));
    let original = error.to_string();
    match tx.rollback().await {
        Ok(()) if physical_io => WorldError::PublicationWriteNotCommitted(original),
        Ok(()) => WorldError::Storage(original),
        Err(cleanup) => WorldError::Storage(format!(
            "{original}; publication rollback was not confirmed: {cleanup}"
        )),
    }
}

fn json<T: serde::Serialize>(value: &T) -> Result<String, WorldError> {
    serde_json::to_string(value).map_err(|e| WorldError::Storage(e.to_string()))
}

fn parse<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, WorldError> {
    serde_json::from_str(text).map_err(|e| WorldError::Storage(e.to_string()))
}

fn ts(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

fn opt_ts(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(ts)
}

fn parse_ts(value: &str) -> Result<DateTime<Utc>, WorldError> {
    DateTime::parse_from_rfc3339(value)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| WorldError::Storage(e.to_string()))
}

fn parse_opt_ts(value: Option<String>) -> Result<Option<DateTime<Utc>>, WorldError> {
    value.as_deref().map(parse_ts).transpose()
}

fn row_to_run(row: &SqliteRow) -> Result<WorkflowRun, WorldError> {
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
        spec_version: row.try_get::<i64, _>("spec_version").map_err(storage)? as u32,
        retention: RunRetention::from_attribute(Some(&retention)),
        created_at: parse_ts(&row.try_get::<String, _>("created_at").map_err(storage)?)?,
        updated_at: parse_ts(&row.try_get::<String, _>("updated_at").map_err(storage)?)?,
        started_at: parse_opt_ts(row.try_get("started_at").map_err(storage)?)?,
        completed_at: parse_opt_ts(row.try_get("completed_at").map_err(storage)?)?,
        expired_at: parse_opt_ts(row.try_get("expired_at").map_err(storage)?)?,
        event_count: row.try_get::<i64, _>("event_count").map_err(storage)? as u64,
        retention_expires_at: parse_opt_ts(row.try_get("retention_expires_at").map_err(storage)?)?,
    })
}

fn row_to_event(row: &SqliteRow, data: serde_json::Value) -> Result<Event, WorldError> {
    Ok(Event {
        event_id: row.try_get("event_id").map_err(storage)?,
        slot: row.try_get::<i64, _>("slot").map_err(storage)? as u64,
        run_id: row.try_get("run_id").map_err(storage)?,
        correlation_id: row.try_get("correlation_id").map_err(storage)?,
        created_at: parse_ts(&row.try_get::<String, _>("created_at").map_err(storage)?)?,
        data: serde_json::from_value(data).map_err(|e| WorldError::Storage(e.to_string()))?,
        resume_id: row.try_get("resume_id").map_err(storage)?,
        spec_version: row.try_get::<i64, _>("spec_version").map_err(storage)? as u32,
    })
}

/// Columns of an `events` row, in the order every event read selects them.
const EVENT_COLUMNS: &str = "run_id, slot, event_id, event_type, correlation_id, created_at, data, resume_id, spec_version, encoding";

/// The same columns for Session evidence, without the content of old turn snapshots: every step
/// input, and the results named by [`compact_session_step`]. The reference to a shared value goes
/// before it is expanded, so the content is neither fetched nor parsed. Its digests stay in
/// [`SessionStepSource`]; `get_step` and `list_events` read, and verify, the content itself.
fn session_event_columns() -> String {
    EVENT_COLUMNS.replace(", data,", ", CASE event_type WHEN 'step_created' THEN json_set(data, '$.input', NULL) WHEN 'step_completed' THEN CASE WHEN json_extract(data, '$.stepName') IN ('turnStep', 'settleSessionDeliveries', 'stageSessionTerminalReady') THEN json_set(data, '$.result', NULL) ELSE data END ELSE data END AS data,")
}

fn encoded_data(row: &SqliteRow) -> Result<(String, i64), WorldError> {
    Ok((
        row.try_get("data").map_err(storage)?,
        row.try_get("encoding").map_err(storage)?,
    ))
}

/// Events of one run, with shared journal values put back.
async fn events_from_rows(
    conn: &mut SqliteConnection,
    run_id: &str,
    rows: &[SqliteRow],
) -> Result<Vec<Event>, WorldError> {
    let encoded = rows
        .iter()
        .map(encoded_data)
        .collect::<Result<Vec<_>, _>>()?;
    let data = journal_values::decode_rows(conn, run_id, encoded).await?;
    rows.iter()
        .zip(data)
        .map(|(row, data)| row_to_event(row, data))
        .collect()
}

/// Adds `column` to `table` unless it exists; another opener may add it first.
async fn add_column_if_missing(
    pool: &SqlitePool,
    table: &str,
    column: &str,
    definition: &str,
) -> Result<(), WorldError> {
    let has_column = || async {
        let columns = sqlx::query(&format!("PRAGMA table_info({table})"))
            .fetch_all(pool)
            .await
            .map_err(storage)?;
        Ok::<_, WorldError>(
            columns
                .iter()
                .any(|row| row.get::<String, _>("name") == column),
        )
    };
    if has_column().await? {
        return Ok(());
    }
    if let Err(error) = sqlx::query(&format!(
        "ALTER TABLE {table} ADD COLUMN {column} {definition}"
    ))
    .execute(pool)
    .await
        && !has_column().await?
    {
        return Err(storage(error));
    }
    Ok(())
}

const RUN_COLUMNS: &str = "run_id, deployment_id, workflow_name, status, input, output, error, error_code, cancel_reason, attributes, execution_context, spec_version, retention, created_at, updated_at, started_at, completed_at, expired_at, event_count, retention_expires_at";

impl SqliteStore {
    /// Opens (creating if needed) the database at `path`.
    pub async fn open(path: impl AsRef<std::path::Path>) -> Result<Self, WorldError> {
        let url = format!("sqlite://{}", path.as_ref().display());
        Self::connect(&url).await
    }

    /// A private throwaway database for tests and local tools, deleted with the store.
    ///
    /// It is a file in its own temporary directory rather than `sqlite::memory:`: an in-memory
    /// database exists only on the connection that created it, so when the pool replaces its
    /// connection (for example after a query is cancelled) the replacement opened an empty
    /// database and every later read failed with "no such table". The file is shared by every
    /// pooled connection, so this store pools like a deployed one; writers still queue on
    /// `write_lock`.
    /// Runs this store keeps anything for in its journal, event and step caches, with the bytes
    /// they hold together. For tests of when those caches are released.
    #[doc(hidden)]
    pub fn cached_runs(&self) -> (usize, usize) {
        let journal = self.journal_prefixes.lock();
        let events = self.event_prefixes.lock();
        let steps = self.step_memo.lock();
        (
            journal.len() + events.len() + steps.len(),
            journal.held_bytes() + events.held_bytes() + steps.held_bytes(),
        )
    }

    /// Whether `run_id` reached a terminal state or was purged in this store.
    fn run_ended(&self, run_id: &str) -> bool {
        self.ended_runs.lock().get(&run_id.to_string()).is_some()
    }

    /// Keeps `value` in one of the run caches unless the run ended. The ended mark has its own
    /// lock, so it is read again after the entry is kept: ending a run sets the mark before it
    /// removes the entries, so whichever of the two comes last leaves the cache empty.
    fn keep_while_running<V>(
        &self,
        cache: &parking_lot::Mutex<RetainedRuns<String, V>>,
        run_id: &str,
        value: V,
        bytes: usize,
    ) {
        // Checked first as well, so an ended run's entry never evicts a running one's.
        if self.run_ended(run_id) {
            return;
        }
        let key = run_id.to_string();
        cache.lock().keep(key.clone(), value, bytes);
        if self.run_ended(run_id) {
            cache.lock().remove(&key);
        }
    }

    /// Drops what the caches hold for `run_id` (see [`WorldStore::release_run_caches`]).
    fn drop_run_caches(&self, run_id: &str) {
        let run_id = run_id.to_string();
        self.journal_prefixes.lock().remove(&run_id);
        self.event_prefixes.lock().remove(&run_id);
        self.step_memo.lock().remove(&run_id);
    }

    /// Releases the caches of a run that reached a terminal state or was purged, for good: it is
    /// never read through them again, and a read still in flight keeps nothing for it.
    fn end_run_caches(&self, run_id: &str) {
        self.ended_runs.lock().keep(run_id.to_string(), (), 0);
        self.drop_run_caches(run_id);
    }

    pub async fn in_memory() -> Result<Self, WorldError> {
        let directory = tempfile::Builder::new()
            .prefix("adam-workflow-store-")
            .tempdir()
            .map_err(|error| WorldError::Storage(error.to_string()))?;
        let options = SqliteConnectOptions::new()
            .filename(directory.path().join("store.sqlite"))
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(10))
            .pragma("temp_store", "MEMORY");
        let mut store = Self::connect_with(options, 8).await?;
        store._scratch = Some(Arc::new(directory));
        Ok(store)
    }

    pub async fn connect(url: &str) -> Result<Self, WorldError> {
        Self::connect_with_pool_size(url, 8).await
    }

    /// [`SqliteStore::connect`] with an explicit pool size. Exists for regression tests that
    /// need to force pool-connection contention deterministically (e.g. size 1); production
    /// code should keep using [`SqliteStore::connect`]/[`SqliteStore::open`].
    pub async fn connect_with_pool_size(
        url: &str,
        max_connections: u32,
    ) -> Result<Self, WorldError> {
        let options = SqliteConnectOptions::from_str(url)
            .map_err(storage)?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(10))
            .pragma("temp_store", "MEMORY");
        Self::connect_with(options, max_connections).await
    }

    /// [`SqliteStore::open`] with an explicit pool size; see
    /// [`SqliteStore::connect_with_pool_size`].
    pub async fn open_with_pool_size(
        path: impl AsRef<std::path::Path>,
        max_connections: u32,
    ) -> Result<Self, WorldError> {
        let url = format!("sqlite://{}", path.as_ref().display());
        Self::connect_with_pool_size(&url, max_connections).await
    }

    async fn connect_with(
        options: SqliteConnectOptions,
        max_connections: u32,
    ) -> Result<Self, WorldError> {
        let pool = SqlitePoolOptions::new()
            .max_connections(max_connections)
            // Bounds `pool.acquire()` (used directly by `get_hook_by_token` and indirectly by
            // every `write_transaction`). Without this, a pool that is transiently exhausted --
            // e.g. many concurrent `resume_hook` calls each briefly holding a connection for
            // `get_hook_by_token` while one of them also holds the sole writer's connection for
            // its `create_event` transaction -- waits forever: sqlx's default acquire has no
            // timeout, so a connection that never frees (a stuck query, a starved fairness
            // ordering under load) hangs the caller indefinitely with the runtime otherwise idle,
            // which is exactly what the nested-hook-resume hang looks like from the outside
            // (`resume_hook_with_id` stuck in `get_hook_by_token`, zero CPU). `busy_timeout`
            // above bounds SQLite's own `SQLITE_BUSY` retries once a connection is in hand; this
            // bounds waiting for the connection itself. Set comfortably above `busy_timeout` so a
            // legitimately slow-but-progressing writer is never cut off first. A step body that
            // hits this returns a `Storage` error, which the executor's normal step-retry
            // (`StepOptions::max_retries`) already retries -- turning a silent hang into a bounded
            // wait plus an automatic retry once the transient contention clears.
            .acquire_timeout(Duration::from_secs(20))
            .connect_with(options)
            .await
            .map_err(storage)?;
        sqlx::raw_sql(SCHEMA)
            .execute(&pool)
            .await
            .map_err(storage)?;
        add_column_if_missing(&pool, "runs", "lease_generation", "TEXT").await?;
        sqlx::raw_sql(journal_values::SCHEMA)
            .execute(&pool)
            .await
            .map_err(storage)?;
        sqlx::raw_sql(session_projection_store::SCHEMA)
            .execute(&pool)
            .await
            .map_err(storage)?;
        sqlx::raw_sql(session_cursor_store::SCHEMA)
            .execute(&pool)
            .await
            .map_err(storage)?;
        // Rows written before shared journal values read as plain JSON (encoding 0).
        for table in ["events", "steps"] {
            add_column_if_missing(&pool, table, "encoding", "INTEGER NOT NULL DEFAULT 0").await?;
        }
        let (notices, _) = broadcast::channel(4096);
        Ok(Self {
            #[cfg(test)]
            publication_replay_reads: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(feature = "test-seams")]
            stream_read_bytes: std::sync::atomic::AtomicU64::new(0),
            pool,
            notices,
            clock: Arc::new(SystemClock),
            retention_ttl: DEFAULT_RETENTION_TTL,
            write_lock: Arc::new(Semaphore::new(1)),
            _scratch: None,
            journal_prefixes: Arc::new(parking_lot::Mutex::new(RetainedRuns::new(
                MAX_KEPT_RUNS,
                MAX_KEPT_JOURNAL_BYTES,
            ))),
            event_prefixes: Arc::new(parking_lot::Mutex::new(RetainedRuns::new(
                MAX_KEPT_RUNS,
                MAX_KEPT_EVENT_BYTES,
            ))),
            step_memo: Arc::new(parking_lot::Mutex::new(RetainedRuns::new(
                MAX_KEPT_RUNS,
                MAX_KEPT_STEP_BYTES,
            ))),
            ended_runs: Arc::new(parking_lot::Mutex::new(RetainedRuns::new(
                MAX_ENDED_RUNS,
                usize::MAX,
            ))),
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

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// Opens a write transaction.
    ///
    /// SQLite's default `BEGIN` is *deferred*: the transaction starts as a reader and upgrades to
    /// a writer on its first write. Two connections that both hold a deferred read snapshot and
    /// then try to upgrade cannot both win, and the loser gets `SQLITE_BUSY` **immediately** —
    /// `busy_timeout` does not apply to a snapshot that can no longer be upgraded. Every
    /// transaction in this store writes, so each one takes the write lock up front with
    /// `BEGIN IMMEDIATE`, which *is* covered by `busy_timeout` and therefore queues instead of
    /// failing. Without this, a durable step that starts a child run (the session tier's
    /// `startSessionTimeout`) races the parent run's own journal append and dies with
    /// "database is locked".
    async fn write_transaction(
        &self,
    ) -> Result<
        (
            sqlx::Transaction<'_, sqlx::Sqlite>,
            tokio::sync::OwnedSemaphorePermit,
        ),
        WorldError,
    > {
        // Held for the whole transaction (released when the returned permit drops, after the
        // caller commits or rolls back) so no second writer ever races us for SQLite's write
        // lock — see the `write_lock` field doc for why that race is the reentrancy hazard.
        let permit = self
            .write_lock
            .clone()
            .acquire_owned()
            .await
            .expect("write_lock semaphore is never closed");
        let pool = self.pool.clone();
        // Custom BEGIN awaits driver validation before SQLx constructs its rollback guard.
        // A cancelled caller must not cancel that interval and return an open transaction
        // to the pool. The owned task retains the FIFO permit until it publishes a guarded
        // transaction; an abandoned task result drops the transaction before the permit.
        tokio::spawn(async move {
            let tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(storage)?;
            Ok::<_, WorldError>((tx, permit))
        })
        .await
        .map_err(|error| {
            WorldError::Storage(format!(
                "SQLite transaction initialization task failed: {error}"
            ))
        })?
    }

    /// The FIFO write permit for a single-statement writer that does not open a transaction:
    /// every write queues on the same permit (see the `write_lock` field doc), or a bare statement
    /// races the queued `BEGIN IMMEDIATE` writers for SQLite's write lock and, under load, fails
    /// with SQLITE_BUSY after `busy_timeout` — which a lease renewal turns into a failed run.
    async fn write_permit(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.write_lock
            .clone()
            .acquire_owned()
            .await
            .expect("write_lock semaphore is never closed")
    }

    fn notify(&self, notice: StoreNotice) {
        let _ = self.notices.send(notice);
    }

    async fn load_run<'e, E: sqlx::Executor<'e, Database = sqlx::Sqlite>>(
        executor: E,
        run_id: &str,
    ) -> Result<WorkflowRun, WorldError> {
        let row = sqlx::query(&format!("SELECT {RUN_COLUMNS} FROM runs WHERE run_id = ?"))
            .bind(run_id)
            .fetch_optional(executor)
            .await
            .map_err(storage)?
            .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
        row_to_run(&row)
    }

    async fn ensure_lease(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        owner: &ExecutionOwner,
        final_check: bool,
    ) -> StoreResult<()> {
        if owner.lease.run_id != run_id || owner.lease.generation.is_empty() {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        let row = sqlx::query("SELECT status, expired_at, lease_worker, lease_generation, lease_expires_at FROM runs WHERE run_id = ?")
            .bind(run_id).fetch_optional(&mut **tx).await.map_err(storage)?
            .ok_or(WorldError::ExecutionOwnershipLost)?;
        let worker: Option<String> = row.try_get("lease_worker").map_err(storage)?;
        let generation: Option<String> = row.try_get("lease_generation").map_err(storage)?;
        let expires = parse_opt_ts(row.try_get("lease_expires_at").map_err(storage)?)?;
        let status: String = row.try_get("status").map_err(storage)?;
        let expired: Option<String> = row.try_get("expired_at").map_err(storage)?;
        if worker.as_deref() != Some(owner.lease.worker_id.as_str())
            || generation.as_deref() != Some(owner.lease.generation.as_str())
            || !expires.is_some_and(|expires| expires > self.clock.now())
            || (!final_check
                && (expired.is_some() || !matches!(status.as_str(), "pending" | "running")))
        {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        Ok(())
    }

    async fn ensure_owner(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        owner: &ExecutionOwner,
        request: Option<&CreateEvent>,
    ) -> StoreResult<()> {
        self.ensure_lease(tx, run_id, owner, false).await?;
        let data = match &owner.step {
            Some(step) => sqlx::query("SELECT data FROM steps WHERE run_id = ? AND step_id = ?")
                .bind(run_id)
                .bind(&step.step_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?
                .map(|row| row.try_get::<String, _>("data").map_err(storage))
                .transpose()?,
            None => None,
        };
        let step = data
            .as_deref()
            .map(serde_json::from_str::<StepExecutionMetadata<'_>>)
            .transpose()
            .map_err(|error| WorldError::Storage(error.to_string()))?;
        owner.validate_step_metadata(step.as_ref(), request)
    }

    async fn write_run<'e, E: sqlx::Executor<'e, Database = sqlx::Sqlite>>(
        executor: E,
        run: &WorkflowRun,
        wake_at: Option<DateTime<Utc>>,
        insert: bool,
    ) -> Result<(), WorldError> {
        let sql = if insert {
            "INSERT INTO runs (run_id, deployment_id, workflow_name, status, input, output, error, error_code, cancel_reason, attributes, execution_context, spec_version, retention, created_at, updated_at, started_at, completed_at, expired_at, event_count, retention_expires_at, wake_at, lease_worker, lease_expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)"
        } else {
            "UPDATE runs SET deployment_id = ?2, workflow_name = ?3, status = ?4, input = ?5, output = ?6, error = ?7, error_code = ?8, cancel_reason = ?9, attributes = ?10, execution_context = ?11, spec_version = ?12, retention = ?13, created_at = ?14, updated_at = ?15, started_at = ?16, completed_at = ?17, expired_at = ?18, event_count = ?19, retention_expires_at = ?20, wake_at = CASE WHEN ?21 IS NULL THEN wake_at WHEN wake_at IS NULL THEN ?21 WHEN ?21 < wake_at THEN ?21 ELSE wake_at END WHERE run_id = ?1"
        };
        sqlx::query(sql)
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
            .bind(run.spec_version as i64)
            .bind(run.retention.attribute_value())
            .bind(ts(run.created_at))
            .bind(ts(run.updated_at))
            .bind(opt_ts(run.started_at))
            .bind(opt_ts(run.completed_at))
            .bind(opt_ts(run.expired_at))
            .bind(run.event_count as i64)
            .bind(opt_ts(run.retention_expires_at))
            .bind(opt_ts(wake_at))
            .execute(executor)
            .await
            .map_err(storage)?;
        Ok(())
    }

    async fn write_event(conn: &mut SqliteConnection, event: &Event) -> Result<(), WorldError> {
        let data = journal_values::encode(&event.data)?;
        data.store_values(&mut *conn, &event.run_id).await?;
        sqlx::query("INSERT INTO events (run_id, slot, event_id, event_type, correlation_id, created_at, data, resume_id, spec_version, encoding) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(&event.run_id)
            .bind(event.slot as i64)
            .bind(&event.event_id)
            .bind(event.event_type().as_str())
            .bind(&event.correlation_id)
            .bind(ts(event.created_at))
            .bind(&data.text)
            .bind(&event.resume_id)
            .bind(event.spec_version as i64)
            .bind(journal_values::ENCODING_SHARED)
            .execute(&mut *conn)
            .await
            .map_err(storage)?;
        Ok(())
    }

    async fn active_token_owner(
        &self,
        tx: &mut sqlx::SqliteConnection,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<Hook>, WorldError> {
        let rows = sqlx::query("SELECT data, run_id FROM hooks WHERE token = ?")
            .bind(token)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
        for row in rows {
            let data: String = row.try_get("data").map_err(storage)?;
            let hook: Hook = parse(&data)?;
            let run = match Self::load_run(&mut *tx, &hook.run_id).await {
                Ok(run) => Some(run),
                Err(WorldError::RunNotFound(_)) => None,
                Err(error) => return Err(error),
            };
            if hook_is_active(&hook, run.as_ref(), now) {
                return Ok(Some(hook));
            }
        }
        Ok(None)
    }
}

async fn purge_run_payloads(
    connection: &mut sqlx::SqliteConnection,
    run_id: &str,
    now: DateTime<Utc>,
) -> StoreResult<()> {
    sqlx::query(
        "UPDATE runs SET expired_at = COALESCE(expired_at, ?), input = 'null', output = NULL, error = NULL, error_code = NULL, cancel_reason = NULL, execution_context = NULL WHERE run_id = ?",
    )
    .bind(ts(now))
    .bind(run_id)
    .execute(&mut *connection)
    .await
    .map_err(storage)?;
    for table in [
        "events",
        "steps",
        "journal_values",
        "session_cursors",
        "session_effects",
        "session_cursor_commits",
        "session_effect_commits",
        "session_writer_leases",
        "session_terminal_projection",
        "session_publication_keys",
        "session_native_publication_keys",
        "session_pending_turn_sources",
        "session_execution_projection",
        "session_execution_projection_head",
        "session_call_names",
        "session_call_suffixes",
        "session_call_name_imports",
        "waits",
        "hooks",
        "streams",
        "stream_chunks",
        "session_uncovered_call_chunks",
        "session_call_streams",
    ] {
        sqlx::query(&format!("DELETE FROM {table} WHERE run_id = ?"))
            .bind(run_id)
            .execute(&mut *connection)
            .await
            .map_err(storage)?;
    }
    Ok(())
}

impl SqliteStore {
    fn create_event_inner<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
        owner: Option<&'a ExecutionOwner>,
        projection: Option<NativeSessionEventProjection>,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            if run_id.is_some() && params.start_hook.is_some() {
                return Err(WorldError::InvalidRequest(
                    "A start hook is only valid for run creation.".into(),
                ));
            }
            let (mut tx, _write_permit) = self.write_transaction().await?;
            let now = self.clock.now();
            if let Some(owner) = owner {
                self.ensure_owner(
                    &mut tx,
                    run_id.ok_or(WorldError::ExecutionOwnershipLost)?,
                    owner,
                    Some(&request),
                )
                .await?;
            }
            sqlx::query("SELECT 1")
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            let result = match run_id {
                None => {
                    let run_id = params.run_id.clone().unwrap_or_else(create_run_id);
                    match Self::load_run(&mut *tx, &run_id).await {
                        Ok(_) => {
                            return Err(WorldError::EntityConflict(format!(
                                "Workflow run \"{run_id}\" already exists"
                            )));
                        }
                        Err(WorldError::RunNotFound(_)) => {}
                        Err(error) => return Err(error),
                    }
                    let (event, run) = materialize_run_created(&request, run_id, now)?;
                    let initial = match &params.start_hook {
                        Some(claim) => {
                            let id = crate::ids::start_hook_id(&run.run_id);
                            if sqlx::query("SELECT 1 FROM hooks WHERE hook_id = ?")
                                .bind(&id)
                                .fetch_optional(&mut *tx)
                                .await
                                .map_err(storage)?
                                .is_some()
                            {
                                return Err(WorldError::EntityConflict(format!(
                                    "Hook \"{id}\" already exists"
                                )));
                            }
                            if let Some(owner) =
                                self.active_token_owner(&mut tx, &claim.token, now).await?
                            {
                                return Err(WorldError::StartHookConflict {
                                    conflicting_run_id: owner.run_id,
                                });
                            }
                            Some(materialize_start_hook(
                                run.clone(),
                                claim,
                                now,
                                self.retention_ttl,
                            )?)
                        }
                        None => None,
                    };
                    let run = initial.as_ref().map_or(run, |initial| initial.run.clone());
                    let hook = initial.as_ref().and_then(|initial| initial.hook.clone());
                    Self::write_run(&mut *tx, &run, Some(now), true).await?;
                    Self::write_event(&mut tx, &event).await?;
                    if let Some(initial) = initial {
                        Self::write_event(&mut tx, &initial.event).await?;
                    }
                    if let Some(hook) = &hook {
                        sqlx::query(
                            "INSERT INTO hooks (hook_id, run_id, token, data) VALUES (?, ?, ?, ?)",
                        )
                        .bind(&hook.hook_id)
                        .bind(&hook.run_id)
                        .bind(&hook.token)
                        .bind(json(hook)?)
                        .execute(&mut *tx)
                        .await
                        .map_err(storage)?;
                    }
                    EventResult {
                        event,
                        skipped: Vec::new(),
                        run,
                        step: None,
                        hook,
                        wait: None,
                    }
                }
                Some(run_id) => {
                    let run = Self::load_run(&mut *tx, run_id).await?;
                    let correlation = request.correlation_id.clone();
                    let step = match &correlation {
                        Some(id) => {
                            let rows = sqlx::query(
                                "SELECT data, encoding FROM steps WHERE run_id = ? AND step_id = ?",
                            )
                            .bind(run_id)
                            .bind(id)
                            .fetch_all(&mut *tx)
                            .await
                            .map_err(storage)?;
                            match rows.first() {
                                Some(row) => Some(
                                    (*self.run_step_shared(&mut tx, run_id, row).await?).clone(),
                                ),
                                None => None,
                            }
                        }
                        None => None,
                    };
                    let hook = match &correlation {
                        Some(id) => sqlx::query("SELECT data FROM hooks WHERE hook_id = ?")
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
                            sqlx::query("SELECT data FROM waits WHERE run_id = ? AND wait_id = ?")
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
                        Some(resume_id) => {
                            let rows = sqlx::query(&format!("SELECT {EVENT_COLUMNS} FROM events WHERE run_id = ? AND resume_id = ? ORDER BY slot LIMIT 1"))
                                .bind(run_id)
                                .bind(resume_id)
                                .fetch_all(&mut *tx)
                                .await
                                .map_err(storage)?;
                            events_from_rows(&mut tx, run_id, &rows).await?.pop()
                        }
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
                        let deduplicated = EventResult {
                            event: materialized.event.clone(),
                            skipped: Vec::new(),
                            run: run.clone(),
                            step: None,
                            hook: None,
                            wait: None,
                        };
                        let notices = self
                            .apply_session_native(
                                &mut tx,
                                &deduplicated,
                                &params,
                                projection.as_ref(),
                            )
                            .await?;
                        if !notices.is_empty() {
                            return Err(WorldError::Storage(
                                "Deduplicated Session source lacks its original receipt".into(),
                            ));
                        }
                        if let Some(owner) = owner {
                            self.ensure_lease(&mut tx, run_id, owner, true).await?;
                        }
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
                    Self::write_event(&mut tx, &materialized.event).await?;
                    if let Some(step) = &materialized.step {
                        let data = journal_values::encode(step)?;
                        data.store_values(&mut tx, run_id).await?;
                        sqlx::query("INSERT INTO steps (run_id, step_id, data, encoding) VALUES (?, ?, ?, ?) ON CONFLICT(run_id, step_id) DO UPDATE SET data = excluded.data, encoding = excluded.encoding")
                            .bind(run_id)
                            .bind(&step.step_id)
                            .bind(&data.text)
                            .bind(journal_values::ENCODING_SHARED)
                            .execute(&mut *tx)
                            .await
                            .map_err(storage)?;
                    }
                    if let Some(hook) = &materialized.hook {
                        sqlx::query("INSERT INTO hooks (hook_id, run_id, token, data) VALUES (?, ?, ?, ?) ON CONFLICT(hook_id) DO UPDATE SET data = excluded.data")
                            .bind(&hook.hook_id)
                            .bind(&hook.run_id)
                            .bind(&hook.token)
                            .bind(json(hook)?)
                            .execute(&mut *tx)
                            .await
                            .map_err(storage)?;
                    }
                    if let Some(wait) = &materialized.wait {
                        sqlx::query("INSERT INTO waits (run_id, wait_id, data) VALUES (?, ?, ?) ON CONFLICT(run_id, wait_id) DO UPDATE SET data = excluded.data")
                            .bind(run_id)
                            .bind(&wait.wait_id)
                            .bind(json(wait)?)
                            .execute(&mut *tx)
                            .await
                            .map_err(storage)?;
                    }
                    let skipped = match params.event_count {
                        Some(count) if count + 1 < materialized.event.slot => {
                            let rows = sqlx::query(&format!("SELECT {EVENT_COLUMNS} FROM events WHERE run_id = ? AND slot > ? AND slot < ? ORDER BY slot"))
                                .bind(run_id)
                                .bind(count as i64)
                                .bind(materialized.event.slot as i64)
                                .fetch_all(&mut *tx)
                                .await
                                .map_err(storage)?;
                            events_from_rows(&mut tx, run_id, &rows).await?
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
            let session_notices = self
                .apply_session_native(&mut tx, &result, &params, projection.as_ref())
                .await?;
            // Terminal commit and explicit-zero deletion share the same durable transaction.
            if result.run.is_terminal() && result.run.retention == RunRetention::Zero {
                purge_run_payloads(&mut tx, &result.run.run_id, now).await?;
            }
            if let Some(owner) = owner {
                self.ensure_lease(&mut tx, &result.run.run_id, owner, true)
                    .await?;
            }
            tx.commit().await.map_err(storage)?;
            if let Some(step) = &result.step {
                // A changed step invalidates its previous decoded value immediately. In
                // particular, a completed native step must not retain its previous model
                // context until a whole-run cache budget is reached.
                let key = result.run.run_id.clone();
                let mut cache = self.step_memo.lock();
                if let Some((mut memo, mut bytes)) = cache.take(&key) {
                    memo.retain(|_, (known, size)| {
                        if known.step_id == step.step_id {
                            bytes = bytes.saturating_sub(*size);
                            false
                        } else {
                            true
                        }
                    });
                    cache.keep(key, memo, bytes);
                }
            }
            if result.run.is_terminal() {
                // An ended run is never read through these caches again.
                self.end_run_caches(&result.run.run_id);
            }
            for notice in session_notices {
                self.notify(notice);
            }
            self.notify(StoreNotice::RunEvent {
                run_id: result.run.run_id.clone(),
                slot: result.event.slot,
                event_type: result.event.event_type(),
            });
            if matches!(
                result.event.event_type(),
                EventType::RunCreated | EventType::HookReceived | EventType::RunCancelled
            ) {
                self.notify(StoreNotice::RunDue {
                    run_id: result.run.run_id.clone(),
                });
            }
            Ok(result)
        })
    }
}

impl SqliteStore {
    fn stream_write_inner<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: Option<&'a ExecutionOwner>,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(async move {
            if name == PUBLICATION_RECEIPTS_STREAM {
                return Err(WorldError::InvalidRequest(
                    "The publication journal is backend-owned".into(),
                ));
            }
            let (mut tx, _write_permit) = self.write_transaction().await?;
            if let Some(owner) = owner {
                self.ensure_owner(&mut tx, run_id, owner, None).await?;
            }
            if let Ok(run) = Self::load_run(&mut *tx, run_id).await
                && run.expired_at.is_some()
            {
                return Err(WorldError::StreamExpired {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                });
            }
            let row = sqlx::query(
                "SELECT closed, chunk_count FROM streams WHERE run_id = ? AND name = ?",
            )
            .bind(run_id)
            .bind(name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
            let (closed, count) = match row {
                Some(row) => (
                    row.try_get::<i64, _>("closed").map_err(storage)? != 0,
                    row.try_get::<i64, _>("chunk_count").map_err(storage)? as u64,
                ),
                None => (false, 0),
            };
            if let Some(owner) = owner
                && chunks.is_empty()
            {
                self.ensure_owner(&mut tx, run_id, owner, None).await?;
                tx.commit().await.map_err(storage)?;
                return Ok(count);
            }
            if closed {
                return Err(WorldError::EntityConflict(format!(
                    "Stream \"{name}\" of run \"{run_id}\" is closed"
                )));
            }
            let first = count;
            let mut index = count;
            for chunk in &chunks {
                sqlx::query(
                    "INSERT INTO stream_chunks (run_id, name, idx, bytes) VALUES (?, ?, ?, ?)",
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
            sqlx::query("INSERT INTO streams (run_id, name, closed, chunk_count) VALUES (?, ?, 0, ?) ON CONFLICT(run_id, name) DO UPDATE SET chunk_count = excluded.chunk_count")
                .bind(run_id)
                .bind(name)
                .bind(index as i64)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            if let Some(owner) = owner {
                self.ensure_owner(&mut tx, run_id, owner, None).await?;
            }
            tx.commit().await.map_err(storage)?;
            for i in first..index {
                self.notify(StoreNotice::StreamChunk {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                    index: i,
                });
            }
            Ok(first)
        })
    }
}

impl SqliteStore {
    fn stream_close_inner<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        owner: Option<&'a ExecutionOwner>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            if name == PUBLICATION_RECEIPTS_STREAM {
                return Err(WorldError::InvalidRequest(
                    "The publication journal is backend-owned".into(),
                ));
            }
            let (mut tx, _write_permit) = self.write_transaction().await?;
            if let Some(owner) = owner {
                self.ensure_owner(&mut tx, run_id, owner, None).await?;
            }
            sqlx::query("INSERT INTO streams (run_id, name, closed, chunk_count) VALUES (?, ?, 1, 0) ON CONFLICT(run_id, name) DO UPDATE SET closed = 1")
                .bind(run_id)
                .bind(name)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            if let Some(owner) = owner {
                self.ensure_owner(&mut tx, run_id, owner, None).await?;
            }
            tx.commit().await.map_err(storage)?;
            self.notify(StoreNotice::StreamClosed {
                run_id: run_id.to_string(),
                name: name.to_string(),
            });
            Ok(())
        })
    }
}

impl SqliteStore {
    async fn session_step_sources_inner(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
    ) -> StoreResult<Vec<SessionStepSource>> {
        let rows =
            sqlx::query("SELECT data, encoding FROM steps WHERE run_id = ? ORDER BY step_id")
                .bind(run_id)
                .fetch_all(&mut **tx)
                .await
                .map_err(storage)?;
        let event_rows = sqlx::query("SELECT correlation_id, data, encoding FROM events WHERE run_id = ? AND event_type = 'step_completed'")
            .bind(run_id).fetch_all(&mut **tx).await.map_err(storage)?;
        let mut completed = std::collections::HashMap::new();
        for row in event_rows {
            let (data, encoding) = encoded_data(&row)?;
            let data: JsonValue = parse(&data)?;
            let identity = if encoding == journal_values::ENCODING_SHARED {
                journal_values::encoded_identity(&data["result"])
            } else {
                session_value_identity(&data["result"])?
            };
            let id: String = row.try_get("correlation_id").map_err(storage)?;
            completed.insert(id, identity);
        }
        let mut sources = Vec::with_capacity(rows.len());
        for row in rows {
            let (text, encoding) = encoded_data(&row)?;
            let mut data: JsonValue = parse(&text)?;
            let identity = |value: &JsonValue| -> StoreResult<String> {
                if encoding == journal_values::ENCODING_SHARED {
                    Ok(journal_values::encoded_identity(value))
                } else {
                    session_value_identity(value)
                }
            };
            let proof = SessionSourceProof {
                input: identity(&data["input"])?,
                output: identity(&data["output"])?,
            };
            let name = data["stepName"].as_str().unwrap_or_default();
            if compact_session_step(name) {
                data["input"] = JsonValue::Null;
                data["output"] = JsonValue::Null;
            }
            let mut values =
                journal_values::decode_rows(tx, run_id, vec![(json(&data)?, encoding)]).await?;
            let step: Step = serde_json::from_value(values.pop().expect("one row"))
                .map_err(|e| WorldError::Storage(e.to_string()))?;
            let verified = completed.get(&step.step_id) == Some(&proof.output);
            sources.push(SessionStepSource {
                step: Arc::new(step),
                proof,
                completed: verified,
            });
        }
        Ok(sources)
    }

    /// Decodes a single step row of `run_id`, reusing the run's `step_memo` entry when the exact
    /// stored encoding has already been decoded.
    async fn run_step_shared(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        row: &SqliteRow,
    ) -> Result<Arc<Step>, WorldError> {
        let key = encoded_data(row)?;
        {
            let memo = self.step_memo.lock();
            if let Some((known, _)) = memo.get(&run_id.to_string())
                && let Some((step, _)) = known.get(&key)
            {
                return Ok(Arc::clone(step));
            }
        }
        let mut decoded = journal_values::decode_rows(conn, run_id, vec![key.clone()]).await?;
        let data = decoded
            .pop()
            .ok_or_else(|| WorldError::Storage("step row decoded to nothing".into()))?;
        let bytes = crate::retained::json_value_bytes(&data);
        let step: Step =
            serde_json::from_value(data).map_err(|e| WorldError::Storage(e.to_string()))?;
        let shared = Arc::new(step);
        let taken = self.step_memo.lock().take(&run_id.to_string());
        let (mut memo, mut total_bytes) = taken.unwrap_or_else(|| (StepMemo::new(), 0));
        // Keep recent decoded steps within the existing budget. Evict individual snapshots,
        // not the entire run once accumulated historical snapshots cross that budget.
        memo.retain(|_, (known, size)| {
            if known.step_id == shared.step_id {
                total_bytes = total_bytes.saturating_sub(*size);
                false
            } else {
                true
            }
        });
        while !memo.is_empty() && total_bytes.saturating_add(bytes) > MAX_KEPT_STEP_BYTES {
            let oldest = memo
                .iter()
                .min_by_key(|(_, (step, _))| step.updated_at)
                .map(|(key, _)| key.clone());
            if let Some((_, size)) = oldest.and_then(|key| memo.remove(&key)) {
                total_bytes = total_bytes.saturating_sub(size);
            }
        }
        if !compact_session_step(&shared.step_name) || shared.status == StepStatus::Running {
            memo.insert(key, (Arc::clone(&shared), bytes));
            total_bytes += bytes;
        }
        self.keep_while_running(&self.step_memo, run_id, memo, total_bytes);
        Ok(shared)
    }

    /// Decodes steps for one run, reusing only rows whose exact stored encoding this
    /// store has not decoded before. A step's row changes only when the step changes, and the
    /// same encoding always decodes to the same step. Returns shared [`Arc<Step>`] handles so
    /// neither the memo nor callers clone whole-history step inputs.
    async fn run_steps_shared(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
        rows: &[SqliteRow],
    ) -> Result<Vec<Arc<Step>>, WorldError> {
        let encoded = rows
            .iter()
            .map(encoded_data)
            .collect::<Result<Vec<_>, _>>()?;
        // Take the run's memo out while this read decodes; it is kept again below.
        let known = self
            .step_memo
            .lock()
            .take(&run_id.to_string())
            .map(|(memo, _)| memo);
        let mut steps: Vec<Option<(Arc<Step>, usize)>> = encoded
            .iter()
            .map(|key| known.as_ref().and_then(|known| known.get(key)).cloned())
            .collect();
        let missing: Vec<usize> = (0..steps.len()).filter(|&i| steps[i].is_none()).collect();
        if !missing.is_empty() {
            let decoded = journal_values::decode_rows(
                conn,
                run_id,
                missing.iter().map(|&i| encoded[i].clone()).collect(),
            )
            .await?;
            for (&index, data) in missing.iter().zip(decoded) {
                let bytes = crate::retained::json_value_bytes(&data);
                let step: Step =
                    serde_json::from_value(data).map_err(|e| WorldError::Storage(e.to_string()))?;
                steps[index] = Some((Arc::new(step), bytes));
            }
        }
        let steps: Vec<(Arc<Step>, usize)> = steps
            .into_iter()
            .map(|step| step.expect("decoded"))
            .collect();
        let bytes = steps.iter().map(|(_, bytes)| bytes).sum();
        let current: StepMemo = encoded.into_iter().zip(steps.iter().cloned()).collect();
        self.keep_while_running(&self.step_memo, run_id, current, bytes);
        Ok(steps.into_iter().map(|(step, _)| step).collect())
    }

    async fn session_journal(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
    ) -> StoreResult<(
        Arc<Vec<SessionJournalRecord>>,
        Option<SessionTerminalState>,
        usize,
    )> {
        #[cfg(test)]
        self.publication_replay_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let private =
            sqlx::query("SELECT closed,chunk_count FROM streams WHERE run_id = ? AND name = ?")
                .bind(run_id)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?;
        let count = if let Some(row) = private {
            if row.try_get::<i64, _>("closed").map_err(storage)? != 0 {
                return Err(WorldError::Storage("Publication journal is closed".into()));
            }
            row.try_get::<i64, _>("chunk_count").map_err(storage)?
        } else {
            0
        };
        if count < 0 {
            return Err(WorldError::Storage(
                "Publication journal has missing chunks".into(),
            ));
        }
        // Reuse the prefix this store already verified while the journal still holds exactly
        // its last record; otherwise verify every record again.
        // Take the run's prefix out while this read extends it; it is kept again below.
        let kept = self
            .journal_prefixes
            .lock()
            .take(&run_id.to_string())
            .map(|(prefix, _)| prefix);
        let mut start = 0i64;
        let (mut records, mut keys, mut last_record_sha256, mut terminal, mut folded_len) = (
            Arc::new(Vec::new()),
            std::collections::HashSet::new(),
            [0u8; 32],
            None,
            0usize,
        );
        if let Some(prefix) = kept {
            let verified = prefix.records.len() as i64;
            if verified > 0 && verified <= count {
                let last: Option<Vec<u8>> = sqlx::query_scalar(
                    "SELECT bytes FROM stream_chunks WHERE run_id = ? AND name = ? AND idx = ?",
                )
                .bind(run_id)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .bind(verified - 1)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?;
                if last.as_deref().map(sha256_bytes) == Some(prefix.last_record_sha256) {
                    start = verified;
                    records = prefix.records;
                    keys = prefix.keys;
                    last_record_sha256 = prefix.last_record_sha256;
                    terminal = prefix.terminal;
                    folded_len = prefix.folded_len;
                }
            }
        }
        let stored: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM stream_chunks WHERE run_id = ? AND name = ? AND idx >= ?",
        )
        .bind(run_id)
        .bind(PUBLICATION_RECEIPTS_STREAM)
        .bind(start)
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
        if start + stored != count {
            return Err(WorldError::Storage(
                "Publication journal has missing chunks".into(),
            ));
        }
        // Read the new records a page at a time, and keep each verified record compacted, so a
        // read holds at most one page of records as stored.
        let mut rows = Vec::new().into_iter();
        let mut index = start as usize;
        if (index as i64) < count {
            let records_mut = Arc::make_mut(&mut records);
            while (index as i64) < count {
                let Some(row) = rows.next() else {
                    rows = sqlx::query(
                        "SELECT idx,bytes FROM stream_chunks WHERE run_id = ? AND name = ? AND idx >= ? ORDER BY idx LIMIT ?",
                    )
                    .bind(run_id)
                    .bind(PUBLICATION_RECEIPTS_STREAM)
                    .bind(index as i64)
                    .bind(JOURNAL_RECORDS_PER_PAGE)
                    .fetch_all(&mut **tx)
                    .await
                    .map_err(storage)?
                    .into_iter();
                    if rows.len() == 0 {
                        return Err(WorldError::Storage(
                            "Publication journal has missing chunks".into(),
                        ));
                    }
                    continue;
                };
                if row.try_get::<i64, _>("idx").map_err(storage)? != index as i64 {
                    return Err(WorldError::Storage(
                        "Publication journal is not contiguous".into(),
                    ));
                }
                let bytes: Vec<u8> = row.try_get("bytes").map_err(storage)?;
                let record = SessionJournalRecord::decode(&bytes, index as u64)?;
                if let SessionJournalRecord::Publication(publication) = &record
                    && !keys.insert(publication.key.clone())
                {
                    return Err(WorldError::Storage("Duplicate publication key".into()));
                }
                for (append, range) in record.appends().iter().zip(record.ranges()) {
                    let end = range
                        .first_index
                        .checked_add(range.chunk_count)
                        .filter(|end| *end <= i64::MAX as u64)
                        .ok_or_else(|| WorldError::Storage("Invalid publication range".into()))?;
                    let count: Option<i64> = sqlx::query_scalar(
                        "SELECT chunk_count FROM streams WHERE run_id = ? AND name = ?",
                    )
                    .bind(run_id)
                    .bind(&append.name)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(storage)?;
                    if !count.is_some_and(|count| count >= 0 && count as u64 >= end) {
                        return Err(WorldError::Storage(
                            "Missing publication range metadata".into(),
                        ));
                    }
                    let actual = sqlx::query("SELECT idx,bytes FROM stream_chunks WHERE run_id = ? AND name = ? AND idx >= ? AND idx < ? ORDER BY idx").bind(run_id).bind(&append.name).bind(range.first_index as i64).bind(end as i64).fetch_all(&mut **tx).await.map_err(storage)?;
                    if actual.len() != append.chunks.len() {
                        return Err(WorldError::Storage("Missing publication range".into()));
                    }
                    for (offset, (row, expected)) in actual.iter().zip(&append.chunks).enumerate() {
                        let index: i64 = row.try_get("idx").map_err(storage)?;
                        let bytes: Vec<u8> = row.try_get("bytes").map_err(storage)?;
                        if index != (range.first_index + offset as u64) as i64 || bytes != *expected
                        {
                            return Err(WorldError::Storage(
                                "Publication range bytes differ".into(),
                            ));
                        }
                    }
                }
                for name in record.close() {
                    let closed: Option<i64> = sqlx::query_scalar(
                        "SELECT closed FROM streams WHERE run_id = ? AND name = ?",
                    )
                    .bind(run_id)
                    .bind(name)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(storage)?;
                    if closed != Some(1) {
                        return Err(WorldError::Storage("Publication close is missing".into()));
                    }
                }
                let mut record = record;
                if let SessionJournalRecord::Publication(publication) = &mut record {
                    publication.compact()?;
                }
                records_mut.push(record);
                last_record_sha256 = sha256_bytes(&bytes);
                index += 1;
            }
        }
        if !records.is_empty() {
            let bytes = journal_bytes(&records);
            self.keep_while_running(
                &self.journal_prefixes,
                run_id,
                JournalPrefix {
                    records: Arc::clone(&records),
                    keys,
                    last_record_sha256,
                    terminal: terminal.clone(),
                    folded_len,
                },
                bytes,
            );
        }
        Ok((records, terminal, folded_len))
    }

    /// Updates the cached folded terminal state on `journal_prefixes` when its record count still
    /// matches `folded_len`.
    fn update_journal_terminal(
        &self,
        run_id: &str,
        terminal: &Option<SessionTerminalState>,
        folded_len: usize,
    ) {
        let taken = self.journal_prefixes.lock().take(&run_id.to_string());
        if let Some((mut prefix, _)) = taken {
            if prefix.records.len() == folded_len {
                prefix.terminal = terminal.clone();
                prefix.folded_len = folded_len;
            }
            let bytes = journal_bytes(&prefix.records);
            self.keep_while_running(&self.journal_prefixes, run_id, prefix, bytes);
        }
    }

    /// Loads only the Session control/lifecycle events (never `StepCreated`/`StepStarted`/etc.)
    /// incrementally, plus the run's step IDs (without decoding any step JSON).
    async fn session_control_sources(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
    ) -> StoreResult<(Arc<Vec<Event>>, std::collections::HashSet<String>)> {
        // The event log is append-only: parse only non-step events after those this store already
        // parsed, while the last of them is still present unchanged at its slot.
        let kept = self.event_prefixes.lock().take(&run_id.to_string());
        let kept_bytes = kept.as_ref().map_or(0, |(_, bytes)| *bytes);
        let kept = kept.map(|(events, _)| events);
        let from = kept
            .as_ref()
            .and_then(|events| events.last())
            .map_or(0, |last| last.slot as i64);
        let rows = sqlx::query(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE run_id = ? AND slot >= ? AND {SESSION_CONTROL_EVENT_FILTER} ORDER BY slot"
        ))
        .bind(run_id)
        .bind(from)
        .fetch_all(&mut **tx)
        .await
        .map_err(storage)?;
        let fresh = events_from_rows(tx, run_id, &rows).await?;
        let (events, bytes) = match kept {
            Some(mut kept) if fresh.first() == kept.last() => {
                let added = crate::retained::parsed_json_bytes(fresh.get(1..).unwrap_or_default());
                Arc::make_mut(&mut kept).extend(fresh.into_iter().skip(1));
                (kept, kept_bytes + added)
            }
            _ if from == 0 => {
                let bytes = crate::retained::parsed_json_bytes(&fresh);
                (Arc::new(fresh), bytes)
            }
            _ => {
                let rows = sqlx::query(&format!(
                    "SELECT {EVENT_COLUMNS} FROM events WHERE run_id = ? AND {SESSION_CONTROL_EVENT_FILTER} ORDER BY slot"
                ))
                .bind(run_id)
                .fetch_all(&mut **tx)
                .await
                .map_err(storage)?;
                let events = events_from_rows(tx, run_id, &rows).await?;
                let bytes = crate::retained::parsed_json_bytes(&events);
                (Arc::new(events), bytes)
            }
        };
        self.keep_while_running(&self.event_prefixes, run_id, Arc::clone(&events), bytes);
        let step_ids: std::collections::HashSet<String> =
            sqlx::query_scalar("SELECT step_id FROM steps WHERE run_id = ?")
                .bind(run_id)
                .fetch_all(&mut **tx)
                .await
                .map_err(storage)?
                .into_iter()
                .collect();
        Ok((events, step_ids))
    }

    /// Loads the specific `Step` rows and `StepCompleted` events referenced by `ready.sources`.
    /// Empty for every normal turn publication.
    async fn load_ready_sources(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        ready_step_ids: &[String],
    ) -> StoreResult<(Vec<Event>, Vec<SessionStepSource>)> {
        if ready_step_ids.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let sources = Self::session_selected_step_sources(
            tx,
            run_id,
            ready_step_ids.iter().map(String::as_str),
        )
        .await?;
        Ok((Vec::new(), sources))
    }

    /// Incrementally folds any newly verified journal records onto the cached terminal state,
    /// loading `ready.sources` steps/events only when a new record or `extra_ready_step_ids`
    /// actually requires `verify_completed`.
    async fn fold_session_journal(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &str,
        extra_ready_step_ids: &[String],
    ) -> StoreResult<(
        Arc<Vec<SessionJournalRecord>>,
        Option<SessionTerminalState>,
        Arc<Vec<Event>>,
        Vec<Event>,
        std::collections::HashSet<String>,
        Vec<SessionStepSource>,
    )> {
        let (records, terminal, folded_len) = self.session_journal(tx, run_id).await?;
        let (control_events, step_ids) = self.session_control_sources(tx, run_id).await?;
        let mut ready_step_ids: Vec<String> = extra_ready_step_ids.to_vec();
        for record in &records[folded_len..] {
            if let SessionJournalRecord::Publication(pub_rec) = record {
                ready_step_ids.extend(transition_ready_step_ids(&pub_rec.transition));
            }
        }
        let (ready_events, ready_steps) =
            Self::load_ready_sources(tx, run_id, &ready_step_ids).await?;
        let terminal = if folded_len < records.len() {
            let combined_events;
            let events_slice: &[Event] = if ready_events.is_empty() {
                control_events.as_slice()
            } else {
                let mut merged = Vec::with_capacity(control_events.len() + ready_events.len());
                merged.extend(control_events.iter().cloned());
                merged.extend(ready_events.iter().cloned());
                combined_events = merged;
                combined_events.as_slice()
            };
            let lookup = StepLookup::Indexed {
                ids: &step_ids,
                sources: &ready_steps,
            };
            let next = SessionTerminalState::fold_from_with_lookup(
                run_id,
                terminal,
                folded_len,
                &records[folded_len..],
                events_slice,
                lookup,
            )?;
            self.update_journal_terminal(run_id, &next, records.len());
            next
        } else {
            terminal
        };
        Ok((
            records,
            terminal,
            control_events,
            ready_events,
            step_ids,
            ready_steps,
        ))
    }

    fn apply_session_native<'a>(
        &'a self,
        tx: &'a mut sqlx::Transaction<'_, sqlx::Sqlite>,
        result: &'a EventResult,
        params: &'a CreateEventParams,
        projection: Option<&'a NativeSessionEventProjection>,
    ) -> BoxFuture<'a, StoreResult<Vec<StoreNotice>>> {
        if !may_publish_session_native_record(&result.event, result.hook.as_ref(), projection) {
            return Box::pin(std::future::ready(Ok(Vec::new())));
        }
        Box::pin(async move {
            let event = &result.event;
            let run_id = &result.run.run_id;
            let mut hook = result.hook.clone();
            if hook.is_none()
                && let Some(id) = &event.correlation_id
            {
                hook = sqlx::query("SELECT data FROM hooks WHERE hook_id = ?")
                    .bind(id)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(storage)?
                    .map(|row| {
                        row.try_get::<String, _>("data")
                            .map_err(storage)
                            .and_then(|data| parse::<Hook>(&data))
                    })
                    .transpose()?;
            }
            if !may_publish_session_native_record(event, hook.as_ref(), projection) {
                return Ok(Vec::new());
            }
            let (records, terminal, control_events, mut ready_events, step_ids, mut ready_steps) =
                if let Some((records, state, events, sources)) =
                    Self::current_terminal_for_native(tx, run_id, event, projection).await?
                {
                    let ids = sources
                        .iter()
                        .map(|source| source.step.step_id.clone())
                        .collect();
                    (
                        Arc::new(records),
                        Some(state),
                        Arc::new(events),
                        Vec::new(),
                        ids,
                        sources,
                    )
                } else {
                    self.fold_session_journal(tx, run_id, &[]).await?
                };
            let next_index = terminal
                .as_ref()
                .map_or(records.len(), |state| (state.private_tail + 1) as usize);
            if matches!(event.data, EventData::RunCompleted { .. })
                && let Some(ready) = terminal.as_ref().and_then(|s| s.ready.as_ref())
            {
                let needed: Vec<String> = ready
                    .sources
                    .iter()
                    .map(|source| source.step_id.clone())
                    .collect();
                if !needed.is_empty() && ready_steps.is_empty() {
                    let (ev, st) = Self::load_ready_sources(tx, run_id, &needed).await?;
                    ready_events = ev;
                    ready_steps = st;
                }
            }
            let combined_events;
            let events_slice: &[Event] = if ready_events.is_empty() {
                control_events.as_slice()
            } else {
                let mut merged = Vec::with_capacity(control_events.len() + ready_events.len());
                merged.extend(control_events.iter().cloned());
                merged.extend(ready_events.iter().cloned());
                combined_events = merged;
                combined_events.as_slice()
            };
            let lookup = StepLookup::Indexed {
                ids: &step_ids,
                sources: &ready_steps,
            };
            let had_terminal_projection: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM session_terminal_projection WHERE run_id=? AND kind='head' AND entry_key='' AND json_extract(data,'$.private_tail')=?)",
            ).bind(run_id).bind(next_index as i64 - 1).fetch_one(&mut **tx).await.map_err(storage)?;
            let previous_terminal = terminal.clone();
            let Some(mut record) = prepare_session_native_record_with_state(
                &result.run,
                event,
                hook.as_ref(),
                params,
                projection,
                &records,
                terminal,
                events_slice,
                lookup,
            )?
            else {
                return Ok(Vec::new());
            };
            let mut ranges = Vec::new();
            let mut notices = Vec::new();
            for append in record.appends() {
                let row = sqlx::query(
                    "SELECT closed,chunk_count FROM streams WHERE run_id = ? AND name = ?",
                )
                .bind(run_id)
                .bind(&append.name)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?;
                let first_index = if let Some(row) = row {
                    if row.try_get::<i64, _>("closed").map_err(storage)? != 0 {
                        return Err(WorldError::Storage(
                            "Session terminal projection is already closed".into(),
                        ));
                    }
                    u64::try_from(row.try_get::<i64, _>("chunk_count").map_err(storage)?)
                        .map_err(|_| WorldError::Storage("Invalid Session terminal range".into()))?
                } else {
                    0
                };
                let chunk_count = append.chunks.len() as u64;
                let end = first_index
                    .checked_add(chunk_count)
                    .filter(|end| *end <= i64::MAX as u64)
                    .ok_or_else(|| WorldError::Storage("Session terminal range overflow".into()))?;
                for (offset, chunk) in append.chunks.iter().enumerate() {
                    let index = first_index + offset as u64;
                    sqlx::query(
                        "INSERT INTO stream_chunks (run_id,name,idx,bytes) VALUES (?,?,?,?)",
                    )
                    .bind(run_id)
                    .bind(&append.name)
                    .bind(index as i64)
                    .bind(chunk.as_slice())
                    .execute(&mut **tx)
                    .await
                    .map_err(storage)?;
                    notices.push(StoreNotice::StreamChunk {
                        run_id: run_id.clone(),
                        name: append.name.clone(),
                        index,
                    });
                }
                sqlx::query("INSERT INTO streams (run_id,name,closed,chunk_count) VALUES (?,?,0,?) ON CONFLICT(run_id,name) DO UPDATE SET chunk_count = excluded.chunk_count").bind(run_id).bind(&append.name).bind(end as i64).execute(&mut **tx).await.map_err(storage)?;
                ranges.push(PublicationRange {
                    name: append.name.clone(),
                    first_index,
                    chunk_count,
                });
            }
            match &mut record {
                SessionJournalRecord::NativeStart(record)
                | SessionJournalRecord::NativeIngress(record)
                | SessionJournalRecord::NativeTerminal(record) => record.ranges = ranges,
                _ => {
                    return Err(WorldError::Storage(
                        "Invalid native Session transaction".into(),
                    ));
                }
            }
            for name in record.close() {
                sqlx::query("INSERT INTO streams (run_id,name,closed,chunk_count) VALUES (?,?,1,0) ON CONFLICT(run_id,name) DO UPDATE SET closed = 1").bind(run_id).bind(name).execute(&mut **tx).await.map_err(storage)?;
                notices.push(StoreNotice::StreamClosed {
                    run_id: run_id.clone(),
                    name: name.clone(),
                });
            }
            let next_terminal = SessionTerminalState::fold_from_with_lookup(
                run_id,
                previous_terminal.clone(),
                next_index,
                std::slice::from_ref(&record),
                events_slice,
                lookup,
            )?;
            if let Some(state) = &next_terminal {
                Self::save_terminal_projection(
                    tx,
                    had_terminal_projection
                        .then_some(previous_terminal.as_ref())
                        .flatten(),
                    state,
                )
                .await?;
                if !had_terminal_projection {
                    for (index, row) in records.iter().enumerate() {
                        if let SessionJournalRecord::Publication(row) = row {
                            sqlx::query("INSERT OR IGNORE INTO session_publication_keys(run_id,publication_key,receipt_index) VALUES(?,?,?)")
                                .bind(run_id).bind(json(&row.key)?).bind(index as i64)
                                .execute(&mut **tx).await.map_err(storage)?;
                        }
                    }
                }
            }
            let bytes = record.encode()?;
            let count = next_index as i64;
            let native_event = match &record {
                SessionJournalRecord::NativeStart(record)
                | SessionJournalRecord::NativeIngress(record)
                | SessionJournalRecord::NativeTerminal(record) => &record.event_id,
                _ => return Err(WorldError::Storage("Invalid native Session receipt".into())),
            };
            sqlx::query("INSERT INTO session_native_publication_keys(run_id,event_id,receipt_index) VALUES(?,?,?)")
                .bind(run_id).bind(native_event).bind(count).execute(&mut **tx).await.map_err(storage)?;
            sqlx::query(
                "UPDATE session_execution_projection_head SET tail=? WHERE run_id=? AND tail=?",
            )
            .bind(count)
            .bind(run_id)
            .bind(count - 1)
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
            sqlx::query("INSERT INTO stream_chunks (run_id,name,idx,bytes) VALUES (?,?,?,?)")
                .bind(run_id)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .bind(count)
                .bind(bytes.as_ref())
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
            sqlx::query("INSERT INTO streams (run_id,name,closed,chunk_count) VALUES (?,?,0,?) ON CONFLICT(run_id,name) DO UPDATE SET chunk_count = excluded.chunk_count").bind(run_id).bind(PUBLICATION_RECEIPTS_STREAM).bind(count.checked_add(1).ok_or_else(|| WorldError::Storage("Session journal overflow".into()))?).execute(&mut **tx).await.map_err(storage)?;
            notices.push(StoreNotice::StreamChunk {
                run_id: run_id.clone(),
                name: PUBLICATION_RECEIPTS_STREAM.to_string(),
                index: next_index as u64,
            });
            Ok(notices)
        })
    }
}
/// The index proves only exact physical coverage. Native source/owner validation remains
/// with the Session adapter; an arbitrary JSON lookalike cannot create that authority.
fn exact_normalized_default(request: &OwnedPublication) -> bool {
    let Ok(binding) = serde_json::from_slice::<JsonValue>(&request.binding) else {
        return false;
    };
    if binding["detail"]["kind"] != "normalized" {
        return false;
    }
    let Ok(event) =
        serde_json::from_value::<adam_protocol::StreamEvent>(binding["detail"]["event"].clone())
    else {
        return false;
    };
    let expected = adam_protocol::encode_message_stream_event(&event);
    request.appends.iter().any(|append| {
        append.name == "default"
            && append.chunks.len() == 1
            && append.chunks[0].as_ref() == expected.as_ref()
    })
}

impl WorldStore for SqliteStore {
    fn put_journal_value_owned<'a>(
        &'a self,
        run_id: &'a str,
        value: JsonValue,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<JournalValueRef>> {
        Box::pin(async move {
            let encoded = journal_values::encode_content(value)?;
            let (mut tx, _permit) = self.write_transaction().await?;
            self.ensure_owner(&mut tx, run_id, owner, None).await?;
            encoded.store_values(&mut tx, run_id).await?;
            self.ensure_owner(&mut tx, run_id, owner, None).await?;
            tx.commit().await.map_err(storage)?;
            Ok(JournalValueRef {
                version: 2,
                digest: encoded.text,
            })
        })
    }

    fn get_journal_value<'a>(
        &'a self,
        run_id: &'a str,
        reference: &'a JournalValueRef,
    ) -> BoxFuture<'a, StoreResult<JsonValue>> {
        Box::pin(async move {
            reference.identity()?;
            if self.get_run_metadata(run_id).await?.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_owned()));
            }
            let root = serde_json::json!({"$adam.value": reference.digest}).to_string();
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let mut values = journal_values::decode_rows(
                &mut tx,
                run_id,
                vec![(root, journal_values::ENCODING_SHARED)],
            )
            .await?;
            tx.commit().await.map_err(storage)?;
            values
                .pop()
                .ok_or_else(|| WorldError::Storage("Stored session content is missing.".into()))
        })
    }

    fn get_journal_values<'a>(
        &'a self,
        run_id: &'a str,
        references: &'a [JournalValueRef],
    ) -> BoxFuture<'a, StoreResult<Vec<JsonValue>>> {
        Box::pin(async move {
            if references.len() > 500 {
                return Err(WorldError::InvalidRequest(
                    "Session content page exceeds 500 values".into(),
                ));
            }
            if self.get_run_metadata(run_id).await?.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.into()));
            }
            let mut roots = Vec::with_capacity(references.len());
            for reference in references {
                reference.identity()?;
                roots.push((
                    serde_json::json!({"$adam.value":reference.digest}).to_string(),
                    journal_values::ENCODING_SHARED,
                ));
            }
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let values = journal_values::decode_rows(&mut tx, run_id, roots).await?;
            tx.commit().await.map_err(storage)?;
            Ok(values)
        })
    }

    fn session_call_names_imported<'a>(&'a self, run: &'a str) -> BoxFuture<'a, StoreResult<bool>> {
        Box::pin(self.call_names_imported(run))
    }
    fn reserve_session_call_name_owned<'a>(
        &'a self,
        run: &'a str,
        known: Vec<String>,
        raw: Option<String>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<Option<String>>> {
        Box::pin(self.reserve_call_name(run, known, raw, owner))
    }
    fn supports_session_cursor(&self) -> bool {
        true
    }
    fn load_session_cursor<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionCursor>>> {
        Box::pin(self.session_cursor_read(run_id))
    }
    fn load_session_effect<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a crate::SessionEffectKey,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectRecord>>> {
        Box::pin(self.session_effect_read(run_id, key))
    }
    fn pending_session_effects<'a>(
        &'a self,
        run_id: &'a str,
        after: Option<&'a crate::SessionEffectKey>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectRecord>>> {
        Box::pin(self.session_effects_pending(run_id, after, limit))
    }
    fn session_cursor_receipts<'a>(
        &'a self,
        run_id: &'a str,
        after: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionCursorReceipt>>> {
        Box::pin(self.session_cursor_audit(run_id, after, limit))
    }
    fn commit_session_cursor_owned<'a>(
        &'a self,
        run_id: &'a str,
        commit: crate::SessionCursorCommit,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionCursorReceipt>> {
        Box::pin(self.session_cursor_commit(run_id, commit, owner))
    }

    fn commit_session_effects_owned<'a>(
        &'a self,
        run_id: &'a str,
        commit: crate::SessionEffectCommit,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionEffectReceipt>> {
        Box::pin(self.session_effect_commit(run_id, commit, owner))
    }
    fn load_session_effect_receipt<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectReceipt>>> {
        Box::pin(self.session_effect_receipt(run_id, key))
    }
    fn session_effect_receipts<'a>(
        &'a self,
        run_id: &'a str,
        after: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectReceipt>>> {
        Box::pin(self.session_effect_audit(run_id, after, limit))
    }

    fn supports_atomic_start_hook(&self) -> bool {
        true
    }

    fn supports_atomic_publication(&self) -> bool {
        true
    }

    fn session_projection_tail<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<i64>>> {
        Box::pin(async move {
            sqlx::query_scalar("SELECT tail FROM session_execution_projection_head WHERE run_id=?")
                .bind(run_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(storage)
        })
    }
    fn session_projection_entry<'a>(
        &'a self,
        run_id: &'a str,
        group: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<SessionProjectionEntry>>> {
        Box::pin(async move {
            let data: Option<String> = sqlx::query_scalar("SELECT data FROM session_execution_projection WHERE run_id=? AND kind=? AND entry_key=?")
                .bind(run_id).bind(group).bind(key).fetch_optional(&self.pool).await.map_err(storage)?;
            data.as_deref().map(parse).transpose()
        })
    }
    fn session_projection_entries<'a>(
        &'a self,
        run_id: &'a str,
        group: &'a str,
        partition: Option<&'a str>,
        active_only: bool,
        after: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<SessionProjectionEntry>>> {
        Box::pin(async move {
            if !(1..=500).contains(&limit) {
                return Err(WorldError::InvalidRequest(
                    "Session page size must be between 1 and 500".into(),
                ));
            }
            let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                "SELECT data FROM session_execution_projection WHERE run_id=",
            );
            query.push_bind(run_id).push(" AND kind=").push_bind(group);
            if let Some(partition) = partition {
                query.push(" AND partition_key=").push_bind(partition);
            }
            if active_only {
                query.push(" AND active=1");
            }
            if let Some(after) = after {
                query.push(" AND entry_key>").push_bind(after);
            }
            query
                .push(" ORDER BY entry_key LIMIT ")
                .push_bind(limit as i64);
            let rows: Vec<String> = query
                .build_query_scalar()
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            rows.iter().map(|data| parse(data)).collect()
        })
    }

    fn session_call_stream_coverage<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<bool>>> {
        Box::pin(async move {
            let covered: Option<bool> = sqlx::query_scalar(
                "SELECT NOT EXISTS (SELECT 1 FROM session_uncovered_call_chunks WHERE run_id = ?) FROM session_call_streams WHERE run_id = ?",
            ).bind(run_id).bind(run_id).fetch_optional(&self.pool).await.map_err(storage)?;
            Ok(covered)
        })
    }

    fn session_delivery_view<'a>(
        &'a self,
        run_id: &'a str,
        extra_steps: &'a [String],
        include_completed: bool,
    ) -> BoxFuture<'a, StoreResult<Option<SessionDeliveryView>>> {
        Box::pin(self.current_delivery_view(run_id, extra_steps, include_completed))
    }
    fn session_registered_sources<'a>(
        &'a self,
        run_id: &'a str,
        event_ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<SessionRegisteredSources>> {
        Box::pin(self.registered_sources(run_id, event_ids))
    }
    fn session_step_sources_by_id<'a>(
        &'a self,
        run_id: &'a str,
        ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<Vec<SessionStepSource>>> {
        Box::pin(async move {
            if ids.len() > 500 {
                return Err(WorldError::InvalidRequest(
                    "Session source selection exceeds 500 steps".into(),
                ));
            }
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let sources = Self::session_selected_step_sources(
                &mut tx,
                run_id,
                ids.iter().map(String::as_str),
            )
            .await?;
            tx.commit().await.map_err(storage)?;
            Ok(sources)
        })
    }

    fn session_publication<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a PublicationKey,
    ) -> BoxFuture<'a, StoreResult<Option<PublicationRecord>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let expired: Option<String> =
                sqlx::query_scalar("SELECT expired_at FROM runs WHERE run_id=?")
                    .bind(run_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
            if expired.is_some() {
                return Err(WorldError::RunExpired(run_id.into()));
            }
            let position:Option<i64>=sqlx::query_scalar("SELECT receipt_index FROM session_publication_keys WHERE run_id=? AND publication_key=?")
                .bind(run_id).bind(json(key)?).fetch_optional(&mut *tx).await.map_err(storage)?;
            if let Some(position) = position {
                let bytes: Vec<u8> = sqlx::query_scalar(
                    "SELECT bytes FROM stream_chunks WHERE run_id=? AND name=? AND idx=?",
                )
                .bind(run_id)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .bind(position)
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
                let record = PublicationRecord::decode(
                    &bytes,
                    u64::try_from(position).map_err(|e| WorldError::Storage(e.to_string()))?,
                )?;
                if record.key != *key {
                    return Err(WorldError::Storage(
                        "Session publication index differs".into(),
                    ));
                }
                tx.commit().await.map_err(storage)?;
                verify_publication_ranges(self, run_id, &record).await?;
                return Ok(Some(record));
            }
            let indexed:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_terminal_projection AS p JOIN streams AS s ON s.run_id=p.run_id AND s.name=? WHERE p.run_id=? AND p.kind='head' AND p.entry_key='' AND json_extract(p.data,'$.private_tail')+1=s.chunk_count)")
                .bind(PUBLICATION_RECEIPTS_STREAM).bind(run_id).fetch_one(&mut *tx).await.map_err(storage)?;
            if indexed {
                return Ok(None);
            }
            // Schema 1 predates the index. Bound reads while finding its exact receipt.
            let mut next = 0_i64;
            loop {
                let rows=sqlx::query("SELECT idx,bytes FROM stream_chunks WHERE run_id=? AND name=? AND idx>=? ORDER BY idx LIMIT 16")
                    .bind(run_id).bind(PUBLICATION_RECEIPTS_STREAM).bind(next).fetch_all(&mut *tx).await.map_err(storage)?;
                if rows.is_empty() {
                    return Ok(None);
                }
                for row in rows {
                    let index: i64 = row.try_get("idx").map_err(storage)?;
                    if index != next {
                        return Err(WorldError::Storage(
                            "Session publication page changed".into(),
                        ));
                    }
                    let bytes: Vec<u8> = row.try_get("bytes").map_err(storage)?;
                    if let SessionJournalRecord::Publication(record) =
                        SessionJournalRecord::decode(&bytes, next as u64)?
                        && record.key == *key
                    {
                        tx.commit().await.map_err(storage)?;
                        verify_publication_ranges(self, run_id, &record).await?;
                        return Ok(Some(record));
                    }
                    next += 1;
                }
            }
        })
    }

    fn publish_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: OwnedPublication,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<PublicationReceipt>> {
        Box::pin(async move {
            let (mut tx, _write_permit) = self.write_transaction().await?;
            self.ensure_owner(&mut tx, run_id, owner, None).await?;
            let owned_step = owner
                .step
                .as_ref()
                .ok_or(WorldError::ExecutionOwnershipLost)?;
            let rows =
                sqlx::query("SELECT data, encoding FROM steps WHERE run_id = ? AND step_id = ?")
                    .bind(run_id)
                    .bind(&owned_step.step_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(storage)?;
            let step = match rows.first() {
                Some(row) => self.run_step_shared(&mut tx, run_id, row).await?,
                None => return Err(WorldError::ExecutionOwnershipLost),
            };
            request.validate(owner, &step)?;
            let request_ready_steps = transition_ready_step_ids(&request.transition);
            let current = Self::current_terminal_for_publication(&mut tx, run_id, &request).await?;
            let indexed = current.is_some();
            let (records, terminal, control_events, ready_events, step_ids, ready_steps) =
                if let Some((state, events, sources)) = current {
                    let ids = sources
                        .iter()
                        .map(|source| source.step.step_id.clone())
                        .collect();
                    (
                        Arc::new(Vec::new()),
                        Some(state),
                        Arc::new(events),
                        Vec::new(),
                        ids,
                        sources,
                    )
                } else {
                    self.fold_session_journal(&mut tx, run_id, &request_ready_steps)
                        .await?
                };
            let count = if indexed {
                terminal
                    .as_ref()
                    .expect("indexed state")
                    .private_tail
                    .checked_add(1)
            } else {
                i64::try_from(records.len()).ok()
            }
            .ok_or_else(|| WorldError::Storage("Publication journal overflow".into()))?;
            let existing: Option<i64> = sqlx::query_scalar(
                "SELECT receipt_index FROM session_publication_keys WHERE run_id=? AND publication_key=?",
            ).bind(run_id).bind(json(&request.key)?).fetch_optional(&mut *tx).await.map_err(storage)?;
            if let Some(index) = existing {
                let bytes: Vec<u8> = sqlx::query_scalar(
                    "SELECT bytes FROM stream_chunks WHERE run_id=? AND name=? AND idx=?",
                )
                .bind(run_id)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .bind(index)
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
                let record = PublicationRecord::decode(&bytes, index as u64)?;
                if !record.matches(&request) {
                    return Err(WorldError::EntityConflict(
                        "Publication key already has different bytes".into(),
                    ));
                }
                for (append, range) in record.appends.iter().zip(&record.receipt.ranges) {
                    let actual: Vec<Vec<u8>> = sqlx::query_scalar(
                        "SELECT bytes FROM stream_chunks WHERE run_id=? AND name=? AND idx>=? AND idx<? ORDER BY idx",
                    ).bind(run_id).bind(&range.name).bind(range.first_index as i64)
                        .bind((range.first_index + range.chunk_count) as i64)
                        .fetch_all(&mut *tx).await.map_err(storage)?;
                    if actual != append.chunks {
                        return Err(WorldError::Storage(
                            "Publication range differs from its receipt".into(),
                        ));
                    }
                }
                self.ensure_owner(&mut tx, run_id, owner, None).await?;
                tx.commit().await.map_err(storage)?;
                return Ok(record.receipt);
            }
            for (index, record) in records.iter().enumerate() {
                if let SessionJournalRecord::Publication(record) = record
                    && record.key == request.key
                {
                    // A kept record is compacted: compare the request with its exact stored
                    // bytes, read back for this one record.
                    let stored = if record.is_compacted() {
                        let bytes: Vec<u8> = sqlx::query_scalar(
                            "SELECT bytes FROM stream_chunks WHERE run_id = ? AND name = ? AND idx = ?",
                        )
                        .bind(run_id)
                        .bind(PUBLICATION_RECEIPTS_STREAM)
                        .bind(index as i64)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(storage)?;
                        Some(PublicationRecord::decode(&bytes, index as u64)?)
                    } else {
                        None
                    };
                    if !stored.as_ref().unwrap_or(record).matches(&request) {
                        return Err(WorldError::EntityConflict(
                            "Publication key already has different bytes".into(),
                        ));
                    }
                    self.ensure_owner(&mut tx, run_id, owner, None).await?;
                    tx.commit().await.map_err(storage)?;
                    return Ok(record.receipt.clone());
                }
            }
            let combined_events;
            let events_slice: &[Event] = if ready_events.is_empty() {
                control_events.as_slice()
            } else {
                let mut merged = Vec::with_capacity(control_events.len() + ready_events.len());
                merged.extend(control_events.iter().cloned());
                merged.extend(ready_events.iter().cloned());
                combined_events = merged;
                combined_events.as_slice()
            };
            let lookup = StepLookup::Indexed {
                ids: &step_ids,
                sources: &ready_steps,
            };
            validate_session_transition_with_lookup(
                terminal.clone(),
                &request,
                events_slice,
                lookup,
            )?;
            if request.expected_receipt_tail != count - 1 {
                return Err(WorldError::EntityConflict(
                    "Publication receipt tail changed".into(),
                ));
            }
            let mut ranges = Vec::with_capacity(request.appends.len());
            for append in &request.appends {
                let row = sqlx::query(
                    "SELECT closed, chunk_count FROM streams WHERE run_id = ? AND name = ?",
                )
                .bind(run_id)
                .bind(&append.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(storage)?;
                let first_index = if let Some(row) = row {
                    if row.try_get::<i64, _>("closed").map_err(storage)? != 0 {
                        return Err(WorldError::EntityConflict(format!(
                            "Stream \"{}\" is closed",
                            append.name
                        )));
                    }
                    u64::try_from(row.try_get::<i64, _>("chunk_count").map_err(storage)?)
                        .map_err(|error| WorldError::Storage(error.to_string()))?
                } else {
                    0
                };
                first_index
                    .checked_add(append.chunks.len() as u64)
                    .filter(|end| *end <= i64::MAX as u64)
                    .ok_or_else(|| WorldError::Storage("Publication range overflow".into()))?;
                ranges.push(PublicationRange {
                    name: append.name.clone(),
                    first_index,
                    chunk_count: append.chunks.len() as u64,
                });
            }
            let receipt = PublicationReceipt {
                key: request.key.clone(),
                committed_attempt: owned_step.attempt,
                receipt_index: count as u64,
                ranges,
            };
            let record = PublicationRecord::new(&request, receipt.clone());
            let next_terminal = SessionTerminalState::fold_from_with_lookup(
                run_id,
                terminal.clone(),
                count as usize,
                &[SessionJournalRecord::Publication(record.clone())],
                events_slice,
                lookup,
            )?;
            if let Some(state) = &next_terminal {
                Self::save_terminal_projection(
                    &mut tx,
                    indexed.then_some(terminal.as_ref()).flatten(),
                    state,
                )
                .await?;
            }
            // A legacy import indexes its verified receipts once; subsequent writes use only
            // the selected key and current rows, including after a process restart.
            if !indexed {
                for (index, row) in records.iter().enumerate() {
                    if let SessionJournalRecord::Publication(row) = row {
                        sqlx::query("INSERT OR IGNORE INTO session_publication_keys(run_id,publication_key,receipt_index) VALUES(?,?,?)")
                            .bind(run_id).bind(json(&row.key)?).bind(index as i64)
                            .execute(&mut *tx).await.map_err(storage)?;
                    }
                }
            }
            sqlx::query("INSERT INTO session_publication_keys(run_id,publication_key,receipt_index) VALUES(?,?,?)")
                .bind(run_id).bind(json(&request.key)?).bind(count)
                .execute(&mut *tx).await.map_err(storage)?;
            let bytes = record.encode()?;
            let covered_default = exact_normalized_default(&request);

            for (append, range) in request.appends.iter().zip(&receipt.ranges) {
                for (offset, chunk) in append.chunks.iter().enumerate() {
                    if let Err(error) = sqlx::query(
                        "INSERT INTO stream_chunks (run_id, name, idx, bytes) VALUES (?, ?, ?, ?)",
                    )
                    .bind(run_id)
                    .bind(&append.name)
                    .bind((range.first_index + offset as u64) as i64)
                    .bind(chunk.as_ref())
                    .execute(&mut *tx)
                    .await
                    {
                        return Err(rollback_publication_write(tx, error).await);
                    }
                }
                if let Err(error) = sqlx::query("INSERT INTO streams (run_id, name, closed, chunk_count) VALUES (?, ?, 0, ?) ON CONFLICT(run_id, name) DO UPDATE SET chunk_count = excluded.chunk_count")
                    .bind(run_id).bind(&append.name).bind((range.first_index + range.chunk_count) as i64)
                    .execute(&mut *tx).await {
                    return Err(rollback_publication_write(tx, error).await);
                }
            }
            if let Err(error) = sqlx::query(
                "INSERT INTO stream_chunks (run_id, name, idx, bytes) VALUES (?, ?, ?, ?)",
            )
            .bind(run_id)
            .bind(PUBLICATION_RECEIPTS_STREAM)
            .bind(count)
            .bind(bytes.as_ref())
            .execute(&mut *tx)
            .await
            {
                return Err(rollback_publication_write(tx, error).await);
            }
            if let Err(error) = sqlx::query("INSERT INTO streams (run_id, name, closed, chunk_count) VALUES (?, ?, 0, ?) ON CONFLICT(run_id, name) DO UPDATE SET chunk_count = excluded.chunk_count")
                .bind(run_id).bind(PUBLICATION_RECEIPTS_STREAM).bind(count.checked_add(1).ok_or_else(|| WorldError::Storage("Publication journal overflow".into()))?)
                .execute(&mut *tx).await {
                    return Err(rollback_publication_write(tx, error).await);
                }
            Self::commit_execution_projection(&mut tx, run_id, &request, count).await?;
            if covered_default {
                for range in receipt
                    .ranges
                    .iter()
                    .filter(|range| range.name == "default")
                {
                    sqlx::query(
                        "DELETE FROM session_uncovered_call_chunks WHERE run_id = ? AND idx = ?",
                    )
                    .bind(run_id)
                    .bind(range.first_index as i64)
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
                }
            }
            for name in &request.close {
                if let Err(error) = sqlx::query("INSERT INTO streams (run_id, name, closed, chunk_count) VALUES (?, ?, 1, 0) ON CONFLICT(run_id, name) DO UPDATE SET closed = 1")
                    .bind(run_id).bind(name).execute(&mut *tx).await {
                    return Err(rollback_publication_write(tx, error).await);
                }
            }
            self.ensure_owner(&mut tx, run_id, owner, None).await?;
            tx.commit().await.map_err(storage)?;
            for range in &receipt.ranges {
                for index in range.first_index..range.first_index + range.chunk_count {
                    self.notify(StoreNotice::StreamChunk {
                        run_id: run_id.to_string(),
                        name: range.name.clone(),
                        index,
                    });
                }
            }
            self.notify(StoreNotice::StreamChunk {
                run_id: run_id.to_string(),
                name: PUBLICATION_RECEIPTS_STREAM.to_string(),
                index: receipt.receipt_index,
            });
            for name in request.close {
                self.notify(StoreNotice::StreamClosed {
                    run_id: run_id.to_string(),
                    name,
                });
            }
            Ok(receipt)
        })
    }

    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        self.create_event_inner(run_id, request, params, None, None)
    }
    fn verify_session_terminal_publication<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let (mut tx, _permit) = self.write_transaction().await?;
            let run = Self::load_run(&mut *tx, run_id).await?;
            if run.expired_at.is_some() && run.is_terminal() {
                tx.commit().await.map_err(storage)?;
                return Ok(());
            }
            let (records, _, _) = self.session_journal(&mut tx, run_id).await?;
            let (control_events, _) = self.session_control_sources(&mut tx, run_id).await?;
            let mut ready_step_ids = Vec::new();
            for record in records.iter() {
                if let SessionJournalRecord::Publication(pub_rec) = record {
                    ready_step_ids.extend(transition_ready_step_ids(&pub_rec.transition));
                }
            }
            let (ready_events, _ready_steps) =
                Self::load_ready_sources(&mut tx, run_id, &ready_step_ids).await?;
            let sources = Self::session_step_sources_inner(&mut tx, run_id).await?;
            let mut events = (*control_events).clone();
            events.extend(ready_events);
            verify_terminal_records_with_lookup(
                &run,
                &records,
                &events,
                StepLookup::Sources(&sources),
            )?;
            tx.commit().await.map_err(storage)?;
            Ok(())
        })
    }

    fn create_session_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
        projection: NativeSessionEventProjection,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        self.create_event_inner(run_id, request, params, None, Some(projection))
    }

    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        self.create_event_inner(Some(run_id), request, params, Some(owner), None)
    }

    fn list_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        Box::pin(async move {
            let run = Self::load_run(&self.pool, run_id).await?;
            if run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            // One read transaction: the rows and the values they point to come from one snapshot.
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let rows = sqlx::query(&format!("SELECT {EVENT_COLUMNS} FROM events WHERE run_id = ? AND slot > ? ORDER BY slot LIMIT ?"))
                .bind(run_id)
                .bind(after_slot as i64)
                .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                .fetch_all(&mut *tx)
                .await
                .map_err(storage)?;
            let events = events_from_rows(&mut tx, run_id, &rows).await?;
            tx.commit().await.map_err(storage)?;
            Ok(events)
        })
    }

    fn list_replay_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        Box::pin(async move {
            let run = Self::load_run(&self.pool, run_id).await?;
            if run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            let mut tx = self.pool.begin().await.map_err(storage)?;
            // Remove the shared-value reference before expansion, so replay never loads all
            // historical snapshots merely to retain their event identities.
            let columns = EVENT_COLUMNS.replace(", data,", ", CASE event_type WHEN 'step_created' THEN json_set(data, '$.input', NULL) WHEN 'step_completed' THEN json_set(data, '$.result', NULL) ELSE data END AS data,");
            let rows = sqlx::query(&format!(
                "SELECT {columns} FROM events WHERE run_id = ? AND slot > ? ORDER BY slot LIMIT ?"
            ))
            .bind(run_id)
            .bind(after_slot as i64)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
            let events = events_from_rows(&mut tx, run_id, &rows).await?;
            tx.commit().await.map_err(storage)?;
            Ok(events)
        })
    }

    fn list_session_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        Box::pin(async move {
            let run = Self::load_run(&self.pool, run_id).await?;
            if run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let columns = session_event_columns();
            let rows = sqlx::query(&format!(
                "SELECT {columns} FROM events WHERE run_id = ? AND slot > ? ORDER BY slot LIMIT ?"
            ))
            .bind(run_id)
            .bind(after_slot as i64)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
            let events = events_from_rows(&mut tx, run_id, &rows).await?;
            tx.commit().await.map_err(storage)?;
            Ok(events)
        })
    }

    fn session_step_sources<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Vec<SessionStepSource>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let sources = Self::session_step_sources_inner(&mut tx, run_id).await?;
            tx.commit().await.map_err(storage)?;
            Ok(sources)
        })
    }

    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        Box::pin(async move {
            let run = Self::load_run(&self.pool, run_id).await?;
            if run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            Ok(run)
        })
    }

    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<WorkflowRunMetadata>> {
        Box::pin(async move {
            // Deliberately select no input/output/error/context/cancellation payload columns.
            let row = sqlx::query("SELECT run_id, status, attributes, created_at, expired_at FROM runs WHERE run_id = ?")
                .bind(run_id).fetch_optional(&self.pool).await.map_err(storage)?
                .ok_or_else(|| WorldError::RunNotFound(run_id.into()))?;
            let status: String = row.try_get("status").map_err(storage)?;
            let attributes: String = row.try_get("attributes").map_err(storage)?;
            Ok(WorkflowRunMetadata {
                run_id: row.try_get("run_id").map_err(storage)?,
                status: RunStatus::parse(&status)
                    .ok_or_else(|| WorldError::Storage("Invalid run status metadata.".into()))?,
                attributes: WorkflowRunMetadata::ownership_attributes(parse(&attributes)?),
                created_at: parse_ts(&row.try_get::<String, _>("created_at").map_err(storage)?)?,
                expired_at: parse_opt_ts(row.try_get("expired_at").map_err(storage)?)?,
            })
        })
    }

    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>> {
        Box::pin(async move {
            let limit = if params.limit == 0 { 50 } else { params.limit };
            let rows = sqlx::query(&format!("SELECT {RUN_COLUMNS} FROM runs WHERE expired_at IS NULL ORDER BY created_at DESC, run_id DESC"))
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
            let (mut tx, _write_permit) = self.write_transaction().await?;
            let mut run = Self::load_run(&mut *tx, run_id).await?;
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
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let rows =
                sqlx::query("SELECT data, encoding FROM steps WHERE run_id = ? AND step_id = ?")
                    .bind(run_id)
                    .bind(step_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(storage)?;
            let step = match rows.first() {
                Some(row) => (*self.run_step_shared(&mut tx, run_id, row).await?).clone(),
                None => {
                    tx.commit().await.map_err(storage)?;
                    return Err(WorldError::StepNotFound {
                        run_id: run_id.to_string(),
                        step_id: step_id.to_string(),
                    });
                }
            };
            tx.commit().await.map_err(storage)?;
            Ok(step)
        })
    }

    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let rows =
                sqlx::query("SELECT data, encoding FROM steps WHERE run_id = ? ORDER BY step_id")
                    .bind(run_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(storage)?;
            let steps = self
                .run_steps_shared(&mut tx, run_id, &rows)
                .await?
                .into_iter()
                .map(|step| (*step).clone())
                .collect();
            tx.commit().await.map_err(storage)?;
            Ok(steps)
        })
    }

    fn list_steps_shared<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Vec<Arc<Step>>>> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await.map_err(storage)?;
            let rows =
                sqlx::query("SELECT data, encoding FROM steps WHERE run_id = ? ORDER BY step_id")
                    .bind(run_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(storage)?;
            let steps = self.run_steps_shared(&mut tx, run_id, &rows).await?;
            tx.commit().await.map_err(storage)?;
            Ok(steps)
        })
    }

    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        Box::pin(async move {
            let row = sqlx::query("SELECT data FROM hooks WHERE hook_id = ?")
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
            let mut conn = self.pool.acquire().await.map_err(storage)?;
            self.active_token_owner(&mut conn, token, now)
                .await?
                .ok_or_else(|| WorldError::HookNotFound(token.to_string()))
        })
    }

    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>> {
        Box::pin(async move {
            let rows = sqlx::query("SELECT data FROM hooks WHERE run_id = ? ORDER BY hook_id")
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
            let rows = sqlx::query("SELECT data FROM waits WHERE run_id = ? ORDER BY wait_id")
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
        self.stream_write_inner(run_id, name, chunks, None)
    }
    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        self.stream_write_inner(run_id, name, chunks, Some(owner))
    }

    fn stream_close<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.stream_close_inner(run_id, name, None)
    }
    fn stream_close_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.stream_close_inner(run_id, name, Some(owner))
    }

    fn stream_info<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<StreamInfo>> {
        Box::pin(async move {
            if let Ok(run) = Self::load_run(&self.pool, run_id).await
                && run.expired_at.is_some()
            {
                return Err(WorldError::StreamExpired {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                });
            }
            let row = sqlx::query(
                "SELECT closed, chunk_count FROM streams WHERE run_id = ? AND name = ?",
            )
            .bind(run_id)
            .bind(name)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
            Ok(match row {
                Some(row) => StreamInfo {
                    tail_index: row.try_get::<i64, _>("chunk_count").map_err(storage)? - 1,
                    done: row.try_get::<i64, _>("closed").map_err(storage)? != 0,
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
            let rows = sqlx::query("SELECT bytes FROM stream_chunks WHERE run_id = ? AND name = ? AND idx >= ? ORDER BY idx LIMIT ?")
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
            #[cfg(feature = "test-seams")]
            self.stream_read_bytes.fetch_add(
                chunks.iter().map(|chunk| chunk.len() as u64).sum(),
                std::sync::atomic::Ordering::Relaxed,
            );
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
            let rows = sqlx::query("SELECT name FROM streams WHERE run_id = ?")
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
            let (mut tx, _write_permit) = self.write_transaction().await?;
            let now_text = ts(now);
            let rows = sqlx::query(
                "SELECT run_id FROM runs WHERE expired_at IS NULL AND status IN ('pending', 'running') AND (lease_expires_at IS NULL OR lease_expires_at <= ?1) AND ((wake_at IS NOT NULL AND wake_at <= ?1) OR lease_expires_at IS NOT NULL) AND (?2 IS NULL OR deployment_id = ?2) ORDER BY wake_at LIMIT ?3",
            )
            .bind(&now_text)
            .bind(deployment_id)
            .bind(limit as i64)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
            let expires_at = now + chrono::Duration::milliseconds(lease_ms);
            let mut claimed = Vec::new();
            for row in rows {
                if claimed.len() >= limit {
                    break;
                }
                let run_id: String = row.try_get("run_id").map_err(storage)?;
                let generation = crate::ids::create_worker_id();
                Self::register_session_writer(&mut tx, &run_id, &generation).await?;
                sqlx::query("UPDATE runs SET lease_worker = ?, lease_expires_at = ?, lease_generation = ?, wake_at = NULL WHERE run_id = ?")
                    .bind(worker_id)
                    .bind(ts(expires_at))
                    .bind(&generation)
                    .bind(&run_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
                claimed.push(RunLease {
                    run_id,
                    worker_id: worker_id.to_string(),
                    generation,
                    expires_at,
                });
            }
            tx.commit().await.map_err(storage)?;
            Ok(claimed)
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
            let (mut tx, _write_permit) = self.write_transaction().await?;
            let run = Self::load_run(&mut *tx, run_id).await?;
            if run.is_terminal() || run.expired_at.is_some() {
                return Ok(None);
            }
            let row =
                sqlx::query("SELECT lease_worker, lease_expires_at, lease_generation FROM runs WHERE run_id = ?")
                    .bind(run_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(storage)?;
            let owner: Option<String> = row.try_get("lease_worker").map_err(storage)?;
            let expires: Option<DateTime<Utc>> =
                parse_opt_ts(row.try_get("lease_expires_at").map_err(storage)?)?;
            if owner.as_deref().is_some_and(|o| o != worker_id) && expires.is_some_and(|e| e > now)
            {
                return Ok(None);
            }
            let current_generation: Option<String> =
                row.try_get("lease_generation").map_err(storage)?;
            let generation = if expires.is_some_and(|expires| expires > now) {
                match current_generation.filter(|generation| !generation.is_empty()) {
                    Some(generation) if owner.as_deref() == Some(worker_id) => generation,
                    _ => return Ok(None),
                }
            } else {
                crate::ids::create_worker_id()
            };
            let expires_at = now + chrono::Duration::milliseconds(lease_ms);
            Self::register_session_writer(&mut tx, run_id, &generation).await?;
            sqlx::query("UPDATE runs SET lease_worker = ?, lease_expires_at = ?, lease_generation = ?, wake_at = NULL WHERE run_id = ?")
                .bind(worker_id)
                .bind(ts(expires_at))
                .bind(&generation)
                .bind(run_id)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            tx.commit().await.map_err(storage)?;
            Ok(Some(RunLease {
                run_id: run_id.to_string(),
                worker_id: worker_id.to_string(),
                generation,
                expires_at,
            }))
        })
    }

    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        Box::pin(async move {
            let _write_permit = self.write_permit().await;
            let now = now.max(self.clock.now());
            let expires_at = now + chrono::Duration::milliseconds(lease_ms);
            if generation.is_empty() {
                return Ok(false);
            }
            let result = sqlx::query("UPDATE runs SET lease_expires_at = ? WHERE run_id = ? AND lease_worker = ? AND lease_generation = ? AND lease_expires_at > ?")
                .bind(ts(expires_at))
                .bind(run_id)
                .bind(worker_id)
                .bind(generation)
                .bind(ts(now))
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
        generation: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let (mut tx, _write_permit) = self.write_transaction().await?;
            let now = self.clock.now();
            let Ok(run) = Self::load_run(&mut *tx, run_id).await else {
                return Ok(());
            };
            // Events the worker never saw mean the run must run again right away.
            let next_wake = if run.event_count > seen_event_count {
                Some(now)
            } else {
                wake_at
            };
            if generation.is_empty() {
                return Err(WorldError::ExecutionOwnershipLost);
            }
            let result = sqlx::query("UPDATE runs SET lease_worker = NULL, lease_expires_at = NULL, lease_generation = NULL, wake_at = ?4 WHERE run_id = ?1 AND lease_worker = ?2 AND lease_generation = ?3")
                .bind(run_id)
                .bind(worker_id)
                .bind(generation)
                .bind(opt_ts(next_wake))
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            if result.rows_affected() != 1 {
                return Err(WorldError::ExecutionOwnershipLost);
            }
            tx.commit().await.map_err(storage)?;
            if next_wake.is_some_and(|at| at <= now) {
                self.notify(StoreNotice::RunDue {
                    run_id: run_id.to_string(),
                });
            }
            Ok(())
        })
    }

    fn wake_run<'a>(
        &'a self,
        run_id: &'a str,
        at: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let _write_permit = self.write_permit().await;
            let result = sqlx::query("UPDATE runs SET wake_at = CASE WHEN wake_at IS NULL OR ?2 < wake_at THEN ?2 ELSE wake_at END WHERE run_id = ?1")
                .bind(run_id)
                .bind(ts(at))
                .execute(&self.pool)
                .await
                .map_err(storage)?;
            if result.rows_affected() == 0 {
                return Err(WorldError::RunNotFound(run_id.to_string()));
            }
            self.notify(StoreNotice::RunDue {
                run_id: run_id.to_string(),
            });
            Ok(())
        })
    }

    fn list_retention_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        Box::pin(async move {
            let rows = sqlx::query("SELECT run_id FROM runs WHERE expired_at IS NULL AND retention_expires_at IS NOT NULL AND retention_expires_at <= ? ORDER BY retention_expires_at LIMIT ?")
                .bind(ts(now))
                .bind(limit as i64)
                .fetch_all(&self.pool)
                .await
                .map_err(storage)?;
            rows.iter()
                .map(|row| row.try_get::<String, _>("run_id").map_err(storage))
                .collect()
        })
    }

    fn record_worker_claims<'a>(
        &'a self,
        worker_id: &'a str,
        deployments: Option<&'a [String]>,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let deployments = deployments.map(|ids| json(&ids)).transpose()?;
            let (mut tx, _write_permit) = self.write_transaction().await?;
            sqlx::query("INSERT INTO worker_claims (worker_id, deployments, seen_at) VALUES (?, ?, ?) ON CONFLICT(worker_id) DO UPDATE SET deployments = excluded.deployments, seen_at = excluded.seen_at")
                .bind(worker_id)
                .bind(deployments)
                .bind(ts(now))
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            tx.commit().await.map_err(storage)?;
            Ok(())
        })
    }

    fn list_unclaimed_runs<'a>(
        &'a self,
        live_since: DateTime<Utc>,
        idle_before: DateTime<Utc>,
        forget_before: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        Box::pin(async move {
            let (mut tx, _write_permit) = self.write_transaction().await?;
            sqlx::query("DELETE FROM worker_claims WHERE seen_at < ?")
                .bind(ts(forget_before))
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            // A live worker with NULL deployments claims every deployment.
            let rows = sqlx::query(
                "SELECT run_id FROM runs WHERE expired_at IS NULL AND status IN ('pending', 'running') \
                 AND updated_at <= ?2 AND (lease_expires_at IS NULL OR lease_expires_at <= ?3) \
                 AND EXISTS (SELECT 1 FROM worker_claims WHERE seen_at >= ?1) \
                 AND NOT EXISTS (SELECT 1 FROM worker_claims w WHERE w.seen_at >= ?1 AND (w.deployments IS NULL \
                     OR EXISTS (SELECT 1 FROM json_each(w.deployments) d WHERE d.value = runs.deployment_id))) \
                 ORDER BY updated_at LIMIT ?4",
            )
            .bind(ts(live_since))
            .bind(ts(idle_before))
            .bind(ts(self.clock.now()))
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
            tx.commit().await.map_err(storage)?;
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
            let (mut tx, _write_permit) = self.write_transaction().await?;
            purge_run_payloads(&mut tx, run_id, now).await?;
            tx.commit().await.map_err(storage)?;
            // A purged run is expired: nothing reads it again.
            self.end_run_caches(run_id);
            Ok(())
        })
    }

    fn subscribe(&self) -> broadcast::Receiver<StoreNotice> {
        self.notices.subscribe()
    }

    fn release_run_caches(&self, run_id: &str) {
        self.drop_run_caches(run_id);
    }
}

#[cfg(test)]
mod publication_write_failure_tests {
    use super::*;

    async fn pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE write_probe (value INTEGER UNIQUE)")
            .execute(&pool)
            .await
            .unwrap();
        pool
    }

    #[tokio::test]
    async fn confirmed_physical_rollback_removes_uncommitted_rows() {
        let pool = pool().await;
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO write_probe VALUES (1)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let error = rollback_publication_write(
            tx,
            sqlx::Error::Io(std::io::Error::other("fixture physical write failure")),
        )
        .await;
        assert!(matches!(error, WorldError::PublicationWriteNotCommitted(_)));
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM write_probe")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
        pool.close().await;
    }

    #[tokio::test]
    async fn rolled_back_constraint_failure_is_not_physical_io() {
        let pool = pool().await;
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO write_probe VALUES (1)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let original = sqlx::query("INSERT INTO write_probe VALUES (1)")
            .execute(&mut *tx)
            .await
            .unwrap_err();
        let error = rollback_publication_write(tx, original).await;
        assert!(matches!(error, WorldError::Storage(_)));
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM write_probe")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
        pool.close().await;
    }

    #[tokio::test]
    async fn unconfirmed_rollback_preserves_original_error_without_retry_proof() {
        let pool = pool().await;
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("ROLLBACK").execute(&mut *tx).await.unwrap();
        let error = rollback_publication_write(
            tx,
            sqlx::Error::Io(std::io::Error::other("first physical failure")),
        )
        .await;
        assert!(matches!(error, WorldError::Storage(_)));
        assert!(error.to_string().contains("first physical failure"));
        assert!(error.to_string().contains("rollback was not confirmed"));
        pool.close().await;
    }
}

#[cfg(test)]
mod begin_task_failure_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use serde_json::json;
    use sqlx::TransactionManager;
    use sqlx::sqlite::SqliteTransactionManager;

    use super::*;

    /// A failure inside the owned BEGIN task must become a storage error, release the FIFO
    /// permit, and leave the original journal available for a following public append.
    #[tokio::test]
    async fn begin_task_panic_is_typed_and_leaves_durable_writer_usable() {
        let directory = tempfile::Builder::new()
            .prefix("store-begin-task-panic-")
            .tempdir()
            .expect("owned SQLite failure fixture")
            .keep();
        eprintln!(
            "STORE_BEGIN_TASK_PANIC_RETAINED_CELL={}",
            directory.display()
        );
        let path = directory.join("world.sqlite");
        let mut store = SqliteStore::open_with_pool_size(&path, 1)
            .await
            .expect("initial durable store");
        let original = store
            .create_event(
                None,
                CreateEvent::new(
                    None,
                    EventData::RunCreated {
                        deployment_id: "begin-task-failure-test".into(),
                        workflow_name: "durable-writer-continuity".into(),
                        input: json!({"preserved": "original"}),
                        attributes: None,
                        allow_reserved_attributes: false,
                        execution_context: None,
                    },
                ),
                CreateEventParams::default(),
            )
            .await
            .expect("committed original run");
        let run_id = original.run.run_id;
        let baseline = store
            .list_events(&run_id, 0, 32)
            .await
            .expect("original durable journal");
        let baseline_json = serde_json::to_value(&baseline).expect("original journal snapshot");

        // SQLx executes this public pool callback on the acquiring task. Arm it only after
        // setup, so the actual task spawned by write_transaction panics during pool.begin_with.
        let armed = Arc::new(AtomicBool::new(false));
        let panics = Arc::new(AtomicUsize::new(0));
        let callback_armed = Arc::clone(&armed);
        let callback_panics = Arc::clone(&panics);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false)
            .before_acquire(move |_connection, _metadata| {
                let armed = Arc::clone(&callback_armed);
                let panics = Arc::clone(&callback_panics);
                Box::pin(async move {
                    if armed.swap(false, Ordering::SeqCst) {
                        panics.fetch_add(1, Ordering::SeqCst);
                        panic!("injected BEGIN acquisition task panic");
                    }
                    Ok(true)
                })
            })
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .journal_mode(SqliteJournalMode::Wal),
            )
            .await
            .expect("test-only public SQLx pool callback");
        store.pool.close().await;
        store.pool = pool;
        armed.store(true, Ordering::SeqCst);

        let Err(error) = store
            .create_event(
                Some(&run_id),
                CreateEvent::new(None, EventData::RunStarted {}),
                CreateEventParams::default(),
            )
            .await
        else {
            panic!("a panicked BEGIN task must not report an append success");
        };
        let WorldError::Storage(message) = error else {
            panic!("a panicked BEGIN task must retain the typed storage error");
        };
        assert!(message.starts_with("SQLite transaction initialization task failed: "));
        assert!(message.contains("injected BEGIN acquisition task panic"));
        assert_eq!(panics.load(Ordering::SeqCst), 1);
        assert_eq!(store.write_lock.available_permits(), 1);
        let after_failure = store
            .list_events(&run_id, 0, 32)
            .await
            .expect("journal remains readable after BEGIN task panic");
        assert_eq!(
            serde_json::to_value(&after_failure).expect("journal after failed append"),
            baseline_json,
        );
        {
            let connection = store
                .pool
                .acquire()
                .await
                .expect("recovered pool connection");
            assert_eq!(
                SqliteTransactionManager::get_transaction_depth(&connection),
                0
            );
        }

        store
            .create_event(
                Some(&run_id),
                CreateEvent::new(None, EventData::RunStarted {}),
                CreateEventParams::default(),
            )
            .await
            .expect("following public append succeeds");
        let recovered = store
            .list_events(&run_id, 0, 32)
            .await
            .expect("journal after following public append");
        assert_eq!(recovered.len(), 2);
        assert_eq!(
            serde_json::to_value(&recovered[..1]).expect("retained original journal entry"),
            baseline_json,
        );
        assert!(matches!(recovered[1].data, EventData::RunStarted {}));
        assert_eq!(store.write_lock.available_permits(), 1);
        assert_eq!(panics.load(Ordering::SeqCst), 1);
    }
}

#[cfg(test)]
mod run_cache_tests {
    use super::*;

    #[tokio::test]
    async fn released_runs_keep_nothing_in_any_cache() {
        let store = SqliteStore::in_memory().await.unwrap();
        for run in ["ended", "running"] {
            store.journal_prefixes.lock().keep(
                run.into(),
                JournalPrefix {
                    records: Arc::new(Vec::new()),
                    keys: std::collections::HashSet::new(),
                    last_record_sha256: [0u8; 32],
                    terminal: None,
                    folded_len: 0,
                },
                10,
            );
            store
                .event_prefixes
                .lock()
                .keep(run.into(), Arc::new(Vec::new()), 10);
            store.step_memo.lock().keep(run.into(), StepMemo::new(), 10);
        }
        assert_eq!(store.cached_runs(), (6, 60));
        store.end_run_caches("ended");
        assert_eq!(store.cached_runs(), (3, 30));
        assert!(
            store
                .journal_prefixes
                .lock()
                .get(&"running".to_string())
                .is_some()
        );
        // A read that took an entry before the end does not keep it again.
        store.keep_while_running(&store.event_prefixes, "ended", Arc::new(Vec::new()), 10);
        store.keep_while_running(&store.step_memo, "ended", StepMemo::new(), 10);
        assert_eq!(store.cached_runs(), (3, 30));

        // A release is not an end: the session releases a run whose loop returned an error, and
        // that run may be retried or resumed. Its reads keep their entries again.
        store.release_run_caches("running");
        assert_eq!(store.cached_runs(), (0, 0));
        assert!(!store.run_ended("running"));
        store.keep_while_running(&store.event_prefixes, "running", Arc::new(Vec::new()), 10);
        assert_eq!(store.cached_runs(), (1, 10));
    }

    #[tokio::test]
    async fn a_run_ending_while_a_read_keeps_its_entry_leaves_nothing() {
        let store = Arc::new(SqliteStore::in_memory().await.unwrap());
        // The read checks the mark, the run ends, then the read keeps its entry: with the mark
        // read only before the keep, the entry would stay. Many rounds on two threads cross the
        // two in both orders.
        for round in 0..2000 {
            let run = format!("run-{round}");
            let (reader, ender) = (store.clone(), store.clone());
            let (read_run, end_run) = (run.clone(), run.clone());
            let read = std::thread::spawn(move || {
                reader.keep_while_running(
                    &reader.event_prefixes,
                    &read_run,
                    Arc::new(Vec::new()),
                    10,
                );
            });
            let end = std::thread::spawn(move || ender.end_run_caches(&end_run));
            read.join().unwrap();
            end.join().unwrap();
            assert_eq!(store.cached_runs(), (0, 0), "round {round}");
        }
    }

    #[test]
    fn compaction_keeps_a_transition_with_unknown_fields_whole() {
        let key = PublicationKey {
            step_id: "step".into(),
            attempt: Some(1),
            ordinal: 0,
        };
        let record = |transition: &str| crate::store::PublicationRecord {
            version: 1,
            key: key.clone(),
            binding: b"{}".to_vec(),
            transition: transition.as_bytes().to_vec(),
            appends: Vec::new(),
            close: Vec::new(),
            receipt: crate::store::PublicationReceipt {
                key: key.clone(),
                committed_attempt: 1,
                receipt_index: 0,
                ranges: Vec::new(),
            },
        };
        let mut known = record(r#"{"terminal":{"started":true},"source":{"x":1}}"#);
        known.compact().unwrap();
        assert!(known.is_compacted());
        assert_eq!(
            known.transition,
            br#"{"terminal":{"started":true},"source":null}"#.to_vec()
        );
        let unknown = record(r#"{"terminal":{},"source":{},"extra":1}"#);
        let mut compacted = unknown.clone();
        compacted.compact().unwrap();
        assert_eq!(compacted, unknown, "an unknown field is never dropped");
    }
}

#[cfg(feature = "test-seams")]
impl SqliteStore {
    /// Bytes returned by stream reads since the previous sample. Includes audit scans.
    pub fn take_stream_read_bytes_for_test(&self) -> u64 {
        self.stream_read_bytes
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }
}
