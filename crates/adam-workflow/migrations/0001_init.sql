-- Postgres twin of the SQLite schema in `sqlite_store.rs` (see the plan's SQLite schema sketch).
-- Behavior parity with SqliteStore/MemoryStore matters more than the exact table shape here:
-- hooks intentionally has no DB-level "unique active token" constraint (see PostgresStore's
-- module doc) because a hook's activity depends on its owning run's status, not a column on the
-- hooks row itself; both stores enforce it the same way, inside the same transaction as the
-- write, via an application-level lookup before insert.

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
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    expired_at TIMESTAMPTZ,
    event_count BIGINT NOT NULL,
    retention_expires_at TIMESTAMPTZ,
    wake_at TIMESTAMPTZ,
    lease_worker TEXT,
    lease_expires_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS runs_due ON runs(status, wake_at);
CREATE INDEX IF NOT EXISTS runs_created ON runs(created_at);
CREATE INDEX IF NOT EXISTS runs_retention_due ON runs(retention_expires_at) WHERE retention_expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS runs_claimable ON runs(status, lease_expires_at) WHERE expired_at IS NULL;

CREATE TABLE IF NOT EXISTS events (
    run_id TEXT NOT NULL,
    slot BIGINT NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    correlation_id TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    data TEXT NOT NULL,
    resume_id TEXT,
    spec_version INTEGER NOT NULL,
    PRIMARY KEY (run_id, slot)
);
CREATE INDEX IF NOT EXISTS events_resume ON events(run_id, resume_id);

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
    closed BOOLEAN NOT NULL DEFAULT false,
    chunk_count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, name)
);

CREATE TABLE IF NOT EXISTS stream_chunks (
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    idx BIGINT NOT NULL,
    bytes BYTEA NOT NULL,
    PRIMARY KEY (run_id, name, idx)
);
