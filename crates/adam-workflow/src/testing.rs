//! Test support: a chaos store that injects failures at chosen appends.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use tokio::sync::broadcast;

use crate::error::WorldError;
use crate::model::*;
use crate::store::*;

/// Where an injected failure lands relative to the durable commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChaosMode {
    /// The append never reaches the store.
    BeforeCommit,
    /// The append commits but the caller sees an error (a lost acknowledgement).
    AfterCommit,
}

/// Wraps a store and fails the N-th `create_event` call.
pub struct ChaosStore {
    inner: Arc<dyn WorldStore>,
    calls: AtomicUsize,
    fail_at: AtomicUsize,
    mode: ChaosMode,
    failures: AtomicUsize,
}

impl ChaosStore {
    pub fn new(inner: Arc<dyn WorldStore>, fail_at_call: usize, mode: ChaosMode) -> Self {
        Self {
            inner,
            calls: AtomicUsize::new(0),
            fail_at: AtomicUsize::new(fail_at_call),
            mode,
            failures: AtomicUsize::new(0),
        }
    }

    /// Number of `create_event` calls observed so far.
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn failures(&self) -> usize {
        self.failures.load(Ordering::SeqCst)
    }

    /// Disables further injected failures.
    pub fn disarm(&self) {
        self.fail_at.store(usize::MAX, Ordering::SeqCst);
    }
}

impl WorldStore for ChaosStore {
    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let fail = call == self.fail_at.load(Ordering::SeqCst);
            if fail && self.mode == ChaosMode::BeforeCommit {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage("chaos: failed before commit".into()));
            }
            let result = self.inner.create_event(run_id, request, params).await;
            if fail {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage("chaos: failed after commit".into()));
            }
            result
        })
    }
    fn list_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        self.inner.list_events(run_id, after_slot, limit)
    }
    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        self.inner.get_run(run_id)
    }
    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>> {
        self.inner.list_runs(params)
    }
    fn wait_for_terminal_status<'a>(
        &'a self,
        run_id: &'a str,
        timeout: Duration,
    ) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        self.inner.wait_for_terminal_status(run_id, timeout)
    }
    fn set_attributes<'a>(
        &'a self,
        run_id: &'a str,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> BoxFuture<'a, StoreResult<BTreeMap<String, String>>> {
        self.inner.set_attributes(run_id, changes, allow_reserved)
    }
    fn get_step<'a>(
        &'a self,
        run_id: &'a str,
        step_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Step>> {
        self.inner.get_step(run_id, step_id)
    }
    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>> {
        self.inner.list_steps(run_id)
    }
    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        self.inner.get_hook(hook_id)
    }
    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        self.inner.get_hook_by_token(token)
    }
    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>> {
        self.inner.list_hooks(run_id)
    }
    fn list_waits<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Wait>>> {
        self.inner.list_waits(run_id)
    }
    fn stream_write<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        self.inner.stream_write(run_id, name, chunks)
    }
    fn stream_close<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.stream_close(run_id, name)
    }
    fn stream_info<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<StreamInfo>> {
        self.inner.stream_info(run_id, name)
    }
    fn stream_chunks<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        start_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<StreamChunks>> {
        self.inner.stream_chunks(run_id, name, start_index, limit)
    }
    fn list_streams<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        self.inner.list_streams(run_id)
    }
    fn claim_due_runs<'a>(
        &'a self,
        worker_id: &'a str,
        deployment_id: Option<&'a str>,
        now: DateTime<Utc>,
        lease_ms: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<RunLease>>> {
        self.inner
            .claim_due_runs(worker_id, deployment_id, now, lease_ms, limit)
    }
    fn claim_run<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<Option<RunLease>>> {
        self.inner.claim_run(run_id, worker_id, now, lease_ms)
    }
    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        self.inner.renew_lease(run_id, worker_id, now, lease_ms)
    }
    fn release_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner
            .release_lease(run_id, worker_id, wake_at, seen_event_count)
    }
    fn wake_run<'a>(
        &'a self,
        run_id: &'a str,
        at: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.wake_run(run_id, at)
    }
    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.purge_run(run_id, now)
    }
    fn list_retention_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        self.inner.list_retention_due(now, limit)
    }
    fn subscribe(&self) -> broadcast::Receiver<StoreNotice> {
        self.inner.subscribe()
    }
}
