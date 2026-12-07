//! Debug-build detection of store I/O awaited by a workflow body.
//!
//! A workflow body may only reach the world through durable operations on its [`WorkflowCtx`]
//! (steps, hooks, sleeps): the executor polls the body to quiescence between journal deliveries
//! and never while it waits on the store itself. A body that calls the store directly (writes a
//! stream, resumes a hook, reads a run) re-executes that I/O on every replay, and a body future
//! left unpolled while it holds a store resource (the SQLite writer permit, a pooled connection)
//! deadlocks against the executor's own journal writes. eve rules this out by construction (a
//! workflow body cannot import a `"use step"` module's I/O); adam enforces it at runtime.
//!
//! The executor marks the thread for the duration of every body poll. In debug builds every
//! engine's store is wrapped in [`GuardedStore`], which panics when a store method is called while
//! the mark is set: the offending call names itself, and the fix is to move it into `ctx.step`.
//! Step bodies run on their own tasks, never inside a body poll, so they are unaffected. Release
//! builds pay nothing: the store is not wrapped.
//!
//! [`WorkflowCtx`]: crate::WorkflowCtx

use std::cell::Cell;
use std::collections::BTreeMap;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use tokio::sync::broadcast;

use crate::model::*;
use crate::store::{
    ExecutionOwner, ListRunsParams, OwnedPublication, Page, PublicationReceipt, RunLease,
    SharedStore, StoreNotice, StoreResult, WorldStore,
};

thread_local! {
    static IN_BODY_POLL: Cell<bool> = const { Cell::new(false) };
}

/// Marks the current thread as polling a workflow body until dropped.
pub(crate) struct BodyPollMark {
    previous: bool,
}

impl BodyPollMark {
    pub(crate) fn enter() -> Self {
        BodyPollMark {
            previous: IN_BODY_POLL.with(|mark| mark.replace(true)),
        }
    }
}

impl Drop for BodyPollMark {
    fn drop(&mut self) {
        IN_BODY_POLL.with(|mark| mark.set(self.previous));
    }
}

/// Whether the current thread is inside a workflow body poll.
pub fn in_workflow_body_poll() -> bool {
    IN_BODY_POLL.with(Cell::get)
}

/// Panics when `operation` is attempted from inside a workflow body poll.
#[track_caller]
pub(crate) fn assert_outside_body(operation: &str) {
    if in_workflow_body_poll() {
        panic!(
            "workflow body called WorldStore::{operation} outside ctx.step: a body may only reach \
             the store through durable operations (run the I/O inside a step)"
        );
    }
}

/// Wraps `store` so that a body-level call fails loudly (debug builds only).
pub(crate) fn guard(store: SharedStore) -> SharedStore {
    if cfg!(debug_assertions) {
        std::sync::Arc::new(GuardedStore(store))
    } else {
        store
    }
}

/// A [`WorldStore`] that rejects calls made from inside a workflow body poll.
pub struct GuardedStore(SharedStore);

impl WorldStore for GuardedStore {
    fn supports_atomic_start_hook(&self) -> bool {
        self.0.supports_atomic_start_hook()
    }

    fn supports_atomic_publication(&self) -> bool {
        self.0.supports_atomic_publication()
    }

    fn publish_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: OwnedPublication,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<PublicationReceipt>> {
        assert_outside_body("publish_owned");
        self.0.publish_owned(run_id, request, owner)
    }

    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        assert_outside_body("create_event");
        self.0.create_event(run_id, request, params)
    }

    fn create_session_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
        projection: NativeSessionEventProjection,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        assert_outside_body("create_session_event");
        self.0
            .create_session_event(run_id, request, params, projection)
    }
    fn verify_session_terminal_publication<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        assert_outside_body("verify_session_terminal_publication");
        self.0.verify_session_terminal_publication(run_id)
    }

    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        assert_outside_body("create_event_owned");
        self.0.create_event_owned(run_id, request, params, owner)
    }

    fn list_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        assert_outside_body("list_events");
        self.0.list_events(run_id, after_slot, limit)
    }

    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        assert_outside_body("get_run");
        self.0.get_run(run_id)
    }

    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<crate::WorkflowRunMetadata>> {
        assert_outside_body("get_run_metadata");
        self.0.get_run_metadata(run_id)
    }
    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>> {
        assert_outside_body("list_runs");
        self.0.list_runs(params)
    }

    fn wait_for_terminal_status<'a>(
        &'a self,
        run_id: &'a str,
        timeout: std::time::Duration,
    ) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        assert_outside_body("wait_for_terminal_status");
        self.0.wait_for_terminal_status(run_id, timeout)
    }

    fn set_attributes<'a>(
        &'a self,
        run_id: &'a str,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> BoxFuture<'a, StoreResult<BTreeMap<String, String>>> {
        assert_outside_body("set_attributes");
        self.0.set_attributes(run_id, changes, allow_reserved)
    }

    fn get_step<'a>(
        &'a self,
        run_id: &'a str,
        step_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Step>> {
        assert_outside_body("get_step");
        self.0.get_step(run_id, step_id)
    }

    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>> {
        assert_outside_body("list_steps");
        self.0.list_steps(run_id)
    }

    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        assert_outside_body("get_hook");
        self.0.get_hook(hook_id)
    }

    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        assert_outside_body("get_hook_by_token");
        self.0.get_hook_by_token(token)
    }

    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>> {
        assert_outside_body("list_hooks");
        self.0.list_hooks(run_id)
    }

    fn list_waits<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Wait>>> {
        assert_outside_body("list_waits");
        self.0.list_waits(run_id)
    }

    fn stream_write<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        assert_outside_body("stream_write");
        self.0.stream_write(run_id, name, chunks)
    }

    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        assert_outside_body("stream_write_owned");
        self.0.stream_write_owned(run_id, name, chunks, owner)
    }

    fn stream_close<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        assert_outside_body("stream_close");
        self.0.stream_close(run_id, name)
    }

    fn stream_close_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        assert_outside_body("stream_close_owned");
        self.0.stream_close_owned(run_id, name, owner)
    }

    fn stream_info<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<StreamInfo>> {
        assert_outside_body("stream_info");
        self.0.stream_info(run_id, name)
    }

    fn stream_chunks<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        start_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<StreamChunks>> {
        assert_outside_body("stream_chunks");
        self.0.stream_chunks(run_id, name, start_index, limit)
    }

    fn list_streams<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        assert_outside_body("list_streams");
        self.0.list_streams(run_id)
    }

    fn claim_due_runs<'a>(
        &'a self,
        worker_id: &'a str,
        deployment_id: Option<&'a str>,
        now: DateTime<Utc>,
        lease_ms: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<RunLease>>> {
        assert_outside_body("claim_due_runs");
        self.0
            .claim_due_runs(worker_id, deployment_id, now, lease_ms, limit)
    }

    fn claim_run<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<Option<RunLease>>> {
        assert_outside_body("claim_run");
        self.0.claim_run(run_id, worker_id, now, lease_ms)
    }

    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        assert_outside_body("renew_lease");
        self.0
            .renew_lease(run_id, worker_id, generation, now, lease_ms)
    }

    fn release_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>> {
        assert_outside_body("release_lease");
        self.0
            .release_lease(run_id, worker_id, generation, wake_at, seen_event_count)
    }

    fn wake_run<'a>(
        &'a self,
        run_id: &'a str,
        at: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        assert_outside_body("wake_run");
        self.0.wake_run(run_id, at)
    }

    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        assert_outside_body("purge_run");
        self.0.purge_run(run_id, now)
    }

    fn list_retention_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        assert_outside_body("list_retention_due");
        self.0.list_retention_due(now, limit)
    }

    fn record_worker_claims<'a>(
        &'a self,
        worker_id: &'a str,
        deployments: Option<&'a [String]>,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        assert_outside_body("record_worker_claims");
        self.0.record_worker_claims(worker_id, deployments, now)
    }
    fn list_unclaimed_runs<'a>(
        &'a self,
        live_since: DateTime<Utc>,
        idle_before: DateTime<Utc>,
        forget_before: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        assert_outside_body("list_unclaimed_runs");
        self.0
            .list_unclaimed_runs(live_since, idle_before, forget_before, limit)
    }
    fn release_run_caches(&self, run_id: &str) {
        // Process-local memory only: no store I/O, so it is allowed inside a body poll.
        self.0.release_run_caches(run_id)
    }

    fn subscribe(&self) -> broadcast::Receiver<StoreNotice> {
        self.0.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{Engine, EngineConfig, MemoryStore, WorkflowCtx, WorkflowRegistry};

    #[test]
    fn the_mark_is_scoped_to_one_body_poll() {
        assert!(!in_workflow_body_poll());
        {
            let _outer = BodyPollMark::enter();
            assert!(in_workflow_body_poll());
            {
                let _inner = BodyPollMark::enter();
                assert!(in_workflow_body_poll());
            }
            assert!(in_workflow_body_poll());
        }
        assert!(!in_workflow_body_poll());
    }

    fn engine(registry: WorkflowRegistry) -> Arc<Engine> {
        Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig::for_deployment("build:test"),
        )
    }

    #[tokio::test]
    #[cfg_attr(
        debug_assertions,
        should_panic(expected = "workflow body called WorldStore::stream_write outside ctx.step")
    )]
    async fn a_body_that_writes_its_stream_directly_fails_loudly() {
        let registry = WorkflowRegistry::new();
        registry.register_fn("workflow//tests//bodyWrite", |ctx: WorkflowCtx, _input| {
            Box::pin(async move {
                ctx.writable(None).write("chunk").await?;
                Ok(serde_json::Value::Null)
            })
        });
        let engine = engine(registry);
        let run = engine
            .start(
                "workflow//tests//bodyWrite",
                serde_json::Value::Null,
                Default::default(),
            )
            .await
            .expect("start");
        let _ = engine.drive(run.run_id()).await;
    }

    #[tokio::test]
    async fn a_step_that_writes_the_stream_is_allowed() {
        let registry = WorkflowRegistry::new();
        registry.register_fn("workflow//tests//stepWrite", |ctx: WorkflowCtx, _input| {
            Box::pin(async move {
                let writable = ctx.writable(None);
                ctx.step("write", serde_json::Value::Null, move |_step, _input| {
                    let writable = writable.clone();
                    async move {
                        writable
                            .write("chunk")
                            .await
                            .map_err(|error| crate::StepError::fatal(error.to_string()))?;
                        Ok(serde_json::Value::Null)
                    }
                })
                .await?;
                Ok(serde_json::Value::Null)
            })
        });
        let engine = engine(registry);
        let run = engine
            .start(
                "workflow//tests//stepWrite",
                serde_json::Value::Null,
                Default::default(),
            )
            .await
            .expect("start");
        engine.drive(run.run_id()).await.expect("drive");
        assert_eq!(
            engine.get_run(run.run_id()).status().await.expect("status"),
            crate::RunStatus::Completed
        );
    }
}
