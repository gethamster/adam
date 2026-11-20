//! Private observation of one live executor's post-interrupt read; storage is unchanged.
use adam_workflow::model::*;
use adam_workflow::store::*;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_util::bytes::Bytes;

#[derive(Clone)]
struct Armed {
    run_id: String,
    step_id: String,
    attempt: u32,
    claims: usize,
    cancel_slot: Option<u64>,
    observed: bool,
    read_cursors: BTreeSet<u64>,
}
#[derive(Default)]
struct State {
    claims: BTreeMap<String, usize>,
    armed: Option<Armed>,
}
#[derive(Default)]
pub(super) struct InterruptBarrier {
    state: Mutex<State>,
    changed: tokio::sync::Notify,
}
impl InterruptBarrier {
    fn claimed(&self, run: &str) {
        *self
            .state
            .lock()
            .unwrap()
            .claims
            .entry(run.to_owned())
            .or_default() += 1;
    }
    pub(super) fn arm(&self, step: &Step) {
        assert_eq!(step.status, StepStatus::Running);
        let mut state = self.state.lock().unwrap();
        assert!(state.armed.is_none());
        state.armed = Some(Armed {
            run_id: step.run_id.clone(),
            step_id: step.step_id.clone(),
            attempt: step.attempt,
            claims: state.claims.get(&step.run_id).copied().unwrap_or(0),
            cancel_slot: None,
            observed: false,
            read_cursors: BTreeSet::new(),
        });
    }
    pub(super) async fn applied(&self) {
        loop {
            let changed = self.changed.notified();
            if self
                .state
                .lock()
                .unwrap()
                .armed
                .as_ref()
                .is_some_and(|armed| armed.observed)
            {
                return;
            }
            changed.await;
        }
    }
}
pub(super) struct InterruptStore {
    pub(super) inner: SharedStore,
    pub(super) barrier: Arc<InterruptBarrier>,
}
impl WorldStore for InterruptStore {
    fn supports_atomic_start_hook(&self) -> bool {
        self.inner.supports_atomic_start_hook()
    }

    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        let selected_cancel = matches!(&request.data, EventData::HookReceived { payload, .. }
            if payload["kind"] == "cancel");
        Box::pin(async move {
            let result = self.inner.create_event(run_id, request, params).await?;
            if selected_cancel {
                let mut state = self.barrier.state.lock().unwrap();
                if let Some(armed) = state
                    .armed
                    .as_mut()
                    .filter(|armed| armed.run_id == result.event.run_id)
                {
                    assert!(armed.cancel_slot.is_none(), "one selected native cancel");
                    armed.cancel_slot = Some(result.event.slot);
                    if armed.read_cursors.contains(&result.event.slot) {
                        armed.observed = true;
                        self.barrier.changed.notify_one();
                    }
                }
            }
            Ok(result)
        })
    }
    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        let selected_cancel = matches!(&request.data, EventData::HookReceived { payload, .. }
            if payload["kind"] == "cancel");
        Box::pin(async move {
            let result = self
                .inner
                .create_event_owned(run_id, request, params, owner)
                .await?;
            if selected_cancel {
                let mut state = self.barrier.state.lock().unwrap();
                if let Some(armed) = state
                    .armed
                    .as_mut()
                    .filter(|armed| armed.run_id == result.event.run_id)
                {
                    assert!(armed.cancel_slot.is_none(), "one selected native cancel");
                    armed.cancel_slot = Some(result.event.slot);
                    if armed.read_cursors.contains(&result.event.slot) {
                        armed.observed = true;
                        self.barrier.changed.notify_one();
                    }
                }
            }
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
            let selected = {
                let state = self.barrier.state.lock().unwrap();
                state
                    .armed
                    .as_ref()
                    .filter(|armed| !armed.observed && armed.run_id == run_id && limit == 500)
                    .cloned()
            };
            if let Some(armed) = selected {
                let step = self.inner.get_step(run_id, &armed.step_id).await?;
                assert_eq!(step.status, StepStatus::Running);
                assert_eq!(step.attempt, armed.attempt);
                let mut state = self.barrier.state.lock().unwrap();
                assert_eq!(state.claims.get(run_id).copied().unwrap_or(0), armed.claims);
                let current = state.armed.as_mut().unwrap();
                current.read_cursors.insert(after_slot);
                assert!(
                    current.read_cursors.len() <= 16,
                    "bounded single-control cursor observations"
                );
                if current.cancel_slot == Some(after_slot) {
                    current.observed = true;
                    self.barrier.changed.notify_one();
                }
            }
            self.inner.list_events(run_id, after_slot, limit).await
        })
    }
    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        self.inner.get_run(run_id)
    }
    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<adam_workflow::WorkflowRunMetadata>> {
        self.inner.get_run_metadata(run_id)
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
    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        self.inner.stream_write_owned(run_id, name, chunks, owner)
    }
    fn stream_close<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.stream_close(run_id, name)
    }
    fn stream_close_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.stream_close_owned(run_id, name, owner)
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
        Box::pin(async move {
            let leases = self
                .inner
                .claim_due_runs(worker_id, deployment_id, now, lease_ms, limit)
                .await?;
            for lease in &leases {
                self.barrier.claimed(&lease.run_id);
            }
            Ok(leases)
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
            let lease = self
                .inner
                .claim_run(run_id, worker_id, now, lease_ms)
                .await?;
            if lease.is_some() {
                self.barrier.claimed(run_id);
            }
            Ok(lease)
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
        self.inner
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
        self.inner
            .release_lease(run_id, worker_id, generation, wake_at, seen_event_count)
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
