//! A [`WorldStore`] wrapper that records every `create_event` call and can fail chosen ones
//! before they commit — a predicate-driven counterpart to
//! [`adam_workflow::testing::ChaosStore`], which only fails the N-th call overall (a count too
//! fragile to aim at one specific resume in a multi-run test).
//!
//! eve's parent-task tests assert on mocked calls (`resumeSessionInbox`, `cancelRun`) and on their
//! `invocationCallOrder`; here the equivalent evidence is the store's own ordered append log: a
//! `hook_received` on a session inbox token is a `resumeSessionInbox` delivery, and a
//! `run_cancelled` is a `cancelRun`. Tests push their own markers into the same log with
//! [`ObservedStore::mark`], so an injected double's calls interleave with the store appends.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use adam_workflow::error::WorldError;
use adam_workflow::model::*;
use adam_workflow::store::*;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde_json::Value as JsonValue;
use tokio::sync::broadcast;

/// One entry in the observed, ordered log.
#[derive(Clone, Debug, PartialEq)]
pub struct Observed {
    /// `hook_received`, `run_cancelled`, …, or a test marker's own name.
    pub kind: String,
    pub run_id: Option<String>,
    /// The resumed hook token (`hook_received` only).
    pub token: Option<String>,
    /// The delivered payload (`hook_received`), cancel reason (`run_cancelled`) or run input
    /// (`run_created`), or native step-name metadata (`step_started`).
    pub payload: Option<JsonValue>,
    /// Whether this append was failed by the injected fault (and so never committed).
    pub faulted: bool,
}

/// Counts actual routing/history read entry points, including failed reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RoutingReads {
    pub hook_by_token: usize,
    pub hook_by_id: usize,
    pub run: usize,
    pub run_metadata: usize,
}

/// Pauses one selected read after the actual inner snapshot, before returning it.
pub struct RunReadBarrier {
    run_id: String,
    entered: tokio::sync::Notify,
    released: tokio::sync::Notify,
}

impl RunReadBarrier {
    pub async fn entered(&self) {
        self.entered.notified().await;
    }

    pub fn release(&self) {
        self.released.notify_one();
    }
}

type FaultPredicate = Box<dyn Fn(&Observed) -> bool + Send + Sync>;
type EventRewrite = Box<dyn Fn(Event) -> Event + Send + Sync>;

/// See the [module docs](self).
pub struct ObservedStore {
    inner: Arc<dyn WorldStore>,
    atomic_start_hooks: std::sync::atomic::AtomicBool,
    atomic_publication: std::sync::atomic::AtomicBool,
    changed: tokio::sync::Notify,
    log: parking_lot::Mutex<Vec<Observed>>,
    fault: parking_lot::Mutex<Option<(FaultPredicate, String, bool)>>,
    rewrite: parking_lot::Mutex<Option<Arc<EventRewrite>>>,
    hook_not_found_after: parking_lot::Mutex<Option<FaultPredicate>>,
    /// Fails every `get_hook_by_token` read with a storage error carrying this message.
    read_fault: parking_lot::Mutex<Option<String>>,
    run_read_fault: parking_lot::Mutex<Option<String>>,
    metadata_read_fault: parking_lot::Mutex<Option<String>>,
    routing_reads: parking_lot::Mutex<RoutingReads>,
    run_read_barrier: parking_lot::Mutex<Option<Arc<RunReadBarrier>>>,
    stream_write_fault: parking_lot::Mutex<Option<String>>,
    stream_read_fault: parking_lot::Mutex<Option<String>>,
    observed_stream_fault: parking_lot::Mutex<Option<(FaultPredicate, String, bool)>>,
    stream_reads: parking_lot::Mutex<Option<Vec<(u64, usize)>>>,
}

impl ObservedStore {
    pub fn new(inner: Arc<dyn WorldStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            atomic_start_hooks: std::sync::atomic::AtomicBool::new(true),
            atomic_publication: std::sync::atomic::AtomicBool::new(true),
            changed: tokio::sync::Notify::new(),
            log: parking_lot::Mutex::new(Vec::new()),
            fault: parking_lot::Mutex::new(None),
            rewrite: parking_lot::Mutex::new(None),
            hook_not_found_after: parking_lot::Mutex::new(None),
            read_fault: parking_lot::Mutex::new(None),
            run_read_fault: parking_lot::Mutex::new(None),
            metadata_read_fault: parking_lot::Mutex::new(None),
            routing_reads: parking_lot::Mutex::new(RoutingReads::default()),
            run_read_barrier: parking_lot::Mutex::new(None),
            stream_write_fault: parking_lot::Mutex::new(None),
            stream_read_fault: parking_lot::Mutex::new(None),
            observed_stream_fault: parking_lot::Mutex::new(None),
            stream_reads: parking_lot::Mutex::new(None),
        })
    }

    /// Waits on committed append observation without timing a worker or sleeping.
    pub async fn wait_for_resumes(&self, token: &str, count: usize) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.resumes_of(token).len() >= count {
                return;
            }
            changed.await;
        }
    }

    /// Models a custom store that cannot atomically admit a start hook.
    pub fn disable_atomic_start_hooks(&self) {
        self.atomic_start_hooks
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Creates an actual legacy Session through the supported non-publication store path.
    /// This changes no ownership records or persisted workflow inputs.
    pub fn disable_atomic_publication(&self) {
        self.atomic_publication
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Enables an isolated record of raw chunk reads without changing the event-append log.
    pub fn observe_stream_reads(&self) {
        *self.stream_reads.lock() = Some(Vec::new());
    }

    pub fn stream_reads(&self) -> Vec<(u64, usize)> {
        self.stream_reads.lock().clone().unwrap_or_default()
    }

    /// Fails (before commit, with a storage error carrying `message`) every append matching
    /// `predicate`, until [`ObservedStore::disarm`].
    pub fn fail_when(
        &self,
        message: impl Into<String>,
        predicate: impl Fn(&Observed) -> bool + Send + Sync + 'static,
    ) {
        *self.fault.lock() = Some((Box::new(predicate), message.into(), false));
    }

    /// Fails a matching append only after the inner store committed it.
    pub fn fail_after_when(
        &self,
        message: impl Into<String>,
        predicate: impl Fn(&Observed) -> bool + Send + Sync + 'static,
    ) {
        *self.fault.lock() = Some((Box::new(predicate), message.into(), true));
    }

    /// A custom store may lose an ACK with a typed route error after committing the write.
    /// Consume this one-shot fault only after the real inner transaction succeeds.
    pub fn fail_after_hook_not_found_when(
        &self,
        predicate: impl Fn(&Observed) -> bool + Send + Sync + 'static,
    ) {
        *self.hook_not_found_after.lock() = Some(Box::new(predicate));
    }

    fn committed_hook_fault(&self, observed: &Observed) -> Option<WorldError> {
        let mut fault = self.hook_not_found_after.lock();
        if fault.as_ref().is_some_and(|predicate| predicate(observed)) {
            *fault = None;
            Some(WorldError::HookNotFound("committed typed ACK lost".into()))
        } else {
            None
        }
    }

    /// Rewrites every event the executor reads back (never the committed log itself) — a way
    /// to hand a run's replay an event the store would refuse to accept from a client.
    #[allow(dead_code)]
    pub fn rewrite_listed(&self, rewrite: impl Fn(Event) -> Event + Send + Sync + 'static) {
        *self.rewrite.lock() = Some(Arc::new(Box::new(rewrite)));
    }

    /// Fails every hook-by-token read (a backing-store outage on the lookup path) with a storage
    /// error carrying `message`, until [`ObservedStore::disarm`].
    #[allow(dead_code)]
    pub fn fail_hook_reads(&self, message: impl Into<String>) {
        *self.read_fault.lock() = Some(message.into());
    }

    /// Fails run reads until disarmed, without changing hook lookup or native run state.
    #[allow(dead_code)]
    pub fn fail_run_reads(&self, message: impl Into<String>) {
        *self.run_read_fault.lock() = Some(message.into());
    }

    pub fn routing_reads(&self) -> RoutingReads {
        *self.routing_reads.lock()
    }

    pub fn reset_routing_reads(&self) {
        *self.routing_reads.lock() = RoutingReads::default();
    }

    /// This targets the payload-free metadata API, independently of `get_run`.
    pub fn fail_run_metadata_reads(&self, message: impl Into<String>) {
        *self.metadata_read_fault.lock() = Some(message.into());
    }

    pub fn pause_next_run_read(&self, run_id: &str) -> Arc<RunReadBarrier> {
        let barrier = Arc::new(RunReadBarrier {
            run_id: run_id.into(),
            entered: tokio::sync::Notify::new(),
            released: tokio::sync::Notify::new(),
        });
        *self.run_read_barrier.lock() = Some(barrier.clone());
        barrier
    }

    pub fn disarm(&self) {
        *self.hook_not_found_after.lock() = None;
        *self.metadata_read_fault.lock() = None;
        *self.run_read_fault.lock() = None;
        *self.read_fault.lock() = None;
        *self.fault.lock() = None;
        *self.stream_write_fault.lock() = None;
        *self.stream_read_fault.lock() = None;
        *self.observed_stream_fault.lock() = None;
    }

    /// Fails stream writes before commit until [`ObservedStore::disarm`].
    #[allow(dead_code)]
    pub fn fail_stream_writes(&self, message: impl Into<String>) {
        *self.stream_write_fault.lock() = Some(message.into());
    }

    /// Makes receipt lookup genuinely unknown, rather than an absent/empty stream.
    #[allow(dead_code)]
    pub fn fail_stream_reads(&self, message: impl Into<String>) {
        *self.stream_read_fault.lock() = Some(message.into());
    }

    /// Observes physical appends and faults only matching writes; private journal namespaces
    /// can stay live while the public Session writer fails. Inactive unless explicitly installed.
    #[allow(dead_code)]
    pub fn observe_stream_writes_with_fault(
        &self,
        message: impl Into<String>,
        predicate: impl Fn(&Observed) -> bool + Send + Sync + 'static,
    ) {
        *self.observed_stream_fault.lock() = Some((Box::new(predicate), message.into(), false));
    }

    /// Simulates an append whose acknowledgement is lost after the native store committed it.
    #[allow(dead_code)]
    pub fn observe_stream_writes_with_after_fault(
        &self,
        message: impl Into<String>,
        predicate: impl Fn(&Observed) -> bool + Send + Sync + 'static,
    ) {
        *self.observed_stream_fault.lock() = Some((Box::new(predicate), message.into(), true));
    }

    /// Appends a test-owned marker (e.g. an injected double's call) to the ordered log.
    pub fn mark(&self, kind: &str) {
        self.log.lock().push(Observed {
            kind: kind.to_string(),
            run_id: None,
            token: None,
            payload: None,
            faulted: false,
        });
    }

    pub fn log(&self) -> Vec<Observed> {
        self.log.lock().clone()
    }

    /// Every `hook_received` append addressed to `token`, faulted or not, in order.
    pub fn resumes_of(&self, token: &str) -> Vec<Observed> {
        self.log()
            .into_iter()
            .filter(|entry| entry.kind == "hook_received" && entry.token.as_deref() == Some(token))
            .collect()
    }

    /// Every committed `run_cancelled` append for `run_id`.
    pub fn cancellations_of(&self, run_id: &str) -> Vec<Observed> {
        self.log()
            .into_iter()
            .filter(|entry| {
                entry.kind == "run_cancelled"
                    && entry.run_id.as_deref() == Some(run_id)
                    && !entry.faulted
            })
            .collect()
    }

    /// Position of the first log entry satisfying `predicate`.
    pub fn position(&self, predicate: impl Fn(&Observed) -> bool) -> Option<usize> {
        self.log().iter().position(predicate)
    }
}

fn observe(run_id: Option<&str>, request: &CreateEvent) -> Observed {
    let (token, payload) = match &request.data {
        EventData::HookReceived { token, payload, .. } => (token.clone(), Some(payload.clone())),
        EventData::RunCancelled { cancel_reason } => {
            (None, cancel_reason.clone().map(JsonValue::String))
        }
        EventData::RunCreated { input, .. } => (None, Some(input.clone())),
        EventData::StepStarted { step_name, .. } => {
            (None, Some(serde_json::json!({ "stepName": step_name })))
        }
        _ => (None, None),
    };
    Observed {
        kind: request.data.event_type().as_str().to_string(),
        run_id: run_id.map(str::to_string),
        token,
        payload,
        faulted: false,
    }
}

impl WorldStore for ObservedStore {
    fn supports_atomic_publication(&self) -> bool {
        self.atomic_publication
            .load(std::sync::atomic::Ordering::SeqCst)
            && self.inner.supports_atomic_publication()
    }

    fn verify_session_terminal_publication<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.verify_session_terminal_publication(run_id)
    }

    fn publish_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: OwnedPublication,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<PublicationReceipt>> {
        // A fault surrounds the entire native transaction, never one of its projections.
        let mut after_fault = None;
        if let Some((predicate, message, after_commit)) = self.observed_stream_fault.lock().as_ref()
        {
            for append in &request.appends {
                let mut entry = Observed {
                    kind: "stream_write".into(),
                    run_id: Some(run_id.into()),
                    token: Some(append.name.clone()),
                    payload: Some(JsonValue::Array(
                        append
                            .chunks
                            .iter()
                            .map(|chunk| serde_json::from_slice(chunk).unwrap_or(JsonValue::Null))
                            .collect(),
                    )),
                    faulted: false,
                };
                entry.faulted = predicate(&entry);
                let faulted = entry.faulted;
                self.log.lock().push(entry);
                if faulted {
                    let message = message.clone();
                    if *after_commit {
                        after_fault = Some(message);
                    } else {
                        return Box::pin(async move {
                            Err(WorldError::PublicationWriteNotCommitted(message))
                        });
                    }
                }
            }
        }
        if let Some(message) = self.stream_write_fault.lock().clone() {
            return Box::pin(async move { Err(WorldError::PublicationWriteNotCommitted(message)) });
        }
        Box::pin(async move {
            let receipt = self.inner.publish_owned(run_id, request, owner).await?;
            match after_fault {
                Some(message) => Err(WorldError::Storage(message)),
                None => Ok(receipt),
            }
        })
    }

    fn create_session_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
        projection: NativeSessionEventProjection,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            let mut observed = observe(run_id.or(params.run_id.as_deref()), &request);
            let failure = self
                .fault
                .lock()
                .as_ref()
                .filter(|(predicate, _, _)| predicate(&observed))
                .map(|(_, message, after)| (message.clone(), *after));
            if let Some((message, false)) = &failure {
                observed.faulted = true;
                self.log.lock().push(observed);
                return Err(WorldError::Storage(message.clone()));
            }
            let result = self
                .inner
                .create_session_event(run_id, request, params, projection)
                .await;
            if result.is_ok() {
                let typed_fault = self.committed_hook_fault(&observed);
                self.log.lock().push(observed);
                self.changed.notify_waiters();
                if let Some(error) = typed_fault {
                    return Err(error);
                }
                if let Some((message, true)) = failure {
                    return Err(WorldError::Storage(message));
                }
            }
            result
        })
    }

    fn supports_atomic_start_hook(&self) -> bool {
        self.atomic_start_hooks
            .load(std::sync::atomic::Ordering::SeqCst)
            && self.inner.supports_atomic_start_hook()
    }

    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            let mut observed = observe(run_id.or(params.run_id.as_deref()), &request);
            let failure = self
                .fault
                .lock()
                .as_ref()
                .filter(|(predicate, _, _)| predicate(&observed))
                .map(|(_, message, after)| (message.clone(), *after));
            if let Some((message, false)) = &failure {
                observed.faulted = true;
                self.log.lock().push(observed);
                return Err(WorldError::Storage(message.clone()));
            }
            let result = self.inner.create_event(run_id, request, params).await;
            if result.is_ok() {
                let typed_fault = self.committed_hook_fault(&observed);
                self.log.lock().push(observed);
                self.changed.notify_waiters();
                if let Some(error) = typed_fault {
                    return Err(error);
                }
                if let Some((message, true)) = failure {
                    return Err(WorldError::Storage(message));
                }
            }
            result
        })
    }
    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            let mut observed = observe(Some(run_id), &request);
            let failure = self
                .fault
                .lock()
                .as_ref()
                .filter(|(predicate, _, _)| predicate(&observed))
                .map(|(_, message, after)| (message.clone(), *after));
            if let Some((message, false)) = &failure {
                observed.faulted = true;
                self.log.lock().push(observed);
                return Err(WorldError::Storage(message.clone()));
            }
            let result = self
                .inner
                .create_event_owned(run_id, request, params, owner)
                .await;
            if result.is_ok() {
                let typed_fault = self.committed_hook_fault(&observed);
                self.log.lock().push(observed);
                self.changed.notify_waiters();
                if let Some(error) = typed_fault {
                    return Err(error);
                }
                if let Some((message, true)) = failure {
                    return Err(WorldError::Storage(message));
                }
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
        let rewrite = self.rewrite.lock().clone();
        Box::pin(async move {
            let events = self.inner.list_events(run_id, after_slot, limit).await?;
            Ok(match rewrite {
                Some(rewrite) => events.into_iter().map(|event| rewrite(event)).collect(),
                None => events,
            })
        })
    }
    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        self.routing_reads.lock().run += 1;
        let fault = self.run_read_fault.lock().clone();
        let barrier = {
            let mut pending = self.run_read_barrier.lock();
            if pending
                .as_ref()
                .is_some_and(|barrier| barrier.run_id == run_id)
            {
                pending.take()
            } else {
                None
            }
        };
        Box::pin(async move {
            if let Some(message) = fault {
                return Err(WorldError::Storage(message));
            }
            let result = self.inner.get_run(run_id).await;
            if let Some(barrier) = barrier {
                barrier.entered.notify_one();
                barrier.released.notified().await;
            }
            result
        })
    }
    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<adam_workflow::WorkflowRunMetadata>> {
        self.routing_reads.lock().run_metadata += 1;
        let fault = self.metadata_read_fault.lock().clone();
        Box::pin(async move {
            if let Some(message) = fault {
                return Err(WorldError::Storage(message));
            }
            self.inner.get_run_metadata(run_id).await
        })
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
        self.routing_reads.lock().hook_by_id += 1;
        self.inner.get_hook(hook_id)
    }
    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        self.routing_reads.lock().hook_by_token += 1;
        if let Some(message) = self.read_fault.lock().clone() {
            return Box::pin(async move { Err(WorldError::Storage(message)) });
        }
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
        let mut after_fault = None;
        if let Some((predicate, message, after_commit)) = self.observed_stream_fault.lock().as_ref()
        {
            let mut entry = Observed {
                kind: "stream_write".into(),
                run_id: Some(run_id.into()),
                token: Some(name.into()),
                payload: Some(JsonValue::Array(
                    chunks
                        .iter()
                        .map(|chunk| {
                            serde_json::from_slice::<JsonValue>(chunk).unwrap_or(JsonValue::Null)
                        })
                        .collect(),
                )),
                faulted: false,
            };
            entry.faulted = predicate(&entry);
            let faulted = entry.faulted;
            self.log.lock().push(entry);
            if faulted {
                let message = message.clone();
                if *after_commit {
                    after_fault = Some(message);
                } else {
                    return Box::pin(async move { Err(WorldError::Storage(message)) });
                }
            }
        }
        if let Some(message) = self.stream_write_fault.lock().clone() {
            return Box::pin(async move { Err(WorldError::Storage(message)) });
        }
        let write = self.inner.stream_write(run_id, name, chunks);
        Box::pin(async move {
            let position = write.await?;
            match after_fault {
                Some(message) => Err(WorldError::Storage(message)),
                None => Ok(position),
            }
        })
    }
    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        let mut after_fault = None;
        if let Some((predicate, message, after_commit)) = self.observed_stream_fault.lock().as_ref()
        {
            let mut entry = Observed {
                kind: "stream_write".into(),
                run_id: Some(run_id.into()),
                token: Some(name.into()),
                payload: Some(JsonValue::Array(
                    chunks
                        .iter()
                        .map(|chunk| {
                            serde_json::from_slice::<JsonValue>(chunk).unwrap_or(JsonValue::Null)
                        })
                        .collect(),
                )),
                faulted: false,
            };
            entry.faulted = predicate(&entry);
            let faulted = entry.faulted;
            self.log.lock().push(entry);
            if faulted {
                let message = message.clone();
                if *after_commit {
                    after_fault = Some(message);
                } else {
                    return Box::pin(async move { Err(WorldError::Storage(message)) });
                }
            }
        }
        if let Some(message) = self.stream_write_fault.lock().clone() {
            return Box::pin(async move { Err(WorldError::Storage(message)) });
        }
        let write = self.inner.stream_write_owned(run_id, name, chunks, owner);
        Box::pin(async move {
            let position = write.await?;
            match after_fault {
                Some(message) => Err(WorldError::Storage(message)),
                None => Ok(position),
            }
        })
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
        if let Some(reads) = self.stream_reads.lock().as_mut() {
            reads.push((start_index, limit));
        }
        if let Some(message) = self.stream_read_fault.lock().clone() {
            return Box::pin(async move { Err(WorldError::Storage(message)) });
        }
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
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        self.inner
            .renew_lease(run_id, worker_id, generation, now, lease_ms)
    }
    fn release_run_caches(&self, run_id: &str) {
        self.inner.release_run_caches(run_id)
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
    fn record_worker_claims<'a>(
        &'a self,
        worker_id: &'a str,
        deployments: Option<&'a [String]>,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.record_worker_claims(worker_id, deployments, now)
    }
    fn list_unclaimed_runs<'a>(
        &'a self,
        live_since: DateTime<Utc>,
        idle_before: DateTime<Utc>,
        forget_before: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        self.inner
            .list_unclaimed_runs(live_since, idle_before, forget_before, limit)
    }
    fn subscribe(&self) -> broadcast::Receiver<StoreNotice> {
        self.inner.subscribe()
    }
}
