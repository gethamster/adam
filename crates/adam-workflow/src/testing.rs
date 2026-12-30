//! Test support: a chaos store that injects failures at chosen appends.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use parking_lot::Mutex;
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

struct EventFailure {
    run_id: String,
    event_type: EventType,
    remaining: usize,
    step_name: Option<String>,
    step_correlation: Option<String>,
}

/// Makes `engine` order its operations as builds did before their
/// [`WorkflowCtx::order_mark`](crate::WorkflowCtx::order_mark)s, so that a test can record the
/// history such a build left behind and replay it with an ordinary engine.
pub fn write_earlier_order(engine: &crate::Engine) {
    engine.write_earlier_order();
}

/// Wraps a store and fails the N-th `create_event` call.
pub struct ChaosStore {
    effect_ordinal: Option<u64>,
    cursor_loss_at_revision: Option<u64>,
    inner: Arc<dyn WorldStore>,
    atomic_publication: bool,
    native_session_cursor: bool,
    after_effect_commit: Mutex<Option<AfterEffectCommit>>,
    before_effect_commit: Mutex<Option<BeforeEffectCommit>>,
    calls: AtomicUsize,
    fail_at: AtomicUsize,
    before_commit: std::sync::atomic::AtomicBool,
    failures: AtomicUsize,
    stream_namespace: Option<String>,
    stream_run: Option<String>,
    stream_calls: AtomicUsize,
    stream_fail_at: AtomicUsize,
    stream_event_fault: Option<(String, AtomicUsize)>,
    event_fault: Mutex<Option<EventFailure>>,
    before_event: Mutex<Option<BeforeEvent>>,
    after_delivery_view: Mutex<Option<Skipped>>,
    before_publication: Mutex<Option<Skipped>>,
    after_owner_check: Mutex<Option<Skipped>>,
    refused_publications: Mutex<Vec<Bytes>>,
    step_order: Mutex<Option<StepOrder>>,
}

/// The order of two step completions, armed by [`ChaosStore::arm_step_order`].
struct StepOrder {
    run_id: String,
    first: String,
    /// The step that waits, and how many of its completions pass before. Taken by the one held.
    second: Option<(String, usize)>,
    first_completed: Arc<tokio::sync::Notify>,
}

/// Work another writer does just before one owned append, armed by [`ChaosStore::arm_before_event`].
type AfterEffectCommit =
    Box<dyn FnOnce(String, crate::SessionEffectReceipt) -> BoxFuture<'static, ()> + Send>;

type BeforeEffectCommit = (
    crate::SessionEffectPhase,
    Box<dyn FnOnce(String, crate::SessionEffectCommit) -> BoxFuture<'static, ()> + Send>,
);

/// How many calls to let pass, then what happens at the next one.
type Skipped = (usize, Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>);

type BeforeEvent = (
    String,
    EventType,
    Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>,
);

impl ChaosStore {
    pub fn new(inner: Arc<dyn WorldStore>, fail_at_call: usize, mode: ChaosMode) -> Self {
        Self {
            effect_ordinal: None,
            cursor_loss_at_revision: None,
            inner,
            atomic_publication: true,
            native_session_cursor: false,
            after_effect_commit: Mutex::new(None),
            before_effect_commit: Mutex::new(None),
            calls: AtomicUsize::new(0),
            fail_at: AtomicUsize::new(fail_at_call),
            before_commit: std::sync::atomic::AtomicBool::new(mode == ChaosMode::BeforeCommit),
            failures: AtomicUsize::new(0),
            stream_namespace: None,
            stream_run: None,
            stream_calls: AtomicUsize::new(0),
            stream_fail_at: AtomicUsize::new(usize::MAX),
            stream_event_fault: None,
            event_fault: Mutex::new(None),
            before_event: Mutex::new(None),
            after_delivery_view: Mutex::new(None),
            before_publication: Mutex::new(None),
            after_owner_check: Mutex::new(None),
            refused_publications: Mutex::new(Vec::new()),
            step_order: Mutex::new(None),
        }
    }

    /// Opts a fixture into the actual native cursor/effect store contract.
    /// Limits effect crash injection to one operation slot, excluding unrelated effects.
    /// Relinquishes the owner after this cursor revision commits, before its acknowledgement.
    /// A fresh engine can then resume from that exact boundary without waiting for lease expiry.
    pub fn with_cursor_loss_at_revision(mut self, revision: u64) -> Self {
        self.cursor_loss_at_revision = Some(revision);
        self
    }

    pub fn with_effect_ordinal(mut self, ordinal: u64) -> Self {
        self.effect_ordinal = Some(ordinal);
        self
    }

    pub fn with_session_cursor(mut self) -> Self {
        self.native_session_cursor = true;
        self
    }

    /// Pauses after the next completed effect is durable but before its caller receives ACK.
    /// A subprocess test can kill the owner here and reopen the real database independently.
    pub fn arm_after_completed_effect(
        &self,
        action: impl FnOnce(String, crate::SessionEffectReceipt) -> BoxFuture<'static, ()>
        + Send
        + 'static,
    ) {
        *self.after_effect_commit.lock() = Some(Box::new(action));
    }

    /// Pauses before the completed effect is persisted, after external execution returned.
    pub fn arm_before_completed_effect(
        &self,
        action: impl FnOnce(String, crate::SessionEffectCommit) -> BoxFuture<'static, ()>
        + Send
        + 'static,
    ) {
        *self.before_effect_commit.lock() =
            Some((crate::SessionEffectPhase::Completed, Box::new(action)));
    }

    /// Pauses after preparation but before admission can authorize any external execution.
    pub fn arm_before_admitted_effect(
        &self,
        action: impl FnOnce(String, crate::SessionEffectCommit) -> BoxFuture<'static, ()>
        + Send
        + 'static,
    ) {
        *self.before_effect_commit.lock() =
            Some((crate::SessionEffectPhase::Admitted, Box::new(action)));
    }

    /// Runs `action` once, just before the run's next owned append of `event_type`, as another
    /// writer racing that append would: whatever `action` appends lands between the owner's last
    /// read and its own event.
    pub fn arm_before_event(
        &self,
        run_id: &str,
        event_type: EventType,
        action: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static,
    ) {
        *self.before_event.lock() = Some((run_id.to_string(), event_type, Box::new(action)));
    }

    /// Runs `action` once, between the first query of a read of a Session's current state and the
    /// queries that follow it, as another writer would. The first `skip` reads pass untouched.
    pub fn arm_after_delivery_view(
        &self,
        skip: usize,
        action: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static,
    ) {
        *self.after_delivery_view.lock() = Some((skip, Box::new(action)));
    }

    /// Runs `action` once, just before a publication of a Session is committed: after its owner
    /// read the state it is checked against. The first `skip` publications pass untouched.
    pub fn arm_before_publication(
        &self,
        skip: usize,
        action: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static,
    ) {
        *self.before_publication.lock() = Some((skip, Box::new(action)));
    }

    /// Runs `action` once, just after a step was found to own its run still: between its read of
    /// a Session's state and what it then saves. The first `skip` such checks pass untouched.
    pub fn arm_after_owner_check(
        &self,
        skip: usize,
        action: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static,
    ) {
        *self.after_owner_check.lock() = Some((skip, Box::new(action)));
    }

    /// The source bindings of the publications that were refused so far because the Session had
    /// moved since its owner read it.
    pub fn refused_publications(&self) -> Vec<Bytes> {
        self.refused_publications.lock().clone()
    }

    /// Two steps of one run that are in flight together complete in this order: one completion of
    /// `second` is written only after a completion of `first`, as on a machine that is slow at
    /// just that step. The first `skip` completions of `second` pass untouched.
    pub fn arm_step_order(&self, run_id: &str, first: &str, second: &str, skip: usize) {
        *self.step_order.lock() = Some(StepOrder {
            run_id: run_id.to_string(),
            first: first.to_string(),
            second: Some((second.to_string(), skip)),
            first_completed: Arc::default(),
        });
    }

    /// What this completion waits for, and what it reports once it is written.
    fn step_order_of(
        &self,
        run_id: &str,
        request: &CreateEvent,
    ) -> (
        Option<Arc<tokio::sync::Notify>>,
        Option<Arc<tokio::sync::Notify>>,
    ) {
        let EventData::StepCompleted {
            step_name: Some(name),
            ..
        } = &request.data
        else {
            return (None, None);
        };
        let mut armed = self.step_order.lock();
        let Some(order) = armed.as_mut().filter(|order| order.run_id == run_id) else {
            return (None, None);
        };
        let reports = (order.first == *name).then(|| order.first_completed.clone());
        let waits = match &mut order.second {
            Some((second, skip)) if second == name && *skip > 0 => {
                *skip -= 1;
                None
            }
            Some((second, _)) if second == name => {
                order.second = None;
                Some(order.first_completed.clone())
            }
            _ => None,
        };
        (waits, reports)
    }

    fn take_skipped(
        armed: &Mutex<Option<Skipped>>,
    ) -> Option<Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>> {
        let mut armed = armed.lock();
        match armed.take() {
            Some((0, action)) => Some(action),
            Some((skip, action)) => {
                *armed = Some((skip - 1, action));
                None
            }
            None => None,
        }
    }

    fn take_before_event(
        &self,
        run_id: &str,
        request: &CreateEvent,
    ) -> Option<Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>> {
        let mut armed = self.before_event.lock();
        let matches = armed.as_ref().is_some_and(|(run, event_type, _)| {
            run == run_id && *event_type == request.data.event_type()
        });
        matches
            .then(|| armed.take().map(|(_, _, action)| action))
            .flatten()
    }

    /// Exercises supported legacy creation while retaining the real underlying store.
    pub fn without_atomic_publication(mut self) -> Self {
        self.atomic_publication = false;
        self
    }

    /// Number of `create_event` calls observed so far.
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn failures(&self) -> usize {
        self.failures.load(Ordering::SeqCst)
    }

    /// Arms a bounded fault for one exact native run/event, using this store's commit mode.
    pub fn arm_event_failure(&self, run_id: &str, event_type: EventType, failures: usize) {
        *self.event_fault.lock() = Some(EventFailure {
            run_id: run_id.to_string(),
            event_type,
            remaining: failures,
            step_name: None,
            step_correlation: None,
        });
    }

    /// Arms completion failure for the first matching native step started after this call.
    /// Its actual correlation ID also selects completions which omit the optional step name.
    pub fn arm_step_completion_failure(&self, run_id: &str, step_name: &str, failures: usize) {
        *self.event_fault.lock() = Some(EventFailure {
            run_id: run_id.to_string(),
            event_type: EventType::StepCompleted,
            remaining: failures,
            step_name: Some(step_name.to_string()),
            step_correlation: None,
        });
    }

    /// Like [`Self::arm_step_completion_failure`], for the first matching step of any run.
    pub fn arm_any_step_completion_failure(&self, step_name: &str, failures: usize) {
        self.arm_step_completion_failure("", step_name, failures);
    }

    fn event_should_fail(
        &self,
        run_id: Option<&str>,
        request: &CreateEvent,
        params: &CreateEventParams,
    ) -> bool {
        let mut target = self.event_fault.lock();
        let Some(target) = target.as_mut() else {
            return false;
        };
        if (!target.run_id.is_empty()
            && run_id.or(params.run_id.as_deref()) != Some(target.run_id.as_str()))
            || target.remaining == 0
        {
            return false;
        }
        if let Some(name) = &target.step_name {
            match &request.data {
                EventData::StepStarted { step_name, .. } => {
                    if step_name.as_ref() == Some(name) && target.step_correlation.is_none() {
                        target.step_correlation = request.correlation_id.clone();
                    }
                    return false;
                }
                EventData::StepCompleted { step_name, .. }
                    if target.step_correlation.is_some()
                        && request.correlation_id == target.step_correlation
                        && step_name.as_ref().is_none_or(|actual| actual == name) => {}
                _ => return false,
            }
        }
        if request.data.event_type() != target.event_type {
            return false;
        }
        target.remaining -= 1;
        true
    }

    /// Injects a failure for one named native stream, independently of workflow-event writes.
    pub fn with_stream_write_failure(mut self, namespace: impl Into<String>, call: usize) -> Self {
        self.stream_namespace = Some(namespace.into());
        self.stream_fail_at.store(call, Ordering::SeqCst);
        self
    }

    /// Fails matching physical JSON events or stream-27 commit facts, excluding empty probes.
    pub fn with_stream_event_failures(
        mut self,
        namespace: impl Into<String>,
        event_type: impl Into<String>,
        failures: usize,
    ) -> Self {
        self.stream_namespace = Some(namespace.into());
        self.stream_event_fault = Some((event_type.into(), AtomicUsize::new(failures)));
        self
    }

    /// Restricts stream faults to one exact native run; event selectors remain independent.
    pub fn with_stream_fault_run(mut self, run_id: impl Into<String>) -> Self {
        self.stream_run = Some(run_id.into());
        self
    }

    fn stream_should_fail_for_run(&self, run_id: &str, name: &str, chunks: &[Bytes]) -> bool {
        self.stream_run
            .as_deref()
            .is_none_or(|expected| expected == run_id)
            && self.stream_should_fail(name, chunks)
    }

    fn stream_should_fail(&self, name: &str, chunks: &[Bytes]) -> bool {
        if self.stream_namespace.as_deref() != Some(name) {
            return false;
        }
        let call = self.stream_calls.fetch_add(1, Ordering::SeqCst) + 1;
        let matches = self
            .stream_event_fault
            .as_ref()
            .is_some_and(|(kind, remaining)| {
                chunks
                    .iter()
                    .any(|bytes| stream_chunk_matches_event(name, kind, bytes))
                    && remaining
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
                            count.checked_sub(1)
                        })
                        .is_ok()
            });
        matches || call == self.stream_fail_at.load(Ordering::SeqCst)
    }

    pub fn stream_write_calls(&self) -> usize {
        self.stream_calls.load(Ordering::SeqCst)
    }

    /// Arms one more `create_event` failure at the absolute call number `fail_at_call`, landing
    /// as `mode` says: a later failure through the same store, as a restarted process meets one.
    pub fn rearm(&self, fail_at_call: usize, mode: ChaosMode) {
        self.before_commit
            .store(mode == ChaosMode::BeforeCommit, Ordering::SeqCst);
        self.fail_at.store(fail_at_call, Ordering::SeqCst);
    }

    /// Disables further injected failures.
    pub fn disarm(&self) {
        self.fail_at.store(usize::MAX, Ordering::SeqCst);
        self.stream_fail_at.store(usize::MAX, Ordering::SeqCst);
        *self.event_fault.lock() = None;
        if let Some((_, remaining)) = &self.stream_event_fault {
            remaining.store(0, Ordering::SeqCst);
        }
    }
}

fn stream_chunk_matches_event(name: &str, kind: &str, bytes: &[u8]) -> bool {
    let Ok(event) = serde_json::from_slice::<serde_json::Value>(bytes) else {
        return false;
    };
    if event.get("type").and_then(serde_json::Value::as_str) == Some(kind) {
        return true;
    }
    name == SESSION_LINES_STREAM
        && serde_json::from_value::<adam_protocol::session_lines::CommitLine>(event)
            .ok()
            .is_some_and(|line| {
                line.facts.into_iter().any(|fact| {
                    serde_json::from_value::<adam_protocol::session_lines::SessionRecord>(fact)
                        .is_ok_and(|record| record.record_type == kind)
                })
            })
}

impl WorldStore for ChaosStore {
    fn session_call_names_imported<'a>(&'a self, run: &'a str) -> BoxFuture<'a, StoreResult<bool>> {
        self.inner.session_call_names_imported(run)
    }
    fn reserve_session_call_name_owned<'a>(
        &'a self,
        run: &'a str,
        known: Vec<String>,
        raw: Option<String>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<Option<String>>> {
        self.inner
            .reserve_session_call_name_owned(run, known, raw, owner)
    }
    fn supports_session_cursor(&self) -> bool {
        self.native_session_cursor && self.inner.supports_session_cursor()
    }
    fn put_journal_value_owned<'a>(
        &'a self,
        run: &'a str,
        value: JsonValue,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<JournalValueRef>> {
        self.inner.put_journal_value_owned(run, value, owner)
    }
    fn get_journal_values<'a>(
        &'a self,
        run_id: &'a str,
        references: &'a [crate::JournalValueRef],
    ) -> BoxFuture<'a, StoreResult<Vec<adam_protocol::JsonValue>>> {
        self.inner.get_journal_values(run_id, references)
    }

    fn get_journal_value<'a>(
        &'a self,
        run: &'a str,
        reference: &'a JournalValueRef,
    ) -> BoxFuture<'a, StoreResult<JsonValue>> {
        self.inner.get_journal_value(run, reference)
    }
    fn load_session_cursor<'a>(
        &'a self,
        run: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionCursor>>> {
        self.inner.load_session_cursor(run)
    }
    fn commit_session_cursor_owned<'a>(
        &'a self,
        run: &'a str,
        commit: crate::SessionCursorCommit,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionCursorReceipt>> {
        Box::pin(async move {
            let receipt = self
                .inner
                .commit_session_cursor_owned(run, commit, owner)
                .await?;
            if self.cursor_loss_at_revision == Some(receipt.cursor.revision) {
                self.inner
                    .release_lease(
                        run,
                        &owner.lease.worker_id,
                        &owner.lease.generation,
                        Some(chrono::Utc::now()),
                        0,
                    )
                    .await?;
                return Err(WorldError::ExecutionOwnershipLost);
            }
            Ok(receipt)
        })
    }
    fn load_session_effect<'a>(
        &'a self,
        run: &'a str,
        key: &'a crate::SessionEffectKey,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectRecord>>> {
        self.inner.load_session_effect(run, key)
    }
    fn pending_session_effects<'a>(
        &'a self,
        run: &'a str,
        after: Option<&'a crate::SessionEffectKey>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectRecord>>> {
        self.inner.pending_session_effects(run, after, limit)
    }
    fn session_cursor_receipts<'a>(
        &'a self,
        run: &'a str,
        after: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionCursorReceipt>>> {
        self.inner.session_cursor_receipts(run, after, limit)
    }
    fn load_session_effect_receipt<'a>(
        &'a self,
        run: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectReceipt>>> {
        self.inner.load_session_effect_receipt(run, key)
    }
    fn session_effect_receipts<'a>(
        &'a self,
        run: &'a str,
        after: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectReceipt>>> {
        self.inner.session_effect_receipts(run, after, limit)
    }
    fn commit_session_effects_owned<'a>(
        &'a self,
        run: &'a str,
        commit: crate::SessionEffectCommit,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionEffectReceipt>> {
        Box::pin(async move {
            let callback = {
                let mut armed = self.before_effect_commit.lock();
                if armed.as_ref().is_some_and(|(phase, _)| {
                    commit.effects.iter().any(|effect| {
                        effect.phase == *phase
                            && self
                                .effect_ordinal
                                .is_none_or(|ordinal| effect.key.ordinal == ordinal)
                    })
                }) {
                    armed.take().map(|(_, action)| action)
                } else {
                    None
                }
            };
            if let Some(callback) = callback {
                callback(run.to_owned(), commit.clone()).await;
            }
            let receipt = self
                .inner
                .commit_session_effects_owned(run, commit, owner)
                .await?;
            let callback = if receipt.commit.effects.iter().any(|effect| {
                effect.phase == crate::SessionEffectPhase::Completed
                    && self
                        .effect_ordinal
                        .is_none_or(|ordinal| effect.key.ordinal == ordinal)
            }) {
                self.after_effect_commit.lock().take()
            } else {
                None
            };
            if let Some(callback) = callback {
                callback(run.to_owned(), receipt.clone()).await;
            }
            Ok(receipt)
        })
    }

    fn supports_atomic_start_hook(&self) -> bool {
        self.inner.supports_atomic_start_hook()
    }

    fn session_projection_tail<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<i64>>> {
        self.inner.session_projection_tail(run_id)
    }
    fn session_projection_entry<'a>(
        &'a self,
        run_id: &'a str,
        group: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::store::SessionProjectionEntry>>> {
        self.inner.session_projection_entry(run_id, group, key)
    }
    fn session_projection_entries<'a>(
        &'a self,
        run_id: &'a str,
        group: &'a str,
        partition: Option<&'a str>,
        active_only: bool,
        after: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::store::SessionProjectionEntry>>> {
        self.inner
            .session_projection_entries(run_id, group, partition, active_only, after, limit)
    }

    fn session_call_stream_coverage<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<bool>>> {
        self.inner.session_call_stream_coverage(run_id)
    }

    fn supports_atomic_publication(&self) -> bool {
        self.atomic_publication && self.inner.supports_atomic_publication()
    }

    fn session_delivery_view<'a>(
        &'a self,
        run_id: &'a str,
        extra_steps: &'a [String],
        include_completed: bool,
    ) -> BoxFuture<'a, StoreResult<Option<crate::store::SessionDeliveryView>>> {
        Box::pin(async move {
            let view = self
                .inner
                .session_delivery_view(run_id, extra_steps, include_completed)
                .await;
            if let Some(action) = Self::take_skipped(&self.after_delivery_view) {
                action().await;
            }
            view
        })
    }
    fn session_registered_sources<'a>(
        &'a self,
        run_id: &'a str,
        event_ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<crate::store::SessionRegisteredSources>> {
        self.inner.session_registered_sources(run_id, event_ids)
    }
    fn session_step_sources_by_id<'a>(
        &'a self,
        run_id: &'a str,
        ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<Vec<crate::store::SessionStepSource>>> {
        self.inner.session_step_sources_by_id(run_id, ids)
    }

    fn session_publication<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a crate::store::PublicationKey,
    ) -> BoxFuture<'a, StoreResult<Option<crate::store::PublicationRecord>>> {
        self.inner.session_publication(run_id, key)
    }

    fn publish_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: OwnedPublication,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<PublicationReceipt>> {
        Box::pin(async move {
            let armed = Self::take_skipped(&self.before_publication);
            if let Some(action) = armed {
                action().await;
            }
            let fail = request.appends.iter().any(|append| {
                self.stream_should_fail_for_run(run_id, &append.name, &append.chunks)
            });
            if fail && self.before_commit.load(Ordering::SeqCst) {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::PublicationWriteNotCommitted(
                    "chaos: publication failed before commit".into(),
                ));
            }
            let binding = request.binding.clone();
            let result = self.inner.publish_owned(run_id, request, owner).await;
            if matches!(&result, Err(WorldError::EntityConflict(_))) {
                self.refused_publications.lock().push(binding);
            }
            if fail && result.is_ok() {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage(
                    "chaos: publication failed after commit".into(),
                ));
            }
            result
        })
    }

    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let targeted = self.event_should_fail(run_id, &request, &params);
            let fail = call == self.fail_at.load(Ordering::SeqCst) || targeted;
            if fail && self.before_commit.load(Ordering::SeqCst) {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage("chaos: failed before commit".into()));
            }
            let result = self.inner.create_event(run_id, request, params).await;
            if fail && result.is_ok() {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage("chaos: failed after commit".into()));
            }
            result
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
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let targeted = self.event_should_fail(run_id, &request, &params);
            let fail = call == self.fail_at.load(Ordering::SeqCst) || targeted;
            if fail && self.before_commit.load(Ordering::SeqCst) {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage(
                    "chaos: Session event failed before commit".into(),
                ));
            }
            let result = self
                .inner
                .create_session_event(run_id, request, params, projection)
                .await;
            if fail && result.is_ok() {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage(
                    "chaos: Session event failed after commit".into(),
                ));
            }
            result
        })
    }
    fn verify_session_terminal_publication<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.verify_session_terminal_publication(run_id)
    }

    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            if let Some(action) = self.take_before_event(run_id, &request) {
                action().await;
            }
            let (waits, reports) = self.step_order_of(run_id, &request);
            if let Some(first_completed) = waits {
                first_completed.notified().await;
            }
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let targeted = self.event_should_fail(Some(run_id), &request, &params);
            let fail = call == self.fail_at.load(Ordering::SeqCst) || targeted;
            if fail && self.before_commit.load(Ordering::SeqCst) {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage("chaos: failed before commit".into()));
            }
            let result = self
                .inner
                .create_event_owned(run_id, request, params, owner)
                .await;
            if let Some(first_completed) = reports
                && result.is_ok()
            {
                first_completed.notify_one();
            }
            if fail && result.is_ok() {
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
    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<crate::WorkflowRunMetadata>> {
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
        Box::pin(async move {
            let fail = self.stream_should_fail_for_run(run_id, name, &chunks);
            if fail && self.before_commit.load(Ordering::SeqCst) {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage(
                    "chaos: stream append failed before commit".into(),
                ));
            }
            let result = self.inner.stream_write(run_id, name, chunks).await;
            if fail {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage(
                    "chaos: stream append failed after commit".into(),
                ));
            }
            result
        })
    }
    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(async move {
            let fail = self.stream_should_fail_for_run(run_id, name, &chunks);
            if fail && self.before_commit.load(Ordering::SeqCst) {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage(
                    "chaos: stream append failed before commit".into(),
                ));
            }
            let checks_only = chunks.is_empty();
            let result = self
                .inner
                .stream_write_owned(run_id, name, chunks, owner)
                .await;
            if checks_only
                && result.is_ok()
                && let Some(action) = Self::take_skipped(&self.after_owner_check)
            {
                action().await;
            }
            if fail && result.is_ok() {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(WorldError::Storage(
                    "chaos: stream append failed after commit".into(),
                ));
            }
            result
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

/// splitmix64: a tiny, dependency-free, seedable PRNG. Not cryptographic; good enough to spread
/// chaos decisions deterministically from a seed for reproducible soak runs.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Wraps a store and injects randomized crash failures across *every* mutating call (events,
/// streams, leases, wakes, purges, attributes), seeded for reproducibility. Unlike [`ChaosStore`]
/// (which targets one exact `create_event` call), this is meant for long-running soak runs that
/// fuzz many concurrent runs and workers against one store at once: `cargo xtask soak` is the
/// primary caller.
pub struct RandomChaosStore {
    inner: Arc<dyn WorldStore>,
    rng_state: AtomicU64,
    /// Chance (0..=1000, i.e. parts per mille) that any given mutating call is chaos-failed.
    probability_per_mille: u32,
    calls: AtomicUsize,
    failures: AtomicUsize,
}

impl RandomChaosStore {
    pub fn new(inner: Arc<dyn WorldStore>, seed: u64, probability_per_mille: u32) -> Self {
        Self {
            inner,
            rng_state: AtomicU64::new(seed ^ 0xD1B5_4A32_D192_ED03),
            probability_per_mille: probability_per_mille.min(1000),
            calls: AtomicUsize::new(0),
            failures: AtomicUsize::new(0),
        }
    }

    /// Number of mutating calls observed so far (across every wrapped method).
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// Number of calls this wrapper actually failed.
    pub fn failures(&self) -> usize {
        self.failures.load(Ordering::SeqCst)
    }

    /// Draws the next pseudo-random u64. Concurrent callers may race the load/store (this is a
    /// soak-test PRNG, not a synchronization primitive), which only blurs the sequence — it never
    /// panics or loses atomicity of the store operation each draw gates.
    fn next_u64(&self) -> u64 {
        let mut state = self.rng_state.load(Ordering::SeqCst);
        let value = splitmix64(&mut state);
        self.rng_state.store(state, Ordering::SeqCst);
        value
    }

    /// Rolls whether this mutating call should be chaos-failed, and if so, which mode.
    fn roll(&self) -> Option<ChaosMode> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.probability_per_mille == 0
            || (self.next_u64() % 1000) as u32 >= self.probability_per_mille
        {
            return None;
        }
        self.failures.fetch_add(1, Ordering::SeqCst);
        Some(if self.next_u64().is_multiple_of(2) {
            ChaosMode::BeforeCommit
        } else {
            ChaosMode::AfterCommit
        })
    }

    /// Applies a rolled decision around one mutating call to the inner store.
    async fn guarded<T, F>(&self, op: F) -> StoreResult<T>
    where
        F: std::future::Future<Output = StoreResult<T>>,
    {
        match self.roll() {
            Some(ChaosMode::BeforeCommit) => Err(WorldError::Storage(
                "chaos: random failure before commit".into(),
            )),
            Some(ChaosMode::AfterCommit) => match op.await {
                Ok(_) => Err(WorldError::Storage(
                    "chaos: random failure after commit".into(),
                )),
                Err(error) => Err(error),
            },
            None => op.await,
        }
    }
}

impl WorldStore for RandomChaosStore {
    fn supports_atomic_start_hook(&self) -> bool {
        self.inner.supports_atomic_start_hook()
    }

    fn session_projection_tail<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<i64>>> {
        self.inner.session_projection_tail(run_id)
    }
    fn session_projection_entry<'a>(
        &'a self,
        run_id: &'a str,
        group: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::store::SessionProjectionEntry>>> {
        self.inner.session_projection_entry(run_id, group, key)
    }
    fn session_projection_entries<'a>(
        &'a self,
        run_id: &'a str,
        group: &'a str,
        partition: Option<&'a str>,
        active_only: bool,
        after: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::store::SessionProjectionEntry>>> {
        self.inner
            .session_projection_entries(run_id, group, partition, active_only, after, limit)
    }

    fn session_call_stream_coverage<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<bool>>> {
        self.inner.session_call_stream_coverage(run_id)
    }

    fn supports_atomic_publication(&self) -> bool {
        self.inner.supports_atomic_publication()
    }

    fn session_delivery_view<'a>(
        &'a self,
        run_id: &'a str,
        extra_steps: &'a [String],
        include_completed: bool,
    ) -> BoxFuture<'a, StoreResult<Option<crate::store::SessionDeliveryView>>> {
        self.inner
            .session_delivery_view(run_id, extra_steps, include_completed)
    }
    fn session_registered_sources<'a>(
        &'a self,
        run_id: &'a str,
        event_ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<crate::store::SessionRegisteredSources>> {
        self.inner.session_registered_sources(run_id, event_ids)
    }
    fn session_step_sources_by_id<'a>(
        &'a self,
        run_id: &'a str,
        ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<Vec<crate::store::SessionStepSource>>> {
        self.inner.session_step_sources_by_id(run_id, ids)
    }

    fn session_publication<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a crate::store::PublicationKey,
    ) -> BoxFuture<'a, StoreResult<Option<crate::store::PublicationRecord>>> {
        self.inner.session_publication(run_id, key)
    }

    fn publish_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: OwnedPublication,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<PublicationReceipt>> {
        Box::pin(self.guarded(self.inner.publish_owned(run_id, request, owner)))
    }

    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(self.guarded(self.inner.create_event(run_id, request, params)))
    }
    fn create_session_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
        projection: NativeSessionEventProjection,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(
            self.guarded(
                self.inner
                    .create_session_event(run_id, request, params, projection),
            ),
        )
    }
    fn verify_session_terminal_publication<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.verify_session_terminal_publication(run_id)
    }

    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(
            self.guarded(
                self.inner
                    .create_event_owned(run_id, request, params, owner),
            ),
        )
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
    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<crate::WorkflowRunMetadata>> {
        Box::pin(self.guarded(self.inner.get_run_metadata(run_id)))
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
        Box::pin(self.guarded(self.inner.set_attributes(run_id, changes, allow_reserved)))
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
        Box::pin(self.guarded(self.inner.stream_write(run_id, name, chunks)))
    }
    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(self.guarded(self.inner.stream_write_owned(run_id, name, chunks, owner)))
    }
    fn stream_close<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(self.guarded(self.inner.stream_close(run_id, name)))
    }
    fn stream_close_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(self.guarded(self.inner.stream_close_owned(run_id, name, owner)))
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
        Box::pin(self.guarded(self.inner.claim_due_runs(
            worker_id,
            deployment_id,
            now,
            lease_ms,
            limit,
        )))
    }
    fn claim_run<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<Option<RunLease>>> {
        Box::pin(self.guarded(self.inner.claim_run(run_id, worker_id, now, lease_ms)))
    }
    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        Box::pin(
            self.guarded(
                self.inner
                    .renew_lease(run_id, worker_id, generation, now, lease_ms),
            ),
        )
    }
    fn release_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(self.guarded(self.inner.release_lease(
            run_id,
            worker_id,
            generation,
            wake_at,
            seen_event_count,
        )))
    }
    fn wake_run<'a>(
        &'a self,
        run_id: &'a str,
        at: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(self.guarded(self.inner.wake_run(run_id, at)))
    }
    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(self.guarded(self.inner.purge_run(run_id, now)))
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

#[cfg(test)]
mod targeted_event_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn named_step_completion_fault_uses_exact_started_run_and_correlation() {
        let store = ChaosStore::new(
            Arc::new(crate::MemoryStore::new()),
            usize::MAX,
            ChaosMode::BeforeCommit,
        );
        let started = |id, name: &str| {
            CreateEvent::new(
                id,
                EventData::StepStarted {
                    step_name: Some(name.into()),
                    attempt: Some(1),
                    owner_message_id: None,
                },
            )
        };
        let completed = |id, name: Option<&str>| {
            CreateEvent::new(
                id,
                EventData::StepCompleted {
                    step_name: name.map(str::to_string),
                    result: json!(null),
                },
            )
        };
        let params = CreateEventParams::default();
        store.arm_step_completion_failure("target", "publishRelayedAnswers", 1);
        assert!(!store.event_should_fail(
            Some("other"),
            &started(Some("source"), "publishRelayedAnswers"),
            &params
        ));
        assert!(!store.event_should_fail(
            Some("target"),
            &completed(Some("source"), None),
            &params
        ));
        assert!(!store.event_should_fail(
            Some("target"),
            &started(Some("other-step"), "unrelated"),
            &params
        ));
        assert!(!store.event_should_fail(
            Some("target"),
            &started(None, "publishRelayedAnswers"),
            &params
        ));
        assert!(!store.event_should_fail(
            Some("target"),
            &started(Some("source"), "publishRelayedAnswers"),
            &params
        ));
        assert!(!store.event_should_fail(
            Some("target"),
            &completed(Some("other-step"), None),
            &params
        ));
        assert!(!store.event_should_fail(Some("other"), &completed(Some("source"), None), &params));
        assert!(!store.event_should_fail(
            Some("target"),
            &completed(Some("source"), Some("unrelated")),
            &params
        ));
        assert!(store.event_should_fail(Some("target"), &completed(Some("source"), None), &params));
        assert!(!store.event_should_fail(
            Some("target"),
            &completed(Some("source"), None),
            &params
        ));
        store.arm_step_completion_failure("target", "publishRelayedAnswers", 1);
        assert!(!store.event_should_fail(
            Some("target"),
            &completed(Some("source"), None),
            &params
        ));
        assert!(!store.event_should_fail(
            Some("target"),
            &started(Some("new-source"), "publishRelayedAnswers"),
            &params
        ));
        store.disarm();
        assert!(!store.event_should_fail(
            Some("target"),
            &completed(Some("new-source"), None),
            &params
        ));
        store.arm_event_failure("target", EventType::StepCompleted, 1);
        assert!(store.event_should_fail(
            Some("target"),
            &completed(Some("any-source"), None),
            &params
        ));
        assert!(!store.event_should_fail(
            Some("target"),
            &completed(Some("any-source"), None),
            &params
        ));
    }

    #[test]
    fn stream_fact_faults_ignore_probes_and_preserve_legacy_event_matching() {
        let fault = ChaosStore::new(
            Arc::new(crate::MemoryStore::new()),
            usize::MAX,
            ChaosMode::AfterCommit,
        )
        .with_stream_event_failures(SESSION_LINES_STREAM, "session.started", 1);
        let matching = Bytes::from(serde_json::to_vec(&json!({"at":"1970-01-01T00:00:00.000Z","facts":[{"type":"session.started","data":{}}]})).unwrap());
        assert!(!fault.stream_should_fail(SESSION_LINES_STREAM, &[]));
        assert!(
            !fault.stream_should_fail(SESSION_LINES_STREAM, &[Bytes::from_static(b"not JSON")])
        );
        assert!(!fault.stream_should_fail(
            SESSION_LINES_STREAM,
            &[Bytes::from_static(
                br#"{"facts":[{"type":"session.started","data":{}}]}"#
            )]
        ));
        assert!(!fault.stream_should_fail(
            SESSION_LINES_STREAM,
            &[Bytes::from_static(
                br#"{"at":"time","facts":[{"type":"session.started"}]}"#
            )]
        ));
        assert!(!fault.stream_should_fail("default", std::slice::from_ref(&matching)));
        let unrelated = Bytes::from(
            serde_json::to_vec(
                &json!({"at":"time","facts":[{"type":"delivery.admitted","data":{}}]}),
            )
            .unwrap(),
        );
        assert!(!fault.stream_should_fail(SESSION_LINES_STREAM, &[unrelated]));
        assert!(fault.stream_should_fail_for_run(
            "unscoped-run",
            SESSION_LINES_STREAM,
            std::slice::from_ref(&matching)
        ));
        let scoped = ChaosStore::new(
            Arc::new(crate::MemoryStore::new()),
            usize::MAX,
            ChaosMode::BeforeCommit,
        )
        .with_stream_event_failures(SESSION_LINES_STREAM, "session.started", 1)
        .with_stream_fault_run("parent");
        assert!(!scoped.stream_should_fail_for_run(
            "child",
            SESSION_LINES_STREAM,
            std::slice::from_ref(&matching)
        ));
        assert_eq!(scoped.stream_write_calls(), 0);
        assert!(scoped.stream_should_fail_for_run(
            "parent",
            SESSION_LINES_STREAM,
            std::slice::from_ref(&matching)
        ));
        assert!(!scoped.stream_should_fail_for_run(
            "child",
            SESSION_LINES_STREAM,
            std::slice::from_ref(&matching)
        ));
        assert!(!scoped.stream_should_fail_for_run(
            "parent",
            SESSION_LINES_STREAM,
            std::slice::from_ref(&matching)
        ));
        assert!(!fault.stream_should_fail(SESSION_LINES_STREAM, &[matching]));
        let legacy = ChaosStore::new(
            Arc::new(crate::MemoryStore::new()),
            usize::MAX,
            ChaosMode::AfterCommit,
        )
        .with_stream_event_failures("default", "message.appended", 1);
        assert!(legacy.stream_should_fail(
            "default",
            &[Bytes::from_static(br#"{"type":"message.appended"}"#)]
        ));
        assert!(!legacy.stream_should_fail(
            "default",
            &[Bytes::from_static(br#"{"type":"message.appended"}"#)]
        ));
    }

    async fn create(store: &dyn WorldStore, id: &str) {
        store
            .create_event(
                None,
                CreateEvent::new(
                    None,
                    EventData::RunCreated {
                        deployment_id: "targeted-fault".into(),
                        workflow_name: "workflow//test//targeted-fault".into(),
                        input: json!({}),
                        attributes: None,
                        allow_reserved_attributes: false,
                        execution_context: None,
                    },
                ),
                CreateEventParams {
                    run_id: Some(id.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn exact_native_event_fault_preserves_before_and_after_commit_boundaries() {
        for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
            for owned in [false, true] {
                let native = Arc::new(crate::MemoryStore::new());
                let chaos = ChaosStore::new(native.clone(), usize::MAX, mode);
                create(&chaos, "target").await;
                create(&chaos, "other").await;
                let lease = native
                    .claim_run("target", "owner", Utc::now(), 60_000)
                    .await
                    .unwrap()
                    .unwrap();
                let owner = ExecutionOwner { lease, step: None };
                chaos.arm_event_failure("target", EventType::RunCancelled, 1);
                let cancelled = || {
                    CreateEvent::new(
                        None,
                        EventData::RunCancelled {
                            cancel_reason: None,
                        },
                    )
                };
                chaos
                    .create_event(Some("other"), cancelled(), CreateEventParams::default())
                    .await
                    .unwrap();
                chaos
                    .create_event(
                        Some("target"),
                        CreateEvent::new(None, EventData::RunStarted {}),
                        CreateEventParams::default(),
                    )
                    .await
                    .unwrap();
                let result = if owned {
                    chaos
                        .create_event_owned(
                            "target",
                            cancelled(),
                            CreateEventParams::default(),
                            &owner,
                        )
                        .await
                } else {
                    chaos
                        .create_event(Some("target"), cancelled(), CreateEventParams::default())
                        .await
                };
                assert!(matches!(result, Err(WorldError::Storage(_))));
                assert_eq!(
                    native.get_run("target").await.unwrap().is_terminal(),
                    mode == ChaosMode::AfterCommit
                );
                assert_eq!(chaos.failures(), 1);
                if mode == ChaosMode::BeforeCommit {
                    chaos
                        .create_event(Some("target"), cancelled(), CreateEventParams::default())
                        .await
                        .unwrap();
                }
                assert_eq!(
                    native
                        .list_events("target", 0, 100)
                        .await
                        .unwrap()
                        .iter()
                        .filter(|event| event.event_type() == EventType::RunCancelled)
                        .count(),
                    1
                );
                assert_eq!(chaos.failures(), 1);
            }
        }
    }
}
