//! Executes one run: replays its log into the body, then drives the body live, journaling every
//! effect and delivering results in log order.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use futures::task::{ArcWake, waker};
use parking_lot::Mutex;
use tokio::sync::{broadcast, watch};
use tokio::task::{AbortHandle, JoinSet};

use crate::ctx::{Op, RunState, StepCtx, WorkflowCtx};
use crate::engine::Engine;
use crate::error::{StepError, StructuredError, WorkflowError, WorldError};
use crate::model::*;

#[cfg(test)]
#[path = "callback_hook_replay_tests.rs"]
mod callback_hook_replay_tests;
use crate::store::{
    ExecutionOwner, RunLease, SharedStore, StepAttempt, StoreNotice, compact_replay_event,
};

/// All executor-origin journal mutations retain the acquisition that started this executor.
/// External control/delivery APIs deliberately do not use this handle.
struct OwnedEvents {
    store: SharedStore,
    owner: ExecutionOwner,
}

impl OwnedEvents {
    fn new(engine: &Engine, lease: &RunLease) -> Self {
        Self {
            store: engine.store().clone(),
            owner: ExecutionOwner {
                lease: lease.clone(),
                step: None,
            },
        }
    }

    fn for_step(&self, step_id: &str, attempt: u32) -> Self {
        Self {
            store: self.store.clone(),
            owner: ExecutionOwner {
                lease: self.owner.lease.clone(),
                step: Some(StepAttempt {
                    step_id: step_id.into(),
                    attempt,
                }),
            },
        }
    }

    async fn create_event(
        &self,
        run_id: Option<&str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> Result<EventResult, WorldError> {
        if run_id != Some(self.owner.lease.run_id.as_str()) {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        self.store
            .create_event_owned(&self.owner.lease.run_id, request, params, &self.owner)
            .await
    }
}

impl std::ops::Deref for OwnedEvents {
    type Target = SharedStore;
    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

enum StepTaskResult {
    Done(String),
    OwnershipLost,
    StoreFailed(WorldError),
}

async fn step_append_failure(
    error: WorldError,
    run_id: &str,
    step_id: String,
    attempt: u32,
    event_kind: &'static str,
    retry_delay: Duration,
) -> StepTaskResult {
    match error {
        WorldError::ExecutionOwnershipLost => StepTaskResult::OwnershipLost,
        WorldError::ExecutionFencingUnsupported => StepTaskResult::StoreFailed(error),
        error => {
            tracing::error!(
                run_id = %run_id,
                step_id = %step_id,
                attempt,
                event_kind,
                error = %error,
                "step append failed; delaying before retry"
            );
            if !retry_delay.is_zero() {
                tokio::time::sleep(retry_delay).await;
            }
            StepTaskResult::Done(step_id)
        }
    }
}

/// Why an execution attempt returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionOutcome {
    /// The run reached a terminal state during this attempt (or already was terminal).
    Terminal(RunStatus),
    /// The body is waiting on external events; the lease was released with `wake_at`.
    Parked { wake_at: Option<DateTime<Utc>> },
    /// Another worker took the run.
    LeaseLost,
}

struct FlagWaker {
    woken: AtomicBool,
}

impl ArcWake for FlagWaker {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.woken.store(true, Ordering::SeqCst);
    }
}

type Body = BoxFuture<'static, Result<JsonValue, WorkflowError>>;

/// Executes `lease.run_id` until it parks, completes, or the lease is lost.
pub async fn execute_run(
    engine: Arc<Engine>,
    lease: RunLease,
) -> Result<ExecutionOutcome, WorldError> {
    ownership_outcome(execute_run_inner(engine, lease, None).await)
}

/// [`execute_run`], but cooperative: at the next natural step boundary (a durable wait, not the
/// middle of a body poll or an in-flight step attempt) after `stop` turns true, the run releases
/// its lease with an immediate wake and returns [`ExecutionOutcome::Parked`] instead of
/// continuing. Used by [`crate::worker::Worker`] so a shutdown finishes the run's current step
/// boundary and hands it back to the store (for another worker, or this one after restart)
/// rather than aborting it mid-flight.
pub(crate) async fn execute_run_with_stop(
    engine: Arc<Engine>,
    lease: RunLease,
    stop: watch::Receiver<bool>,
) -> Result<ExecutionOutcome, WorldError> {
    ownership_outcome(execute_run_inner(engine, lease, Some(stop)).await)
}

fn ownership_outcome(
    result: Result<ExecutionOutcome, WorldError>,
) -> Result<ExecutionOutcome, WorldError> {
    match result {
        Err(WorldError::ExecutionOwnershipLost) => Ok(ExecutionOutcome::LeaseLost),
        other => other,
    }
}

async fn execute_run_inner(
    engine: Arc<Engine>,
    lease: RunLease,
    stop: Option<watch::Receiver<bool>>,
) -> Result<ExecutionOutcome, WorldError> {
    let store = OwnedEvents::new(&engine, &lease);
    let run_id = lease.run_id.clone();
    let run = store.get_run(&run_id).await?;
    if run.is_terminal() {
        store
            .release_lease(
                &run_id,
                &lease.worker_id,
                &lease.generation,
                None,
                run.event_count,
            )
            .await?;
        return Ok(ExecutionOutcome::Terminal(run.status));
    }

    let Some(workflow) = engine.registry().get(&run.workflow_name) else {
        let error = WorkflowError::NotRegistered(run.workflow_name.clone());
        fail_run(&engine, &lease, &error).await?;
        store
            .release_lease(&run_id, &lease.worker_id, &lease.generation, None, u64::MAX)
            .await?;
        return Ok(ExecutionOutcome::Terminal(RunStatus::Failed));
    };

    // Native Session recovery selects one cursor and a bounded event suffix. A workflow that
    // does not understand this cursor must never fall back to replaying the original input.
    let saved_cursor = if store.supports_session_cursor() {
        store.load_session_cursor(&run_id).await?
    } else {
        None
    };
    if saved_cursor.is_some() && !workflow.supports_session_continuations() {
        return Err(WorldError::InvalidRequest(
            "This worker cannot resume this Session format.".into(),
        ));
    }
    let mut saved_continuation = None;
    let mut prepared_resume = None;
    let mut event_floor = 0;
    if let Some(cursor) = &saved_cursor {
        let continuation: crate::session_continuation::ExecutionContinuation =
            serde_json::from_value(
                store
                    .get_journal_value(&run_id, &cursor.continuation)
                    .await?,
            )
            .map_err(|error| WorldError::Storage(error.to_string()))?;
        continuation.validate(&run_id, &run.workflow_name, run.event_count)?;
        event_floor = continuation.after_event;
        prepared_resume = Some(
            workflow
                .prepare_session_resume(
                    engine.clone(),
                    run_id.clone(),
                    crate::SessionResume {
                        state: cursor.state.clone(),
                        application: continuation.application.clone(),
                    },
                )
                .await?,
        );
        saved_continuation = Some(continuation);
    }

    let mut events = Vec::new();
    loop {
        let after = events
            .last()
            .map_or(event_floor, |event: &Event| event.slot);
        let page = store.list_replay_events(&run_id, after, 500).await?;
        if page.is_empty() {
            break;
        }
        events.extend(page);
    }
    if run.status == RunStatus::Pending {
        let result = store
            .create_event(
                Some(&run_id),
                CreateEvent::new(None, EventData::RunStarted {}),
                CreateEventParams {
                    event_count: Some(events.last().map(|event| event.slot).unwrap_or(event_floor)),
                    ..Default::default()
                },
            )
            .await?;
        merge_event(&mut events, result.event);
        for skipped in result.skipped {
            merge_event(&mut events, skipped);
        }
    }
    let started_at = run
        .started_at
        .or_else(|| {
            events
                .iter()
                .find(|e| e.event_type() == EventType::RunStarted)
                .map(|e| e.created_at)
        })
        .unwrap_or(run.created_at);

    let recorded_hook_tokens = match recorded_hook_tokens(&run_id, &events) {
        Ok(tokens) => tokens,
        Err(error) => {
            fail_run(&engine, &lease, &error).await?;
            store
                .release_lease(&run_id, &lease.worker_id, &lease.generation, None, u64::MAX)
                .await?;
            return Ok(ExecutionOutcome::Terminal(RunStatus::Failed));
        }
    };
    let mut initial_ops = indexmap::IndexMap::new();
    let initial_id = crate::ids::start_hook_id(&run_id);
    if let Some(event) = events.iter().find(|event| {
        saved_continuation.is_none() && event.correlation_id.as_deref() == Some(&initial_id)
    }) {
        if let EventData::HookCreated {
            token,
            purpose: Some(purpose),
            metadata,
            is_system,
            is_webhook,
            token_retention_until,
        } = &event.data
        {
            if event.slot != 2
                || event.run_id != run_id
                || token.is_empty()
                || *is_webhook
                || *is_system != (*purpose == HookPurpose::SessionInbox)
            {
                fail_run(
                    &engine,
                    &lease,
                    &WorkflowError::ReplayDivergence("Invalid initial hook identity.".into()),
                )
                .await?;
                store
                    .release_lease(&run_id, &lease.worker_id, &lease.generation, None, u64::MAX)
                    .await?;
                return Ok(ExecutionOutcome::Terminal(RunStatus::Failed));
            }
            initial_ops.insert(
                initial_id,
                Op::Hook(crate::ctx::HookOp {
                    token: token.clone(),
                    metadata: metadata.clone(),
                    purpose: Some(*purpose),
                    is_system: *is_system,
                    is_webhook: *is_webhook,
                    retention_until: *token_retention_until,
                    created: false,
                    materializing: false,
                    registration: None,
                    payloads: std::collections::VecDeque::new(),
                    dispose_requested: false,
                    disposed_in_log: false,
                    disposing: false,
                    waker: None,
                }),
            );
        } else {
            fail_run(
                &engine,
                &lease,
                &WorkflowError::ReplayDivergence(
                    "Initial hook has no typed creation event.".into(),
                ),
            )
            .await?;
            store
                .release_lease(&run_id, &lease.worker_id, &lease.generation, None, u64::MAX)
                .await?;
            return Ok(ExecutionOutcome::Terminal(RunStatus::Failed));
        }
    }
    let state = Arc::new(Mutex::new(RunState {
        run_id: run_id.clone(),
        workflow_name: run.workflow_name.clone(),
        deployment_id: run.deployment_id.clone(),
        started_at,
        mint: 0,
        ops: initial_ops,
        recorded_hook_tokens,
        recorded_operations: recorded_operations(&run_id, &events),
        clock: run.created_at,
        cancelled: false,
        random_counter: 0,
        body_waker: None,
        session_continuation: (workflow.supports_session_continuations()
            && store.supports_session_cursor())
        .then(|| crate::session_continuation::ContinuationRuntime {
            revision: saved_cursor.as_ref().map_or(0, |cursor| cursor.revision),
            resume: prepared_resume,
            checkpoint: None,
            reads: Default::default(),
            current: saved_cursor.as_ref().zip(saved_continuation.as_ref()).map(
                |(cursor, continuation)| crate::SessionResume {
                    state: cursor.state.clone(),
                    application: continuation.application.clone(),
                },
            ),
        }),
    }));
    if let Some(saved) = saved_continuation {
        saved.restore(&mut state.lock());
    }
    let ctx = WorkflowCtx {
        state: Arc::clone(&state),
        engine: Arc::clone(&engine),
    };
    let flag = Arc::new(FlagWaker {
        woken: AtomicBool::new(true),
    });
    let body_waker = waker(Arc::clone(&flag));
    state.lock().body_waker = Some(body_waker.clone());
    let mut body: Body = workflow.run(ctx.clone(), run.input.clone());

    let mut executor = Executor {
        engine: Arc::clone(&engine),
        lease,
        state,
        events,
        next_slot: 0,
        event_floor,
        step_tasks: JoinSet::new(),
        step_aborts: HashMap::new(),
        notices: store.subscribe(),
        flag,
        body_waker,
        idle_since: None,
        stop,
    };
    let outcome = executor.drive(&mut body).await;
    // Abort in-flight step tasks on every exit path; at-least-once semantics cover a lost attempt.
    executor.step_tasks.abort_all();
    // Aborting schedules cancellation; joining also waits for callback futures to be dropped.
    // A stopped worker must finish that cleanup before its shutdown handle resolves.
    while executor.step_tasks.join_next().await.is_some() {}
    // Step bodies may capture the workflow context (native Session usage/publication does).
    // The operation registry must not keep those closures after this owner has stopped: that
    // would form state -> body -> context -> state and retain the interrupted history forever.
    executor.state.lock().ops.clear();
    outcome
}

fn merge_event(events: &mut Vec<Event>, mut event: Event) {
    compact_replay_event(&mut event);
    if events.iter().any(|e| e.slot == event.slot) {
        return;
    }
    events.push(event);
    events.sort_by_key(|e| e.slot);
}

fn recorded_hook_tokens(
    run_id: &str,
    events: &[Event],
) -> Result<HashMap<String, String>, WorkflowError> {
    let mut tokens = HashMap::new();
    for event in events {
        let token = match &event.data {
            EventData::HookCreated { token, .. } | EventData::HookConflict { token, .. } => token,
            _ => continue,
        };
        let Some(id) = event.correlation_id.as_ref().filter(|id| !id.is_empty()) else {
            return Err(WorkflowError::ReplayDivergence(
                "A recorded hook has no operation identity.".into(),
            ));
        };
        if event.run_id != run_id || token.is_empty() {
            return Err(WorkflowError::ReplayDivergence(
                "A recorded hook does not belong to the current run.".into(),
            ));
        }
        if let Some(previous) = tokens.insert(id.clone(), token.clone())
            && previous != *token
        {
            return Err(WorkflowError::ReplayDivergence(
                "Conflicting capabilities were recorded for one hook operation.".into(),
            ));
        }
    }
    Ok(tokens)
}

/// The operations a body registered in `events`, by the position it registered them at.
fn recorded_operations(run_id: &str, events: &[Event]) -> BTreeMap<u64, Option<String>> {
    events
        .iter()
        .filter_map(|event| {
            let step = match &event.data {
                EventData::StepCreated { step_name, .. } => Some(step_name.clone()),
                EventData::HookCreated { .. }
                | EventData::HookConflict { .. }
                | EventData::WaitCreated { .. }
                | EventData::AttrSet {
                    writer: AttributeWriter::Workflow,
                    ..
                } => None,
                _ => return None,
            };
            let position = crate::ctx::operation_position(run_id, event.correlation_id.as_ref()?)?;
            Some((position, step))
        })
        .collect()
}

async fn fail_run(
    engine: &Engine,
    lease: &RunLease,
    error: &WorkflowError,
) -> Result<(), WorldError> {
    if crate::error::is_execution_ownership_lost(error) {
        return Err(WorldError::ExecutionOwnershipLost);
    }
    let run_id = lease.run_id.as_str();
    let structured = error.to_structured();
    let error_code = structured.code.clone();
    match OwnedEvents::new(engine, lease)
        .create_event(
            Some(run_id),
            CreateEvent::new(
                None,
                EventData::RunFailed {
                    error: structured,
                    error_code,
                },
            ),
            CreateEventParams::default(),
        )
        .await
    {
        Ok(result) => engine.purge_terminal_payloads(&result.run).await,
        Err(WorldError::EntityConflict(_)) => Ok(()),
        Err(error) => Err(error),
    }
}

struct Executor {
    engine: Arc<Engine>,
    lease: RunLease,
    state: Arc<Mutex<RunState>>,
    events: Vec<Event>,
    /// Index into `events` of the next event to deliver.
    next_slot: usize,
    /// Events at or below this committed continuation are not execution input.
    event_floor: u64,
    /// Running step attempts; each task resolves to its step's correlation id.
    step_tasks: JoinSet<StepTaskResult>,
    step_aborts: HashMap<String, AbortHandle>,
    notices: broadcast::Receiver<StoreNotice>,
    flag: Arc<FlagWaker>,
    body_waker: std::task::Waker,
    idle_since: Option<tokio::time::Instant>,
    /// Set by [`crate::worker::Worker`] on a cooperative shutdown; `true` tells `drive` to
    /// release the lease and return at the next natural yield point instead of continuing.
    stop: Option<watch::Receiver<bool>>,
}

/// Resolves once `stop` is (or becomes) `true`; never resolves when there is no stop signal, so
/// it is safe to use unconditionally as a `tokio::select!` branch.
async fn stop_signal(stop: &mut Option<watch::Receiver<bool>>) {
    match stop {
        Some(rx) => {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    return std::future::pending().await;
                }
            }
        }
        None => std::future::pending().await,
    }
}

enum BodyProgress {
    Pending,
    Done(Result<JsonValue, WorkflowError>),
}

impl Executor {
    fn last_seen_event(&self) -> u64 {
        self.events
            .last()
            .map_or(self.event_floor, |event| event.slot)
    }

    async fn commit_session_continuation(&mut self) -> Result<bool, WorldError> {
        // A concurrent inbox classifier may still own an operation. Let its event and result
        // reach the body first; the writer captures shared inbox/turn state only after that.
        {
            let state = self.state.lock();
            if state
                .session_continuation
                .as_ref()
                .is_some_and(|runtime| runtime.checkpoint.is_some())
                && state.ops.values().any(|op| match op {
                    Op::Step(step) => step.body.is_some() || step.outcome.is_some(),
                    Op::Hook(hook) => {
                        (!hook.created && !hook.dispose_requested)
                            || (hook.dispose_requested
                                && !hook.disposed_in_log
                                && !matches!(hook.registration, Some(Some(_))))
                    }
                    Op::Attr(attr) => !attr.created,
                    Op::Wait(_) => false,
                })
            {
                return Ok(false);
            }
        }
        let request = self
            .state
            .lock()
            .session_continuation
            .as_mut()
            .and_then(|runtime| runtime.checkpoint.take());
        let Some(request) = request else {
            return Ok(false);
        };
        if self
            .state
            .lock()
            .session_continuation
            .as_ref()
            .is_some_and(|runtime| runtime.revision == 0)
            && self.next_slot < self.events.len()
        {
            // A schema-1 run must first consume its existing execution evidence. Importing
            // before that point would change the input contract of an already-admitted step.
            let _ = request.reply.send(Ok(()));
            return Ok(true);
        }
        let after_event = self
            .next_slot
            .checked_sub(1)
            .and_then(|index| self.events.get(index))
            .map_or(self.event_floor, |event| event.slot);
        let owner = ExecutionOwner {
            lease: self.lease.clone(),
            step: None,
        };
        let store = self.engine.store();
        let Some(writer) = request.write.upgrade() else {
            return Ok(true);
        };
        let write = writer.lock().take().ok_or_else(|| {
            WorldError::Storage("Session boundary writer was already consumed".into())
        })?;
        let draft = write(store.clone(), owner.clone()).await?;
        let current = crate::SessionResume {
            state: draft.state.clone(),
            application: draft.application.clone(),
        };
        let (continuation, revision) = {
            let state = self.state.lock();
            let continuation = crate::session_continuation::ExecutionContinuation::capture(
                &state,
                after_event,
                draft.application,
            )?;
            (
                continuation,
                state
                    .session_continuation
                    .as_ref()
                    .expect("native Session boundary")
                    .revision,
            )
        };
        let reference = store
            .put_journal_value_owned(
                self.run_id(),
                serde_json::to_value(&continuation)
                    .map_err(|error| WorldError::Storage(error.to_string()))?,
                &owner,
            )
            .await?;
        let receipt = store
            .commit_session_cursor_owned(
                self.run_id(),
                crate::SessionCursorCommit {
                    key: format!("continuation:{}", revision + 1),
                    expected_revision: revision,
                    state: draft.state,
                    continuation: reference,
                    effects: draft.effects,
                },
                &owner,
            )
            .await?;
        {
            let mut state = self.state.lock();
            state
                .session_continuation
                .as_mut()
                .expect("native Session boundary")
                .revision = receipt.cursor.revision;
            state
                .session_continuation
                .as_mut()
                .expect("native Session boundary")
                .current = Some(current);
            state.recorded_hook_tokens =
                recorded_hook_tokens(self.run_id(), &self.events[self.next_slot..])
                    .map_err(|error| WorldError::Storage(error.to_string()))?;
            crate::session_continuation::ExecutionContinuation::retain_active(&mut state);
        }
        self.events.drain(..self.next_slot);
        self.next_slot = 0;
        self.event_floor = after_event;
        let _ = request.reply.send(Ok(()));
        Ok(true)
    }

    async fn read_session_state(&mut self) -> Result<bool, WorldError> {
        let request = self
            .state
            .lock()
            .session_continuation
            .as_mut()
            .and_then(|runtime| runtime.reads.pop_front());
        let Some(request) = request else {
            return Ok(false);
        };
        if let Some(reader) = request.read.upgrade() {
            let read = reader.lock().take().ok_or_else(|| {
                WorldError::Storage("Session state reader was already consumed".into())
            })?;
            let value = read(self.engine.store().clone(), self.run_id().to_owned()).await;
            let _ = request.reply.send(value);
        }
        Ok(true)
    }

    fn run_id(&self) -> &str {
        &self.lease.run_id
    }

    fn poll_to_quiescence(&mut self, body: &mut Body) -> BodyProgress {
        loop {
            if !self.flag.woken.swap(false, Ordering::SeqCst) {
                return BodyProgress::Pending;
            }
            let mut cx = Context::from_waker(&self.body_waker);
            let poll = {
                let _mark = crate::body_guard::BodyPollMark::enter();
                body.as_mut().poll(&mut cx)
            };
            match poll {
                Poll::Ready(result) => return BodyProgress::Done(result),
                Poll::Pending => continue,
            }
        }
    }

    async fn drive(&mut self, body: &mut Body) -> Result<ExecutionOutcome, WorldError> {
        let store = OwnedEvents::new(&self.engine, &self.lease);
        let lease_ms = self.engine.config().lease_ms;
        let mut lease_tick =
            tokio::time::interval(Duration::from_millis((lease_ms / 3).max(50) as u64));
        lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        lease_tick.tick().await;

        loop {
            // 1. Let the body register every op it can before we look at the log.
            match self.poll_to_quiescence(body) {
                BodyProgress::Done(result) => return self.finish(result).await,
                BodyProgress::Pending => {}
            }

            // A continuation names the position at the body's current boundary, before any
            // later inbox event is delivered. Writes can await without polling the body.
            if self.read_session_state().await? || self.commit_session_continuation().await? {
                continue;
            }

            // 2. Deliver the next journal event, one at a time.
            if self.next_slot < self.events.len() {
                let mut event = self.events[self.next_slot].clone();
                if matches!(event.data, EventData::StepCompleted { .. }) {
                    let actual = self
                        .engine
                        .store()
                        .list_events(self.run_id(), event.slot.saturating_sub(1), 1)
                        .await?
                        .pop()
                        .filter(|actual| {
                            actual.event_id == event.event_id && actual.slot == event.slot
                        })
                        .ok_or_else(|| {
                            WorldError::Storage("Replay step result is missing".into())
                        })?;
                    event = actual;
                }
                self.next_slot += 1;
                match self.deliver(&event) {
                    Ok(Delivery::Continue) => continue,
                    Ok(Delivery::Cancelled) => {
                        self.state.lock().cancelled = true;
                        return Ok(ExecutionOutcome::Terminal(RunStatus::Cancelled));
                    }
                    Ok(Delivery::AlreadyTerminal(status)) => {
                        return Ok(ExecutionOutcome::Terminal(status));
                    }
                    Err(error) => {
                        fail_run(&self.engine, &self.lease, &error).await?;
                        return Ok(ExecutionOutcome::Terminal(RunStatus::Failed));
                    }
                }
            }

            // 3. Log exhausted: materialize new ops, then wait for something to happen.
            let materialized = self.materialize().await?;
            if materialized {
                continue;
            }
            if self.fire_due_timers().await? {
                continue;
            }
            if self.sync_events().await? {
                continue;
            }

            let (has_steps, has_timers, next_timer, has_pending) = self.pending_summary();
            if !has_pending {
                let error = WorkflowError::ReplayDivergence(
                    "Workflow body suspended without a pending durable operation.".into(),
                );
                fail_run(&self.engine, &self.lease, &error).await?;
                return Ok(ExecutionOutcome::Terminal(RunStatus::Failed));
            }

            // Park when nothing local is running and the grace period elapsed.
            if !has_steps {
                let park_after = self.engine.config().park_after;
                let now = tokio::time::Instant::now();
                let idle_since = *self.idle_since.get_or_insert(now);
                if now.duration_since(idle_since) >= park_after || self.engine.capacity_pressure() {
                    let wake_at = if has_timers { next_timer } else { None };
                    let seen = self.last_seen_event();
                    store
                        .release_lease(
                            self.run_id(),
                            &self.lease.worker_id,
                            &self.lease.generation,
                            wake_at,
                            seen,
                        )
                        .await?;
                    return Ok(ExecutionOutcome::Parked { wake_at });
                }
            } else {
                self.idle_since = None;
            }

            let timer_delay = next_timer.map(|at| {
                let now = self.engine.clock().now();
                let millis = (at - now).num_milliseconds().max(0) as u64;
                Duration::from_millis(millis.min(250))
            });
            let park_delay = if !has_steps {
                Some(Duration::from_millis(50))
            } else {
                None
            };
            let sleep_for = [timer_delay, park_delay]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or(Duration::from_secs(3600));

            tokio::select! {
                () = stop_signal(&mut self.stop) => {
                    // Cooperative shutdown: this is a natural yield point (a durable wait, not
                    // mid-body-poll or mid-step), so release the lease with an immediate wake and
                    // hand the run back to the store instead of continuing. In-flight step tasks
                    // are aborted like every other exit path (at-least-once; see `execute_run`).
                    let now = self.engine.clock().now();
                    let seen = self.last_seen_event();
                    store
                        .release_lease(self.run_id(), &self.lease.worker_id, &self.lease.generation, Some(now), seen)
                        .await?;
                    return Ok(ExecutionOutcome::Parked { wake_at: Some(now) });
                }
                notice = self.notices.recv() => {
                    match notice {
                        Ok(StoreNotice::RunEvent { run_id, .. }) if run_id == self.lease.run_id => {
                            self.sync_events().await?;
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => { self.sync_events().await?; }
                        Err(broadcast::error::RecvError::Closed) => return Ok(ExecutionOutcome::LeaseLost),
                    }
                }
                _ = tokio::time::sleep(sleep_for) => {
                    self.fire_due_timers().await?;
                    self.sync_events().await?;
                }
                _ = lease_tick.tick() => {
                    let now = self.engine.clock().now();
                    if !store.renew_lease(self.run_id(), &self.lease.worker_id, &self.lease.generation, now, lease_ms).await? {
                        return Ok(ExecutionOutcome::LeaseLost);
                    }
                }
                Some(joined) = self.step_tasks.join_next(), if !self.step_tasks.is_empty() => {
                    // A step attempt ended. If its outcome is not in the log (a lost write or a
                    // panic), the attempt is treated as crashed and the step runs again.
                    self.sync_events().await?;
                    match joined {
                        Ok(outcome) => match outcome {
                            StepTaskResult::OwnershipLost => return Err(WorldError::ExecutionOwnershipLost),
                            StepTaskResult::StoreFailed(error) => return Err(error),
                            StepTaskResult::Done(correlation) => {
                                self.step_aborts.remove(&correlation);
                                self.respawn_if_unsettled(&correlation);
                            }
                        },
                        Err(join_error) => {
                            if join_error.is_panic() {
                                tracing::error!(
                                    run_id = %self.run_id(),
                                    error = %join_error,
                                    "step task panicked; respawning unsettled steps"
                                );
                            } else {
                                tracing::warn!(
                                    run_id = %self.run_id(),
                                    error = %join_error,
                                    "step task ended with join error; respawning unsettled steps"
                                );
                            }
                            let ended = join_error.id();
                            self.step_aborts.retain(|_, abort| abort.id() != ended);
                            let unsettled: Vec<String> = self.unsettled_running_steps();
                            for correlation in unsettled {
                                self.respawn_if_unsettled(&correlation);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Steps marked running whose task is gone.
    fn unsettled_running_steps(&self) -> Vec<String> {
        let state = self.state.lock();
        state
            .ops
            .iter()
            .filter_map(|(id, op)| match op {
                Op::Step(step)
                    if step.running
                        && step.outcome.is_none()
                        && !self.step_aborts.contains_key(id) =>
                {
                    Some(id.clone())
                }
                _ => None,
            })
            .collect()
    }

    /// Restarts a step whose task ended without a terminal event in the log.
    fn respawn_if_unsettled(&mut self, correlation: &str) {
        let terminal_in_log = self.events.iter().any(|e| {
            e.correlation_id.as_deref() == Some(correlation)
                && matches!(
                    e.event_type(),
                    EventType::StepCompleted | EventType::StepFailed
                )
        });
        if terminal_in_log {
            return;
        }
        let mut state = self.state.lock();
        let workflow_name = state.workflow_name.clone();
        let Some(Op::Step(step)) = state.ops.get_mut(correlation) else {
            return;
        };
        if step.outcome.is_some() {
            return;
        }
        let Some(body) = step.body.clone() else {
            return;
        };
        step.running = true;
        let abort = spawn_step(
            &mut self.step_tasks,
            Arc::clone(&self.engine),
            self.lease.clone(),
            correlation.to_string(),
            step.name.clone(),
            step.input.clone(),
            step.options.clone(),
            workflow_name,
            body,
        );
        self.step_aborts.insert(correlation.to_string(), abort);
    }

    /// `(steps running, timers pending, earliest timer, anything pending)`.
    fn pending_summary(&self) -> (bool, bool, Option<DateTime<Utc>>, bool) {
        let state = self.state.lock();
        let mut has_steps = false;
        let mut next_timer: Option<DateTime<Utc>> = None;
        let mut has_pending = false;
        for op in state.ops.values() {
            match op {
                Op::Step(step) => {
                    if step.outcome.is_none() {
                        has_pending = true;
                        if step.running || !step.created {
                            has_steps = true;
                        }
                    }
                }
                Op::Hook(hook) => {
                    // A hook whose registration lost a token conflict owns nothing, so disposing
                    // it settles it without a `hook_disposed` event.
                    let conflicted = matches!(hook.registration, Some(Some(_)));
                    if !hook.disposed_in_log
                        && !(hook.dispose_requested && (!hook.created || conflicted))
                    {
                        has_pending = true;
                    }
                }
                Op::Wait(wait) => {
                    if !wait.completed {
                        has_pending = true;
                        next_timer =
                            Some(next_timer.map_or(wait.resume_at, |t| t.min(wait.resume_at)));
                    }
                }
                Op::Attr(attr) => {
                    if !attr.created {
                        has_pending = true;
                    }
                }
            }
        }
        (
            has_steps || !self.step_aborts.is_empty(),
            next_timer.is_some(),
            next_timer,
            has_pending,
        )
    }

    /// Pulls events appended by others (or by our step tasks). Returns whether anything is new.
    async fn sync_events(&mut self) -> Result<bool, WorldError> {
        let after = self.last_seen_event();
        let fresh = self
            .engine
            .store()
            .list_replay_events(self.run_id(), after, 500)
            .await?;
        let mut added = false;
        for event in fresh {
            let before = self.events.len();
            merge_event(&mut self.events, event);
            added |= self.events.len() != before;
        }
        Ok(added)
    }

    /// Appends creation events for ops the body registered since the last materialization.
    async fn materialize(&mut self) -> Result<bool, WorldError> {
        let run_id = self.lease.run_id.clone();
        let store = OwnedEvents::new(&self.engine, &self.lease);
        let mut work = Vec::new();
        {
            let mut state = self.state.lock();
            for (id, op) in state.ops.iter_mut() {
                match op {
                    Op::Step(step) if !step.created && !step.materializing => {
                        step.materializing = true;
                        work.push((
                            id.clone(),
                            EventData::StepCreated {
                                step_name: step.name.clone(),
                                input: step.input.clone(),
                            },
                        ));
                    }
                    Op::Hook(hook)
                        if !hook.created && !hook.materializing && !hook.dispose_requested =>
                    {
                        hook.materializing = true;
                        work.push((
                            id.clone(),
                            EventData::HookCreated {
                                token: hook.token.clone(),
                                purpose: hook.purpose,
                                token_retention_until: hook.retention_until,
                                metadata: hook.metadata.clone(),
                                is_webhook: hook.is_webhook,
                                is_system: hook.is_system,
                            },
                        ));
                    }
                    Op::Hook(hook)
                        if hook.created
                            && hook.dispose_requested
                            && !hook.disposed_in_log
                            && !hook.disposing
                            && !matches!(hook.registration, Some(Some(_))) =>
                    {
                        hook.disposing = true;
                        work.push((
                            id.clone(),
                            EventData::HookDisposed {
                                token: Some(hook.token.clone()),
                            },
                        ));
                    }
                    Op::Wait(wait) if !wait.created && !wait.materializing => {
                        wait.materializing = true;
                        work.push((
                            id.clone(),
                            EventData::WaitCreated {
                                resume_at: wait.resume_at,
                            },
                        ));
                    }
                    Op::Attr(attr) if !attr.created && !attr.materializing => {
                        attr.materializing = true;
                        work.push((
                            id.clone(),
                            EventData::AttrSet {
                                changes: attr.changes.clone(),
                                writer: AttributeWriter::Workflow,
                                allow_reserved_attributes: attr.allow_reserved,
                            },
                        ));
                    }
                    _ => {}
                }
            }
        }
        if work.is_empty() {
            return Ok(false);
        }
        for (correlation, data) in work {
            let event_count = Some(self.last_seen_event());
            let result = store
                .create_event(
                    Some(&run_id),
                    CreateEvent::new(Some(&correlation), data),
                    CreateEventParams {
                        event_count,
                        run_id: None,
                        start_hook: None,
                    },
                )
                .await;
            match result {
                Ok(result) => {
                    for skipped in result.skipped {
                        merge_event(&mut self.events, skipped);
                    }
                    merge_event(&mut self.events, result.event);
                }
                Err(WorldError::EntityConflict(message))
                | Err(WorldError::InvalidRequest(message)) => {
                    let error = WorkflowError::failed(message);
                    fail_run(&self.engine, &self.lease, &error).await?;
                    return Ok(true);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(true)
    }

    /// Appends `wait_completed` for every created wait whose deadline passed. Returns whether
    /// anything was appended.
    async fn fire_due_timers(&mut self) -> Result<bool, WorldError> {
        let now = self.engine.clock().now();
        let mut fired = false;
        let due: Vec<(String, DateTime<Utc>)> = {
            let state = self.state.lock();
            state
                .ops
                .iter()
                .filter_map(|(id, op)| match op {
                    Op::Wait(wait) if wait.created && !wait.completed && wait.resume_at <= now => {
                        Some((id.clone(), wait.resume_at))
                    }
                    _ => None,
                })
                .collect()
        };
        for (id, resume_at) in due {
            let already = self.events.iter().any(|e| {
                e.correlation_id.as_deref() == Some(&id)
                    && e.event_type() == EventType::WaitCompleted
            });
            if already {
                continue;
            }
            // Like `materialize`, name the last slot this executor has read so an event another
            // writer appended meanwhile (a hook delivery while the timer came due) comes back as
            // skipped. Without it, this event's later slot becomes the next read's start and
            // that delivery is never seen: a person's answer was lost this way.
            let event_count = Some(self.last_seen_event());
            match OwnedEvents::new(&self.engine, &self.lease)
                .create_event(
                    Some(self.run_id()),
                    CreateEvent::new(
                        Some(&id),
                        EventData::WaitCompleted {
                            resume_at: Some(resume_at),
                        },
                    ),
                    CreateEventParams {
                        event_count,
                        run_id: None,
                        start_hook: None,
                    },
                )
                .await
            {
                Ok(result) => {
                    for skipped in result.skipped {
                        merge_event(&mut self.events, skipped);
                    }
                    merge_event(&mut self.events, result.event);
                    fired = true;
                }
                Err(WorldError::EntityConflict(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(fired)
    }

    /// Delivers one journal event to the body's ops.
    fn deliver(&mut self, event: &Event) -> Result<Delivery, WorkflowError> {
        let mut state = self.state.lock();
        if event.created_at > state.clock {
            state.clock = event.created_at;
        }
        let Some(correlation) = &event.correlation_id else {
            return Ok(match &event.data {
                EventData::RunCancelled { .. } => Delivery::Cancelled,
                EventData::RunCompleted { .. } => Delivery::AlreadyTerminal(RunStatus::Completed),
                EventData::RunFailed { .. } => Delivery::AlreadyTerminal(RunStatus::Failed),
                _ => Delivery::Continue,
            });
        };
        let workflow_name = state.workflow_name.clone();
        let Some(op) = state.ops.get_mut(correlation) else {
            // Attribute writes performed from a step have no workflow-body call to consume them.
            if let EventData::AttrSet {
                writer: AttributeWriter::Step { .. },
                ..
            } = &event.data
            {
                return Ok(Delivery::Continue);
            }
            return Err(WorkflowError::ReplayDivergence(format!(
                "Replay could not consume event: eventType={}, correlationId={correlation}, eventId={}",
                event.event_type().as_str(),
                event.event_id
            )));
        };
        let mut wake = None;
        match (op, &event.data) {
            (Op::Step(step), EventData::StepCreated { step_name, .. }) => {
                if step_name != &step.name {
                    return Err(WorkflowError::ReplayDivergence(format!(
                        "step event step_created for {correlation} belongs to \"{step_name}\", but the current step consumer is \"{}\"",
                        step.name
                    )));
                }
                step.created = true;
                step.materializing = false;
                if let Some(body) = step.body.clone()
                    && !step.running
                    && !self.step_aborts.contains_key(correlation)
                {
                    // Live path: the step exists in the log but nobody is running it (fresh
                    // creation, or a crash mid-attempt). Start (or resume) execution.
                    step.running = true;
                    let abort = spawn_step(
                        &mut self.step_tasks,
                        Arc::clone(&self.engine),
                        self.lease.clone(),
                        correlation.clone(),
                        step.name.clone(),
                        step.input.clone(),
                        step.options.clone(),
                        workflow_name.clone(),
                        body,
                    );
                    self.step_aborts.insert(correlation.clone(), abort);
                }
            }
            (Op::Step(_), EventData::StepStarted { .. })
            | (Op::Step(_), EventData::StepRetrying { .. }) => {}
            (Op::Step(step), EventData::StepCompleted { result, .. }) => {
                step.running = false;
                step.body = None;
                step.outcome = Some(Ok(result.clone()));
                wake = step.waker.take();
                if let Some(abort) = self.step_aborts.remove(correlation) {
                    abort.abort();
                }
            }
            (Op::Step(step), EventData::StepFailed { error, .. }) => {
                step.running = false;
                step.body = None;
                step.outcome = Some(Err(WorkflowError::StepFailed {
                    step_id: correlation.clone(),
                    error: error.clone(),
                }));
                wake = step.waker.take();
                if let Some(abort) = self.step_aborts.remove(correlation) {
                    abort.abort();
                }
            }
            (
                Op::Hook(hook),
                EventData::HookCreated {
                    token,
                    purpose,
                    metadata,
                    ..
                },
            ) => {
                if token != &hook.token {
                    return Err(WorkflowError::ReplayDivergence(format!(
                        "The hook_created capability for {correlation} does not match its current consumer."
                    )));
                }
                match purpose {
                    // Historical untyped hooks never acquire authority from current code.
                    None => hook.purpose = None,
                    Some(_) if purpose != &hook.purpose => {
                        return Err(WorkflowError::ReplayDivergence(
                            "The recorded hook purpose does not match its current consumer.".into(),
                        ));
                    }
                    Some(_) => {}
                }
                // Receipt provenance comes from the committed hook, never a newer body's
                // declaration of metadata while replaying that same operation.
                hook.metadata = metadata.clone();
                hook.created = true;
                hook.materializing = false;
                hook.registration = Some(None);
                wake = hook.waker.take();
            }
            (
                Op::Hook(hook),
                EventData::HookConflict {
                    conflicting_run_id, ..
                },
            ) => {
                hook.created = true;
                hook.materializing = false;
                hook.registration = Some(Some(conflicting_run_id.clone().unwrap_or_default()));
                wake = hook.waker.take();
            }
            (Op::Hook(hook), EventData::HookReceived { payload, .. }) => {
                hook.payloads.push_back(crate::ctx::ReceivedHookPayload {
                    payload: payload.clone(),
                    event_id: event.event_id.clone(),
                    hook_metadata: hook.metadata.clone(),
                });
                wake = hook.waker.take();
            }
            (Op::Hook(hook), EventData::HookDisposed { .. }) => {
                hook.disposed_in_log = true;
                hook.disposing = false;
                hook.dispose_requested = true;
            }
            (Op::Wait(wait), EventData::WaitCreated { resume_at }) => {
                if *resume_at != wait.resume_at {
                    return Err(WorkflowError::ReplayDivergence(format!(
                        "wait_created event for {correlation} has resumeAt \"{}\", but the current wait consumer expects \"{}\"",
                        resume_at.to_rfc3339(),
                        wait.resume_at.to_rfc3339()
                    )));
                }
                wait.created = true;
                wait.materializing = false;
            }
            (Op::Wait(wait), EventData::WaitCompleted { .. }) => {
                wait.completed = true;
                wake = wait.waker.take();
            }
            (Op::Attr(attr), EventData::AttrSet { .. }) => {
                attr.created = true;
                attr.materializing = false;
                wake = attr.waker.take();
            }
            (_, data) => {
                return Err(WorkflowError::ReplayDivergence(format!(
                    "Unexpected event type {} for {correlation}",
                    data.event_type().as_str()
                )));
            }
        }
        drop(state);
        if let Some(waker) = wake {
            waker.wake();
        }
        self.flag.woken.store(true, Ordering::SeqCst);
        Ok(Delivery::Continue)
    }

    async fn finish(
        &mut self,
        result: Result<JsonValue, WorkflowError>,
    ) -> Result<ExecutionOutcome, WorldError> {
        if result
            .as_ref()
            .err()
            .is_some_and(|error| crate::error::is_execution_ownership_lost(error))
        {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        let store = OwnedEvents::new(&self.engine, &self.lease);
        let run_id = self.lease.run_id.clone();
        // Dispose still-open system hooks so they don't leak tokens for the run's lifetime.
        let system_hooks: Vec<(String, String)> = {
            let state = self.state.lock();
            state
                .ops
                .iter()
                .filter_map(|(id, op)| match op {
                    Op::Hook(hook)
                        if hook.is_system
                            && hook.created
                            && !hook.disposed_in_log
                            && !matches!(hook.registration, Some(Some(_))) =>
                    {
                        Some((id.clone(), hook.token.clone()))
                    }
                    _ => None,
                })
                .collect()
        };
        for (id, token) in system_hooks {
            if let Err(
                error @ (WorldError::ExecutionOwnershipLost
                | WorldError::ExecutionFencingUnsupported),
            ) = store
                .create_event(
                    Some(&run_id),
                    CreateEvent::new(Some(&id), EventData::HookDisposed { token: Some(token) }),
                    CreateEventParams::default(),
                )
                .await
            {
                return Err(error);
            }
        }
        let (data, status) = match result {
            Ok(output) => (
                EventData::RunCompleted {
                    output: Some(output),
                },
                RunStatus::Completed,
            ),
            Err(error) => {
                let structured = error.to_structured();
                let error_code = structured.code.clone();
                (
                    EventData::RunFailed {
                        error: structured,
                        error_code,
                    },
                    RunStatus::Failed,
                )
            }
        };
        let terminal = match store
            .create_event(
                Some(&run_id),
                CreateEvent::new(None, data),
                CreateEventParams::default(),
            )
            .await
        {
            Ok(result) => result.run,
            Err(WorldError::EntityConflict(_)) => store.get_run(&run_id).await?,
            Err(error) => return Err(error),
        };
        self.engine.purge_terminal_payloads(&terminal).await?;
        store
            .release_lease(
                &run_id,
                &self.lease.worker_id,
                &self.lease.generation,
                None,
                u64::MAX,
            )
            .await?;
        Ok(ExecutionOutcome::Terminal(status))
    }
}

enum Delivery {
    Continue,
    Cancelled,
    AlreadyTerminal(RunStatus),
}

#[allow(clippy::too_many_arguments)]
fn spawn_step(
    tasks: &mut JoinSet<StepTaskResult>,
    engine: Arc<Engine>,
    lease: RunLease,
    step_id: String,
    step_name: String,
    input: JsonValue,
    options: crate::ctx::StepOptions,
    workflow_name: String,
    body: crate::ctx::StepBody,
) -> AbortHandle {
    let correlation = step_id.clone();
    let once_only = options.effect == crate::ctx::StepEffect::OnceOnly;
    let max_retries = options.effective_max_retries();
    tasks.spawn(async move {
        let store = OwnedEvents::new(&engine, &lease);
        let run_id = lease.run_id.clone();
        let retry_delay = engine.config().step_retry_delay;
        loop {
            let native = match store.get_step(&run_id, &step_id).await {
                Ok(step) => step,
                Err(error) => {
                    return step_append_failure(
                        error,
                        &run_id,
                        correlation,
                        0,
                        "get_step",
                        retry_delay,
                    )
                    .await;
                }
            };
            if native.status.is_terminal() {
                return StepTaskResult::Done(correlation);
            }
            // A once-only step whose attempt was admitted and never settled (a crash, a lost
            // lease or a lost write) may already have gone out: settle it as interrupted rather
            // than send it again (AgentRun's receipts rule: refuse an admitted, uncompleted effect).
            if once_only && native.attempt > 0 {
                let result = store.for_step(&step_id, native.attempt)
                    .create_event(
                        Some(&run_id),
                        CreateEvent::new(Some(&step_id), EventData::StepFailed { step_name: Some(step_name.clone()), error: interrupted_error(&step_name, native.attempt) }),
                        CreateEventParams::default(),
                    ).await;
                return match result {
                    Ok(_) => StepTaskResult::Done(correlation),
                    Err(error) => {
                        step_append_failure(
                            error,
                            &run_id,
                            correlation,
                            native.attempt,
                            "step_failed",
                            retry_delay,
                        )
                        .await
                    }
                };
            }
            // The native attempt is authoritative. StepStarted compares this predecessor
            // atomically, so two executors cannot both publish the same new attempt.
            let attempt = native.attempt.saturating_add(1);
            if attempt > max_retries.saturating_add(1) {
                let message = format!(
                    "Step \"{step_name}\" failed after {max_retries} {}: attempt limit exceeded before execution",
                    if max_retries == 1 { "retry" } else { "retries" }
                );
                let result = store.for_step(&step_id, native.attempt)
                    .create_event(
                        Some(&run_id),
                        CreateEvent::new(Some(&step_id), EventData::StepFailed { step_name: Some(step_name.clone()), error: StructuredError::new(message).with_code("STEP_RETRIES_EXHAUSTED") }),
                        CreateEventParams::default(),
                    ).await;
                return match result {
                    Ok(_) => StepTaskResult::Done(correlation),
                    Err(error) => {
                        step_append_failure(
                            error,
                            &run_id,
                            correlation,
                            native.attempt,
                            "step_failed",
                            retry_delay,
                        )
                        .await
                    }
                };
            }
            let attempt_store = store.for_step(&step_id, attempt);
            if let Err(error) = attempt_store.create_event(
                Some(&run_id),
                CreateEvent::new(Some(&step_id), EventData::StepStarted {
                    step_name: Some(step_name.clone()), attempt: Some(attempt), owner_message_id: None,
                }),
                CreateEventParams::default(),
            ).await {
                return step_append_failure(
                    error,
                    &run_id,
                    correlation,
                    attempt,
                    "step_started",
                    retry_delay,
                )
                .await;
            }
            let ctx = StepCtx {
                run_id: run_id.clone(), step_id: step_id.clone(), step_name: step_name.clone(),
                attempt, workflow_name: workflow_name.clone(), engine: Arc::clone(&engine),
                owner: Some(attempt_store.owner.clone()),
            };
            let outcome = crate::ctx::ENCLOSING_STEP.scope(ctx.clone(), body(ctx, input.clone())).await;
            let error = match outcome {
                Ok(result) => {
                    return match attempt_store.create_event(
                        Some(&run_id),
                        CreateEvent::new(Some(&step_id), EventData::StepCompleted { step_name: Some(step_name.clone()), result }),
                        CreateEventParams::default(),
                    ).await {
                        Ok(_) => StepTaskResult::Done(correlation),
                        Err(error) => {
                            step_append_failure(
                                error,
                                &run_id,
                                correlation,
                                attempt,
                                "step_completed",
                                retry_delay,
                            )
                            .await
                        }
                    };
                }
                Err(StepError::OwnershipLost) => return StepTaskResult::OwnershipLost,
                Err(error) => error,
            };
            let exhausted = attempt > max_retries;
            if error.is_fatal() || exhausted {
                let structured = if let StepError::FatalStructured(structured) = &error {
                    structured.as_ref().clone()
                } else if error.is_fatal() {
                    StructuredError::new(error.message()).with_name("FatalError")
                } else {
                    StructuredError::new(format!(
                        "Step \"{step_name}\" failed after {max_retries} {}: {}",
                        if max_retries == 1 { "retry" } else { "retries" }, error.message()
                    )).with_code("STEP_RETRIES_EXHAUSTED")
                };
                return match attempt_store.create_event(
                    Some(&run_id),
                    CreateEvent::new(Some(&step_id), EventData::StepFailed { step_name: Some(step_name.clone()), error: structured }),
                    CreateEventParams::default(),
                ).await {
                    Ok(_) => StepTaskResult::Done(correlation),
                    Err(error) => {
                        step_append_failure(
                            error,
                            &run_id,
                            correlation,
                            attempt,
                            "step_failed",
                            retry_delay,
                        )
                        .await
                    }
                };
            }
            let retry_after = match &error { StepError::Retryable { retry_after, .. } => *retry_after, _ => None };
            if let Err(error) = attempt_store.create_event(
                Some(&run_id),
                CreateEvent::new(Some(&step_id), EventData::StepRetrying {
                    step_name: Some(step_name.clone()), error: StructuredError::new(error.message()), retry_after,
                }),
                CreateEventParams::default(),
            ).await {
                return step_append_failure(
                    error,
                    &run_id,
                    correlation,
                    attempt,
                    "step_retrying",
                    retry_delay,
                )
                .await;
            }
            let delay = match retry_after {
                Some(at) => Duration::from_millis((at - engine.clock().now()).num_milliseconds().max(0) as u64),
                None => retry_delay,
            };
            tokio::time::sleep(delay).await;
        }
    })
}

/// The failure a once-only step settles with when a resume finds it started and unfinished.
fn interrupted_error(step_name: &str, attempt: u32) -> StructuredError {
    let mut error = StructuredError::new(format!(
        "Step \"{step_name}\" was cut off before it finished, so it may or may not have happened. \
         It was not run again: check before trying it again."
    ))
    .with_code(crate::ctx::STEP_INTERRUPTED)
    .with_name("StepInterruptedError");
    error.data = Some(serde_json::json!({ "attempt": attempt }));
    error
}

#[cfg(test)]
mod step_append_failure_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use parking_lot::Mutex;
    use serde_json::json;

    use crate::MemoryStore;
    use crate::engine::{Engine, EngineConfig, StartOptions};
    use crate::registry::WorkflowRegistry;
    use crate::testing::{ChaosMode, ChaosStore};
    use crate::worker::Worker;

    type LoggedEvents = Arc<Mutex<Vec<(tracing::Level, BTreeMap<String, String>)>>>;

    struct Capture(LoggedEvents);

    struct Visitor<'a>(&'a mut BTreeMap<String, String>);

    impl tracing::field::Visit for Visitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().into(), value.into());
        }

        fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
            self.0.insert(field.name().into(), value.to_string());
        }
    }

    impl tracing::Subscriber for Capture {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target() == "adam_workflow::executor"
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().target() == "adam_workflow::executor" {
                let mut fields = BTreeMap::new();
                event.record(&mut Visitor(&mut fields));
                self.0.lock().push((*event.metadata().level(), fields));
            }
        }
    }

    #[tokio::test]
    async fn step_completed_append_failure_logs_error_waits_retry_delay_and_succeeds() {
        let logged: LoggedEvents = Arc::default();
        let _guard = tracing::subscriber::set_default(Capture(Arc::clone(&logged)));

        let chaos = Arc::new(ChaosStore::new(
            Arc::new(MemoryStore::new()),
            usize::MAX,
            ChaosMode::BeforeCommit,
        ));
        chaos.arm_any_step_completion_failure("work", 1);

        let retry_delay = Duration::from_millis(80);
        let registry = WorkflowRegistry::new();
        let attempt_times: Arc<Mutex<Vec<Instant>>> = Arc::default();
        let recorded = Arc::clone(&attempt_times);
        registry.register_fn("append-retry", move |ctx, _| {
            let recorded = Arc::clone(&recorded);
            Box::pin(async move {
                let value = ctx
                    .step("work", json!({"k": 1}), move |step, _| {
                        let recorded = Arc::clone(&recorded);
                        async move {
                            recorded.lock().push(Instant::now());
                            Ok(json!({"attempt": step.attempt}))
                        }
                    })
                    .await?;
                Ok(value)
            })
        });
        let engine = Engine::new(
            chaos.clone(),
            registry,
            EngineConfig {
                step_retry_delay: retry_delay,
                poll_interval: Duration::from_millis(5),
                ..Default::default()
            },
        );

        let worker = Worker::spawn(Arc::clone(&engine));
        let handle = engine
            .start("append-retry", json!({}), StartOptions::default())
            .await
            .unwrap();
        let output = handle.return_value().await.unwrap();
        worker.stop();

        assert_eq!(output, json!({"attempt": 2}));
        assert_eq!(chaos.failures(), 1);

        let times = attempt_times.lock();
        assert_eq!(times.len(), 2, "step must run twice after 1 failed append");
        let gap = times[1].duration_since(times[0]);
        assert!(
            gap >= Duration::from_millis(60),
            "retry ran too fast ({gap:?}); expected at least ~{retry_delay:?} backoff"
        );

        let events = logged.lock();
        let matched = events.iter().find(|(level, fields)| {
            *level == tracing::Level::ERROR
                && fields.get("event_kind").map(String::as_str) == Some("step_completed")
                && fields.get("attempt").map(String::as_str) == Some("1")
                && fields.get("run_id").map(String::as_str) == Some(handle.run_id())
                && fields.get("step_id").is_some_and(|id| !id.is_empty())
        });
        assert!(
            matched.is_some(),
            "expected error log for failed step_completed append, got {events:?}"
        );
    }
}
