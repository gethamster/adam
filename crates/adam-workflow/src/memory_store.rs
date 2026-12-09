//! In-memory [`WorldStore`] for tests and development. Every method holds one lock for its whole
//! body, so each call is atomic.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use tokio::sync::broadcast;

use crate::clock::{SharedClock, SystemClock};
use crate::error::WorldError;
use crate::ids::create_run_id;
use crate::materialize::{
    EntityView, hook_is_active, materialize_append, materialize_run_created, materialize_start_hook,
};
use crate::model::*;
use crate::store::*;

#[path = "memory_session_cursor.rs"]
mod session_cursor_store;

#[cfg(test)]
#[path = "zero_retention_tests.rs"]
mod zero_retention_tests;

#[derive(Clone, Debug)]
struct StreamRecord {
    chunks: Vec<Bytes>,
    closed: bool,
}

#[derive(Debug)]
struct RunRecord {
    run: WorkflowRun,
    events: Vec<Event>,
    steps: IndexMap<String, Step>,
    hook_ids: Vec<String>,
    waits: IndexMap<String, Wait>,
    wake_at: Option<DateTime<Utc>>,
    lease: Option<(String, String, DateTime<Utc>)>,
}

#[derive(Default)]
struct State {
    publication_keys: HashMap<(String, PublicationKey), u64>,
    sessions: HashMap<String, session_cursor_store::SessionMemory>,
    runs: IndexMap<String, RunRecord>,
    hooks: HashMap<String, Hook>,
    streams: HashMap<(String, String), StreamRecord>,
}

/// The in-memory store.
pub struct MemoryStore {
    state: Mutex<State>,
    notices: broadcast::Sender<StoreNotice>,
    clock: SharedClock,
    retention_ttl: chrono::Duration,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock))
    }

    pub fn with_clock(clock: SharedClock) -> Self {
        let (notices, _) = broadcast::channel(4096);
        Self {
            state: Mutex::new(State::default()),
            notices,
            clock,
            retention_ttl: DEFAULT_RETENTION_TTL,
        }
    }

    pub fn shared() -> Arc<Self> {
        Arc::new(Self::new())
    }

    /// Overrides how long a terminal run survives before the retention sweep may purge it.
    pub fn with_retention_ttl(mut self, ttl: chrono::Duration) -> Self {
        self.retention_ttl = ttl;
        self
    }

    fn notify(&self, notice: StoreNotice) {
        let _ = self.notices.send(notice);
    }

    /// Total events across all runs (diagnostics).
    pub fn event_count(&self) -> usize {
        self.state
            .lock()
            .runs
            .values()
            .map(|record| record.events.len())
            .sum()
    }
}

/// The event and touched entities one append produced.
type AppendOutcome = (Event, Option<Step>, Option<Hook>, Option<Wait>);

fn ensure_owner(
    state: &State,
    run_id: &str,
    owner: &ExecutionOwner,
    request: Option<&CreateEvent>,
    now: DateTime<Utc>,
) -> StoreResult<()> {
    let record = state
        .runs
        .get(run_id)
        .ok_or(WorldError::ExecutionOwnershipLost)?;
    if owner.lease.run_id != run_id
        || owner.lease.generation.is_empty()
        || record.run.is_terminal()
        || record.run.expired_at.is_some()
        || !record
            .lease
            .as_ref()
            .is_some_and(|(worker, generation, expires)| {
                worker == &owner.lease.worker_id
                    && generation == &owner.lease.generation
                    && *expires > now
            })
    {
        return Err(WorldError::ExecutionOwnershipLost);
    }
    owner.validate_step(
        owner
            .step
            .as_ref()
            .and_then(|step| record.steps.get(&step.step_id)),
        request,
    )
}

fn session_journal(state: &State, run_id: &str) -> StoreResult<Vec<SessionJournalRecord>> {
    let Some(private) = state
        .streams
        .get(&(run_id.to_string(), PUBLICATION_RECEIPTS_STREAM.to_string()))
    else {
        return Ok(Vec::new());
    };
    if private.closed {
        return Err(WorldError::Storage("Publication journal is closed".into()));
    }
    let mut records = Vec::new();
    let mut keys = Vec::new();
    for (index, bytes) in private.chunks.iter().enumerate() {
        let record = SessionJournalRecord::decode(bytes, index as u64)?;
        if let SessionJournalRecord::Publication(publication) = &record {
            if keys.contains(&publication.key) {
                return Err(WorldError::Storage("Duplicate publication key".into()));
            }
            keys.push(publication.key.clone());
        }
        for (append, range) in record.appends().iter().zip(record.ranges()) {
            let stream = state
                .streams
                .get(&(run_id.to_string(), append.name.clone()))
                .ok_or_else(|| WorldError::Storage("Missing publication range".into()))?;
            let first = usize::try_from(range.first_index)
                .map_err(|_| WorldError::Storage("Invalid publication range".into()))?;
            let end = first
                .checked_add(append.chunks.len())
                .ok_or_else(|| WorldError::Storage("Invalid publication range".into()))?;
            if stream.chunks.get(first..end).is_none_or(|chunks| {
                chunks
                    .iter()
                    .zip(&append.chunks)
                    .any(|(actual, expected)| actual.as_ref() != expected.as_slice())
            }) {
                return Err(WorldError::Storage("Publication range bytes differ".into()));
            }
        }
        for name in record.close() {
            if !state
                .streams
                .get(&(run_id.to_string(), name.clone()))
                .is_some_and(|stream| stream.closed)
            {
                return Err(WorldError::Storage("Publication close is missing".into()));
            }
        }
        records.push(record);
    }
    Ok(records)
}

struct PreparedSessionMemory {
    streams: Vec<((String, String), StreamRecord)>,
    notices: Vec<StoreNotice>,
}

fn prepare_session_memory(
    state: &State,
    run: &WorkflowRun,
    event: &Event,
    hook: Option<&Hook>,
    params: &CreateEventParams,
    projection: Option<&NativeSessionEventProjection>,
) -> StoreResult<Option<PreparedSessionMemory>> {
    let hook = hook.or_else(|| {
        event
            .correlation_id
            .as_ref()
            .and_then(|id| state.hooks.get(id))
    });
    if !may_publish_session_native_record(event, hook, projection) {
        return Ok(None);
    }
    let records = session_journal(state, &run.run_id)?;
    let native = state.runs.get(&run.run_id);
    let mut events = native.map_or_else(Vec::new, |run| run.events.clone());
    if !events
        .iter()
        .any(|candidate| candidate.event_id == event.event_id)
    {
        events.push(event.clone());
    }
    let steps: Vec<_> = native.map_or_else(Vec::new, |run| run.steps.values().cloned().collect());
    let Some(mut record) = prepare_session_native_record(
        run, event, hook, params, projection, &records, &events, &steps,
    )?
    else {
        return Ok(None);
    };
    let mut updates = Vec::new();
    let mut ranges = Vec::new();
    let mut notices = Vec::new();
    for append in record.appends() {
        let key = (run.run_id.clone(), append.name.clone());
        let mut stream = state
            .streams
            .get(&key)
            .cloned()
            .unwrap_or_else(|| StreamRecord {
                chunks: Vec::new(),
                closed: false,
            });
        if stream.closed {
            return Err(WorldError::Storage(
                "Session terminal projection is already closed".into(),
            ));
        }
        let first_index = stream.chunks.len() as u64;
        let chunk_count = append.chunks.len() as u64;
        first_index
            .checked_add(chunk_count)
            .filter(|end| *end <= i64::MAX as u64)
            .ok_or_else(|| WorldError::Storage("Session terminal range overflow".into()))?;
        stream
            .chunks
            .extend(append.chunks.iter().cloned().map(Bytes::from));
        ranges.push(PublicationRange {
            name: append.name.clone(),
            first_index,
            chunk_count,
        });
        for index in first_index..first_index + chunk_count {
            notices.push(StoreNotice::StreamChunk {
                run_id: run.run_id.clone(),
                name: append.name.clone(),
                index,
            });
        }
        updates.push((key, stream));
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
        if let Some((_, stream)) = updates
            .iter_mut()
            .find(|((_, stream_name), _)| stream_name == name)
        {
            stream.closed = true;
        } else {
            let key = (run.run_id.clone(), name.clone());
            let mut stream = state
                .streams
                .get(&key)
                .cloned()
                .unwrap_or_else(|| StreamRecord {
                    chunks: Vec::new(),
                    closed: false,
                });
            stream.closed = true;
            updates.push((key, stream));
        }
        notices.push(StoreNotice::StreamClosed {
            run_id: run.run_id.clone(),
            name: name.clone(),
        });
    }
    let key = (run.run_id.clone(), PUBLICATION_RECEIPTS_STREAM.to_string());
    let mut private = state
        .streams
        .get(&key)
        .cloned()
        .unwrap_or_else(|| StreamRecord {
            chunks: Vec::new(),
            closed: false,
        });
    private.chunks.push(record.encode()?);
    notices.push(StoreNotice::StreamChunk {
        run_id: run.run_id.clone(),
        name: PUBLICATION_RECEIPTS_STREAM.to_string(),
        index: records.len() as u64,
    });
    updates.push((key, private));
    Ok(Some(PreparedSessionMemory {
        streams: updates,
        notices,
    }))
}

fn append_event(
    state: &mut State,
    run_id: &str,
    request: CreateEvent,
    now: DateTime<Utc>,
    retention_ttl: chrono::Duration,
    before_commit: impl FnOnce(&State, &crate::materialize::Materialized) -> Result<(), WorldError>,
) -> Result<AppendOutcome, WorldError> {
    let record = state
        .runs
        .get(run_id)
        .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
    let correlation = request.correlation_id.clone();
    let view = EntityView {
        run: record.run.clone(),
        step: correlation
            .as_ref()
            .and_then(|id| record.steps.get(id).cloned()),
        hook: correlation
            .as_ref()
            .and_then(|id| state.hooks.get(id).cloned()),
        token_owner: match &request.data {
            EventData::HookCreated { token, .. } => state
                .hooks
                .values()
                .find(|candidate| {
                    candidate.token == *token
                        && hook_is_active(
                            candidate,
                            state.runs.get(&candidate.run_id).map(|r| &r.run),
                            now,
                        )
                })
                .cloned(),
            _ => None,
        },
        wait: correlation
            .as_ref()
            .and_then(|id| record.waits.get(id).cloned()),
        existing_resume_event: request.resume_id.as_ref().and_then(|resume_id| {
            record
                .events
                .iter()
                .find(|event| event.resume_id.as_deref() == Some(resume_id))
                .cloned()
        }),
    };
    let materialized = materialize_append(view, request, now, retention_ttl)?;
    before_commit(state, &materialized)?;
    if materialized.deduplicated {
        return Ok((materialized.event, None, None, None));
    }
    let record = state.runs.get_mut(run_id).expect("run present");
    record.run = materialized.run;
    record.events.push(materialized.event.clone());
    if let Some(step) = &materialized.step {
        record.steps.insert(step.step_id.clone(), step.clone());
    }
    if let Some(wait) = &materialized.wait {
        record.waits.insert(wait.wait_id.clone(), wait.clone());
    }
    if let Some(at) = materialized.wake_at {
        record.wake_at = Some(record.wake_at.map_or(at, |current| current.min(at)));
    }
    if let Some(hook) = &materialized.hook {
        if !state.hooks.contains_key(&hook.hook_id) {
            state
                .runs
                .get_mut(run_id)
                .expect("run present")
                .hook_ids
                .push(hook.hook_id.clone());
        }
        state.hooks.insert(hook.hook_id.clone(), hook.clone());
    }
    Ok((
        materialized.event,
        materialized.step,
        materialized.hook,
        materialized.wait,
    ))
}

fn create_run(
    state: &mut State,
    request: &CreateEvent,
    params: &CreateEventParams,
    now: DateTime<Utc>,
    retention_ttl: chrono::Duration,
    before_commit: impl FnOnce(&State, &EventResult) -> StoreResult<()>,
) -> Result<EventResult, WorldError> {
    let run_id = params.run_id.clone().unwrap_or_else(create_run_id);
    if state.runs.contains_key(&run_id) {
        return Err(WorldError::EntityConflict(format!(
            "Workflow run \"{run_id}\" already exists"
        )));
    }
    let (event, run) = materialize_run_created(request, run_id.clone(), now)?;
    let initial = match &params.start_hook {
        Some(claim) => {
            let id = crate::ids::start_hook_id(&run_id);
            if state.hooks.contains_key(&id) {
                return Err(WorldError::EntityConflict(format!(
                    "Hook \"{id}\" already exists"
                )));
            }
            if let Some(owner) = state.hooks.values().find(|hook| {
                hook.token == claim.token
                    && hook_is_active(hook, state.runs.get(&hook.run_id).map(|r| &r.run), now)
            }) {
                return Err(WorldError::StartHookConflict {
                    conflicting_run_id: owner.run_id.clone(),
                });
            }
            Some(materialize_start_hook(
                run.clone(),
                claim,
                now,
                retention_ttl,
            )?)
        }
        None => None,
    };
    let run = initial.as_ref().map_or(run, |initial| initial.run.clone());
    let hook = initial.as_ref().and_then(|initial| initial.hook.clone());
    let mut events = vec![event.clone()];
    if let Some(initial) = initial {
        events.push(initial.event);
    }
    before_commit(
        state,
        &EventResult {
            event: event.clone(),
            skipped: Vec::new(),
            run: run.clone(),
            step: None,
            hook: hook.clone(),
            wait: None,
        },
    )?;
    state.runs.insert(
        run_id,
        RunRecord {
            run: run.clone(),
            events,
            steps: IndexMap::new(),
            hook_ids: hook.iter().map(|hook| hook.hook_id.clone()).collect(),
            waits: IndexMap::new(),
            wake_at: Some(now),
            lease: None,
        },
    );
    if let Some(hook) = &hook {
        state.hooks.insert(hook.hook_id.clone(), hook.clone());
    }
    Ok(EventResult {
        event,
        skipped: Vec::new(),
        run,
        step: None,
        hook,
        wait: None,
    })
}

fn purge_run_payloads(state: &mut State, run_id: &str, now: DateTime<Utc>) {
    let Some(record) = state.runs.get_mut(run_id) else {
        return;
    };
    record.run.expired_at.get_or_insert(now);
    record.run.input = serde_json::Value::Null;
    record.run.output = None;
    record.run.error = None;
    record.run.error_code = None;
    record.run.cancel_reason = None;
    record.run.execution_context = None;
    record.events.clear();
    record.steps.clear();
    record.waits.clear();
    let hook_ids = std::mem::take(&mut record.hook_ids);
    for id in hook_ids {
        state.hooks.remove(&id);
    }
    state.streams.retain(|(id, _), _| id != run_id);
    state.sessions.remove(run_id);
    state.publication_keys.retain(|(run, _), _| run != run_id);
}

impl MemoryStore {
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
            let (result, session_notices) = {
                let mut state = self.state.lock();
                let now = self.clock.now();
                if let Some(owner) = owner {
                    ensure_owner(
                        &state,
                        run_id.ok_or(WorldError::ExecutionOwnershipLost)?,
                        owner,
                        Some(&request),
                        now,
                    )?;
                }
                let guarded_request = request.clone();
                let mut prepared_session = None;
                let result = match run_id {
                    None => create_run(
                        &mut state,
                        &request,
                        &params,
                        now,
                        self.retention_ttl,
                        |state, result| {
                            prepared_session = prepare_session_memory(
                                state,
                                &result.run,
                                &result.event,
                                result.hook.as_ref(),
                                &params,
                                projection.as_ref(),
                            )?;
                            Ok(())
                        },
                    )?,
                    Some(run_id) => {
                        let (event, step, hook, wait) = append_event(
                            &mut state,
                            run_id,
                            request,
                            now,
                            self.retention_ttl,
                            |state, materialized| {
                                if let Some(owner) = owner {
                                    ensure_owner(
                                        state,
                                        run_id,
                                        owner,
                                        Some(&guarded_request),
                                        self.clock.now(),
                                    )?;
                                }
                                prepared_session = prepare_session_memory(
                                    state,
                                    &materialized.run,
                                    &materialized.event,
                                    materialized.hook.as_ref(),
                                    &params,
                                    projection.as_ref(),
                                )?;
                                if let Some(owner) = owner {
                                    ensure_owner(
                                        state,
                                        run_id,
                                        owner,
                                        Some(&guarded_request),
                                        self.clock.now(),
                                    )?;
                                }
                                Ok(())
                            },
                        )?;
                        let record = state.runs.get(run_id).expect("run present");
                        let skipped = match params.event_count {
                            Some(count) if count + 1 < event.slot => record
                                .events
                                .iter()
                                .filter(|e| e.slot > count && e.slot < event.slot)
                                .cloned()
                                .collect(),
                            _ => Vec::new(),
                        };
                        EventResult {
                            event,
                            skipped,
                            run: record.run.clone(),
                            step,
                            hook,
                            wait,
                        }
                    }
                };
                let mut session_notices = Vec::new();
                if let Some(prepared) = prepared_session {
                    for (key, stream) in prepared.streams {
                        if key.1 == PUBLICATION_RECEIPTS_STREAM {
                            let index = stream.chunks.len() as i64 - 1;
                            if let Some(session) = state.sessions.get_mut(&key.0)
                                && session.projection_tail == Some(index - 1)
                            {
                                session.projection_tail = Some(index);
                            }
                        }
                        state.streams.insert(key, stream);
                    }
                    session_notices = prepared.notices;
                }
                // Commit terminal state and explicit-zero payload deletion under one lock.
                // The returned result still tells the current executor how its attempt ended.
                if result.run.is_terminal() && result.run.retention == RunRetention::Zero {
                    purge_run_payloads(&mut state, &result.run.run_id, now);
                }
                (result, session_notices)
            };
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

impl MemoryStore {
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
            let (first, last) = {
                let mut state = self.state.lock();
                if let Some(owner) = owner {
                    ensure_owner(&state, run_id, owner, None, self.clock.now())?;
                }
                if let Some(record) = state.runs.get(run_id)
                    && record.run.expired_at.is_some()
                {
                    return Err(WorldError::StreamExpired {
                        run_id: run_id.to_string(),
                        name: name.to_string(),
                    });
                }
                if let Some(owner) = owner {
                    ensure_owner(&state, run_id, owner, None, self.clock.now())?;
                }
                if owner.is_some() && chunks.is_empty() {
                    return Ok(state
                        .streams
                        .get(&(run_id.to_string(), name.to_string()))
                        .map_or(0, |stream| stream.chunks.len() as u64));
                }
                let stream = state
                    .streams
                    .entry((run_id.to_string(), name.to_string()))
                    .or_insert_with(|| StreamRecord {
                        chunks: Vec::new(),
                        closed: false,
                    });
                if stream.closed {
                    return Err(WorldError::EntityConflict(format!(
                        "Stream \"{name}\" of run \"{run_id}\" is closed"
                    )));
                }
                let first = stream.chunks.len() as u64;
                stream.chunks.extend(chunks);
                (first, stream.chunks.len() as u64)
            };
            for index in first..last {
                self.notify(StoreNotice::StreamChunk {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                    index,
                });
            }
            Ok(first)
        })
    }
}

impl MemoryStore {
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
            {
                let mut state = self.state.lock();
                if let Some(owner) = owner {
                    ensure_owner(&state, run_id, owner, None, self.clock.now())?;
                }
                let stream = state
                    .streams
                    .entry((run_id.to_string(), name.to_string()))
                    .or_insert_with(|| StreamRecord {
                        chunks: Vec::new(),
                        closed: false,
                    });
                stream.closed = true;
            }
            self.notify(StoreNotice::StreamClosed {
                run_id: run_id.to_string(),
                name: name.to_string(),
            });
            Ok(())
        })
    }
}

impl WorldStore for MemoryStore {
    fn session_call_names_imported<'a>(&'a self, run: &'a str) -> BoxFuture<'a, StoreResult<bool>> {
        Box::pin(async move {
            Ok(self
                .state
                .lock()
                .sessions
                .get(run)
                .is_some_and(|s| s.call_names_imported))
        })
    }
    fn reserve_session_call_name_owned<'a>(
        &'a self,
        run: &'a str,
        known: Vec<String>,
        raw: Option<String>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<Option<String>>> {
        Box::pin(async move { self.reserve_call_name(run, known, raw, owner) })
    }
    fn supports_session_cursor(&self) -> bool {
        true
    }
    fn load_session_cursor<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionCursor>>> {
        Box::pin(async move { Ok(self.session_cursor_read(run_id)) })
    }
    fn load_session_effect<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a crate::SessionEffectKey,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectRecord>>> {
        Box::pin(async move { self.session_effect_read(run_id, key) })
    }
    fn pending_session_effects<'a>(
        &'a self,
        run_id: &'a str,
        after: Option<&'a crate::SessionEffectKey>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectRecord>>> {
        Box::pin(async move { self.session_effects_pending(run_id, after, limit) })
    }
    fn session_cursor_receipts<'a>(
        &'a self,
        run_id: &'a str,
        after: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionCursorReceipt>>> {
        Box::pin(async move { self.session_cursor_audit(run_id, after, limit) })
    }
    fn commit_session_cursor_owned<'a>(
        &'a self,
        run_id: &'a str,
        commit: crate::SessionCursorCommit,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionCursorReceipt>> {
        Box::pin(async move { self.session_cursor_commit(run_id, commit, owner) })
    }

    fn commit_session_effects_owned<'a>(
        &'a self,
        run_id: &'a str,
        commit: crate::SessionEffectCommit,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionEffectReceipt>> {
        Box::pin(async move { self.session_effect_commit(run_id, commit, owner) })
    }
    fn load_session_effect_receipt<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectReceipt>>> {
        Box::pin(async move { Ok(self.session_effect_receipt(run_id, key)) })
    }
    fn session_effect_receipts<'a>(
        &'a self,
        run_id: &'a str,
        after: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectReceipt>>> {
        Box::pin(async move { self.session_effect_audit(run_id, after, limit) })
    }

    fn supports_atomic_start_hook(&self) -> bool {
        true
    }

    fn session_projection_tail<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<i64>>> {
        Box::pin(async move {
            Ok(self
                .state
                .lock()
                .sessions
                .get(run_id)
                .and_then(|s| s.projection_tail))
        })
    }
    fn session_projection_entry<'a>(
        &'a self,
        run_id: &'a str,
        group: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<SessionProjectionEntry>>> {
        Box::pin(async move {
            Ok(self
                .state
                .lock()
                .sessions
                .get(run_id)
                .and_then(|s| s.projection.get(&(group.into(), key.into())).cloned()))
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
            let state = self.state.lock();
            let Some(session) = state.sessions.get(run_id) else {
                return Ok(Vec::new());
            };
            let after = after.unwrap_or("");
            let entries = if let Some(partition) = partition {
                session
                    .projection_partitions
                    .range((group.to_owned(), partition.to_owned(), after.to_owned())..)
                    .take_while(|(g, p, _)| g == group && p == partition)
                    .filter(|(_, _, key)| key.as_str() > after)
                    .filter_map(|(g, _, key)| session.projection.get(&(g.clone(), key.clone())))
                    .filter(|e| !active_only || e.active)
                    .take(limit)
                    .cloned()
                    .collect()
            } else if active_only {
                session
                    .projection_active
                    .range((group.to_owned(), after.to_owned())..)
                    .take_while(|(g, _)| g == group)
                    .filter(|(_, key)| key.as_str() > after)
                    .filter_map(|key| session.projection.get(key))
                    .take(limit)
                    .cloned()
                    .collect()
            } else {
                session
                    .projection
                    .range((group.to_owned(), after.to_owned())..)
                    .take_while(|((g, _), _)| g == group)
                    .filter(|((_, key), _)| key.as_str() > after)
                    .map(|(_, entry)| entry.clone())
                    .take(limit)
                    .collect()
            };
            Ok(entries)
        })
    }

    fn supports_atomic_publication(&self) -> bool {
        true
    }

    fn session_publication<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a PublicationKey,
    ) -> BoxFuture<'a, StoreResult<Option<PublicationRecord>>> {
        Box::pin(async move {
            let record = {
                let state = self.state.lock();
                let run = state
                    .runs
                    .get(run_id)
                    .ok_or_else(|| WorldError::RunNotFound(run_id.into()))?;
                if run.run.expired_at.is_some() {
                    return Err(WorldError::RunExpired(run_id.into()));
                }
                let Some(index) = state
                    .publication_keys
                    .get(&(run_id.to_owned(), key.clone()))
                else {
                    return Ok(None);
                };
                let bytes = state
                    .streams
                    .get(&(run_id.to_owned(), PUBLICATION_RECEIPTS_STREAM.into()))
                    .and_then(|stream| stream.chunks.get(*index as usize))
                    .ok_or_else(|| {
                        WorldError::Storage("Session publication index is missing".into())
                    })?;
                let record = PublicationRecord::decode(bytes, *index)?;
                if record.key != *key {
                    return Err(WorldError::Storage(
                        "Session publication index differs".into(),
                    ));
                }
                record
            };
            verify_publication_ranges(self, run_id, &record).await?;
            Ok(Some(record))
        })
    }

    fn publish_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: OwnedPublication,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<PublicationReceipt>> {
        Box::pin(async move {
            let (receipt, notices) = {
                let mut state = self.state.lock();
                ensure_owner(&state, run_id, owner, None, self.clock.now())?;
                let step = owner
                    .step
                    .as_ref()
                    .and_then(|owned| {
                        state
                            .runs
                            .get(run_id)
                            .and_then(|run| run.steps.get(&owned.step_id))
                    })
                    .ok_or(WorldError::ExecutionOwnershipLost)?;
                request.validate(owner, step)?;
                let private_key = (run_id.to_string(), PUBLICATION_RECEIPTS_STREAM.to_string());
                let private = state.streams.get(&private_key);
                let count = private.map_or(0, |stream| stream.chunks.len());
                if private.is_some_and(|stream| stream.closed) {
                    return Err(WorldError::EntityConflict(
                        "Publication journal is closed".into(),
                    ));
                }
                let records = session_journal(&state, run_id)?;
                for record in &records {
                    if let SessionJournalRecord::Publication(record) = record
                        && record.key == request.key
                    {
                        if !record.matches(&request) {
                            return Err(WorldError::EntityConflict(
                                "Publication key already has different bytes".into(),
                            ));
                        }
                        ensure_owner(&state, run_id, owner, None, self.clock.now())?;
                        return Ok(record.receipt.clone());
                    }
                }
                let native = state.runs.get(run_id).expect("validated run");
                let steps: Vec<_> = native.steps.values().cloned().collect();
                let terminal =
                    SessionTerminalState::fold(run_id, &records, &native.events, &steps)?;
                validate_session_transition(terminal, &request, &native.events, &steps)?;
                if request.expected_receipt_tail != count as i64 - 1 {
                    return Err(WorldError::EntityConflict(
                        "Publication receipt tail changed".into(),
                    ));
                }
                let mut ranges = Vec::with_capacity(request.appends.len());
                for append in &request.appends {
                    let stream = state
                        .streams
                        .get(&(run_id.to_string(), append.name.clone()));
                    if stream.is_some_and(|stream| stream.closed) {
                        return Err(WorldError::EntityConflict(format!(
                            "Stream \"{}\" is closed",
                            append.name
                        )));
                    }
                    let first_index = stream.map_or(0, |stream| stream.chunks.len() as u64);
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
                    committed_attempt: owner.step.as_ref().expect("validated step").attempt,
                    receipt_index: count as u64,
                    ranges,
                };
                let bytes = PublicationRecord::new(&request, receipt.clone()).encode()?;
                let current = session_cursor_store::prepare_execution_projection(
                    &state,
                    run_id,
                    &request,
                    count as i64,
                )?;

                ensure_owner(&state, run_id, owner, None, self.clock.now())?;
                if let Some(current) = current {
                    session_cursor_store::apply_execution_projection(
                        &mut state,
                        run_id,
                        current,
                        count as i64,
                    );
                }
                state.publication_keys.insert(
                    (run_id.to_owned(), request.key.clone()),
                    receipt.receipt_index,
                );
                let mut notices = Vec::new();
                for (append, range) in request.appends.into_iter().zip(&receipt.ranges) {
                    let stream = state
                        .streams
                        .entry((run_id.to_string(), append.name.clone()))
                        .or_insert_with(|| StreamRecord {
                            chunks: Vec::new(),
                            closed: false,
                        });
                    stream.chunks.extend(append.chunks);
                    for index in range.first_index..range.first_index + range.chunk_count {
                        notices.push(StoreNotice::StreamChunk {
                            run_id: run_id.to_string(),
                            name: append.name.clone(),
                            index,
                        });
                    }
                }
                state
                    .streams
                    .entry(private_key)
                    .or_insert_with(|| StreamRecord {
                        chunks: Vec::new(),
                        closed: false,
                    })
                    .chunks
                    .push(bytes);
                notices.push(StoreNotice::StreamChunk {
                    run_id: run_id.to_string(),
                    name: PUBLICATION_RECEIPTS_STREAM.to_string(),
                    index: receipt.receipt_index,
                });
                for name in request.close {
                    state
                        .streams
                        .entry((run_id.to_string(), name.clone()))
                        .or_insert_with(|| StreamRecord {
                            chunks: Vec::new(),
                            closed: false,
                        })
                        .closed = true;
                    notices.push(StoreNotice::StreamClosed {
                        run_id: run_id.to_string(),
                        name,
                    });
                }
                (receipt, notices)
            };
            for notice in notices {
                self.notify(notice);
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
            let state = self.state.lock();
            let native = state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            if native.run.expired_at.is_some() && native.run.is_terminal() {
                return Ok(());
            }
            let records = session_journal(&state, run_id)?;
            let steps: Vec<_> = native.steps.values().cloned().collect();
            verify_terminal_records(&native.run, &records, &native.events, &steps)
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
            let state = self.state.lock();
            let record = state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            if record.run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            Ok(record
                .events
                .iter()
                .filter(|event| event.slot > after_slot)
                .take(limit)
                .cloned()
                .collect())
        })
    }

    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        Box::pin(async move {
            let state = self.state.lock();
            let record = state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            if record.run.expired_at.is_some() {
                return Err(WorldError::RunExpired(run_id.to_string()));
            }
            Ok(record.run.clone())
        })
    }

    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<WorkflowRunMetadata>> {
        Box::pin(async move {
            let state = self.state.lock();
            let run = &state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.into()))?
                .run;
            Ok(WorkflowRunMetadata {
                run_id: run.run_id.clone(),
                status: run.status,
                attributes: WorkflowRunMetadata::ownership_attributes(run.attributes.clone()),
                created_at: run.created_at,
                expired_at: run.expired_at,
            })
        })
    }

    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>> {
        Box::pin(async move {
            let state = self.state.lock();
            let limit = if params.limit == 0 { 50 } else { params.limit };
            let mut runs: Vec<&WorkflowRun> = state
                .runs
                .values()
                .map(|record| &record.run)
                .filter(|run| run.expired_at.is_none())
                .filter(|run| {
                    params
                        .workflow_name
                        .as_deref()
                        .is_none_or(|name| run.workflow_name == name)
                })
                .filter(|run| params.status.is_none_or(|status| run.status == status))
                .filter(|run| {
                    params
                        .deployment_id
                        .as_deref()
                        .is_none_or(|id| run.deployment_id == id)
                })
                .collect();
            runs.sort_by(|a, b| {
                b.created_at
                    .cmp(&a.created_at)
                    .then_with(|| b.run_id.cmp(&a.run_id))
            });
            let start = match &params.cursor {
                Some(cursor) => runs
                    .iter()
                    .position(|run| &run.run_id == cursor)
                    .map_or(runs.len(), |i| i + 1),
                None => 0,
            };
            let page: Vec<WorkflowRun> = runs
                .iter()
                .skip(start)
                .take(limit)
                .map(|run| (*run).clone())
                .collect();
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
                    notice = notices.recv() => {
                        match notice {
                            Ok(StoreNotice::RunEvent { run_id: id, .. }) if id == run_id => continue,
                            Ok(_) => continue,
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => return self.get_run(run_id).await,
                        }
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
            let mut state = self.state.lock();
            let record = state
                .runs
                .get_mut(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            let mut merged = record.run.attributes.clone();
            apply_attribute_changes(&mut merged, &changes);
            validate_attribute_changes(&changes, allow_reserved, merged.len())
                .map_err(WorldError::InvalidRequest)?;
            record.run.attributes = merged.clone();
            record.run.updated_at = self.clock.now();
            Ok(merged)
        })
    }

    fn get_step<'a>(
        &'a self,
        run_id: &'a str,
        step_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Step>> {
        Box::pin(async move {
            let state = self.state.lock();
            let record = state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            record
                .steps
                .get(step_id)
                .cloned()
                .ok_or_else(|| WorldError::StepNotFound {
                    run_id: run_id.to_string(),
                    step_id: step_id.to_string(),
                })
        })
    }

    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>> {
        Box::pin(async move {
            let state = self.state.lock();
            let record = state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            Ok(record.steps.values().cloned().collect())
        })
    }

    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        Box::pin(async move {
            let state = self.state.lock();
            state
                .hooks
                .get(hook_id)
                .cloned()
                .ok_or_else(|| WorldError::HookNotFound(hook_id.to_string()))
        })
    }

    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        Box::pin(async move {
            let now = self.clock.now();
            let state = self.state.lock();
            state
                .hooks
                .values()
                .find(|hook| {
                    hook.token == token
                        && hook_is_active(hook, state.runs.get(&hook.run_id).map(|r| &r.run), now)
                })
                .cloned()
                .ok_or_else(|| WorldError::HookNotFound(token.to_string()))
        })
    }

    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>> {
        Box::pin(async move {
            let state = self.state.lock();
            let record = state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            Ok(record
                .hook_ids
                .iter()
                .filter_map(|id| state.hooks.get(id).cloned())
                .collect())
        })
    }

    fn list_waits<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Wait>>> {
        Box::pin(async move {
            let state = self.state.lock();
            let record = state
                .runs
                .get(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            Ok(record.waits.values().cloned().collect())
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
            let state = self.state.lock();
            if let Some(record) = state.runs.get(run_id)
                && record.run.expired_at.is_some()
            {
                return Err(WorldError::StreamExpired {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                });
            }
            Ok(
                match state.streams.get(&(run_id.to_string(), name.to_string())) {
                    Some(stream) => StreamInfo {
                        tail_index: stream.chunks.len() as i64 - 1,
                        done: stream.closed,
                    },
                    None => StreamInfo {
                        tail_index: -1,
                        done: false,
                    },
                },
            )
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
            let state = self.state.lock();
            if let Some(record) = state.runs.get(run_id)
                && record.run.expired_at.is_some()
            {
                return Err(WorldError::StreamExpired {
                    run_id: run_id.to_string(),
                    name: name.to_string(),
                });
            }
            Ok(
                match state.streams.get(&(run_id.to_string(), name.to_string())) {
                    Some(stream) => StreamChunks {
                        chunks: stream
                            .chunks
                            .iter()
                            .skip(start_index as usize)
                            .take(limit)
                            .cloned()
                            .collect(),
                        start_index,
                        done: stream.closed && start_index as usize + limit >= stream.chunks.len(),
                    },
                    None => StreamChunks {
                        chunks: Vec::new(),
                        start_index,
                        done: false,
                    },
                },
            )
        })
    }

    fn list_streams<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        Box::pin(async move {
            let state = self.state.lock();
            Ok(state
                .streams
                .keys()
                .filter(|(id, _)| id == run_id)
                .map(|(_, name)| name.clone())
                .collect())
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
            let mut state = self.state.lock();
            let mut claimed = Vec::new();
            for record in state.runs.values_mut() {
                if claimed.len() >= limit {
                    break;
                }
                if record.run.is_terminal() || record.run.expired_at.is_some() {
                    continue;
                }
                if deployment_id.is_some_and(|id| record.run.deployment_id != id) {
                    continue;
                }
                // Due when its wake time passed, or when a worker died holding it (a lapsed
                // lease is a crashed attempt that must be recovered).
                let lease_lapsed = record
                    .lease
                    .as_ref()
                    .is_some_and(|(_, _, expires)| *expires <= now);
                let woken = record.wake_at.is_some_and(|at| at <= now);
                if record
                    .lease
                    .as_ref()
                    .is_some_and(|(_, _, expires)| *expires > now)
                {
                    continue;
                }
                if !woken && !lease_lapsed {
                    continue;
                }
                let expires_at = now + chrono::Duration::milliseconds(lease_ms);
                let generation = crate::ids::create_worker_id();
                record.lease = Some((worker_id.to_string(), generation.clone(), expires_at));
                record.wake_at = None;
                claimed.push(RunLease {
                    run_id: record.run.run_id.clone(),
                    worker_id: worker_id.to_string(),
                    generation,
                    expires_at,
                });
            }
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
            let mut state = self.state.lock();
            let record = state
                .runs
                .get_mut(run_id)
                .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
            if record.run.is_terminal() || record.run.expired_at.is_some() {
                return Ok(None);
            }
            if record
                .lease
                .as_ref()
                .is_some_and(|(owner, _, expires)| owner != worker_id && *expires > now)
            {
                return Ok(None);
            }
            let expires_at = now + chrono::Duration::milliseconds(lease_ms);
            let generation = record
                .lease
                .as_ref()
                .filter(|(_, _, expires)| *expires > now)
                .map(|(_, generation, _)| generation.clone())
                .unwrap_or_else(crate::ids::create_worker_id);
            record.lease = Some((worker_id.to_string(), generation.clone(), expires_at));
            record.wake_at = None;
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
            let mut state = self.state.lock();
            let now = now.max(self.clock.now());
            let Some(record) = state.runs.get_mut(run_id) else {
                return Ok(false);
            };
            match &mut record.lease {
                Some((owner, current_generation, expires))
                    if owner == worker_id
                        && current_generation == generation
                        && !generation.is_empty()
                        && *expires > now =>
                {
                    *expires = now + chrono::Duration::milliseconds(lease_ms);
                    Ok(true)
                }
                _ => Ok(false),
            }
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
            let now = self.clock.now();
            let due = {
                let mut state = self.state.lock();
                let Some(record) = state.runs.get_mut(run_id) else {
                    return Ok(());
                };
                if !record
                    .lease
                    .as_ref()
                    .is_some_and(|(owner, current_generation, _)| {
                        owner == worker_id
                            && current_generation == generation
                            && !generation.is_empty()
                    })
                {
                    return Err(WorldError::ExecutionOwnershipLost);
                }
                record.lease = None;
                // Events the worker never saw mean the run must run again right away.
                record.wake_at = if record.run.event_count > seen_event_count {
                    Some(now)
                } else {
                    wake_at
                };
                record.wake_at.is_some_and(|at| at <= now)
            };
            if due {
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
            {
                let mut state = self.state.lock();
                let record = state
                    .runs
                    .get_mut(run_id)
                    .ok_or_else(|| WorldError::RunNotFound(run_id.to_string()))?;
                record.wake_at = Some(record.wake_at.map_or(at, |current| current.min(at)));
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
            let state = self.state.lock();
            let mut due: Vec<(DateTime<Utc>, String)> = state
                .runs
                .values()
                .filter(|record| record.run.expired_at.is_none())
                .filter_map(|record| {
                    record
                        .run
                        .retention_expires_at
                        .filter(|at| *at <= now)
                        .map(|at| (at, record.run.run_id.clone()))
                })
                .collect();
            due.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            due.truncate(limit);
            Ok(due.into_iter().map(|(_, id)| id).collect())
        })
    }

    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let mut state = self.state.lock();
            purge_run_payloads(&mut state, run_id, now);
            Ok(())
        })
    }

    fn subscribe(&self) -> broadcast::Receiver<StoreNotice> {
        self.notices.subscribe()
    }
}
