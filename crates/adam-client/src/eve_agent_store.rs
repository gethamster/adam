//! The framework-agnostic eve frontend session store (`client/eve-agent-store.ts`,
//! `client/eve-agent-store-state.ts`, `client/eve-agent-store-helpers.ts`).
//!
//! `AgentStore` follows the `useSyncExternalStore` shape eve's own store is built around:
//! [`AgentStore::subscribe`] registers a plain notification callback (no payload) and
//! [`AgentStore::snapshot`] reads the current, immutable [`EveAgentStoreSnapshot`] published by
//! the last state change. A Leptos `use_agent` hook wraps exactly this pair, the same way eve's
//! React/Vue/Svelte hooks wrap the TS store.
//!
//! The port is structural: one [`SessionEventStream`] per session feeds every server event into
//! the projection through its `on_event` callback (`#acceptServerEvent`), and turns only read
//! short-lived [`crate::session_event_stream::SessionEventReader`]s to find their boundary
//! (`consumeMessageResponse(response, reader)`). The store owns speculative session creation
//! ([`AgentStore::prewarm`]), resumption of an attached session ([`AgentStore::resume`]),
//! steering follow-ups, `prepareSend`/lifecycle callbacks ([`AgentStore::set_callbacks`]), and
//! the framework attach/detach lifecycle ([`attach_eve_agent_store`]/[`detach_eve_agent_store`]).
//!
//! Where eve's promises start running when created, the Rust store spawns the shared work it
//! must not tie to one caller (prewarm, resume) onto [`crate::spawn_compat`], and hands every
//! caller a clone of one shared future — so two `prewarm()` calls share one creation request,
//! and a send can wait for a prewarm it did not start. `send`/`respond`/`cancel` stay ordinary
//! futures driven by their caller.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use adam_protocol::command_results::{
    CancelTurnResult, EndSessionResult, SessionMaintenanceResult,
};
use adam_protocol::input::InputResponse;
use adam_protocol::message::{StreamEvent, StreamEventBody};
use adam_protocol::user_content::UserContent;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, StreamExt};

use crate::cancel::CancelSignal;
use crate::client::SessionContext;
use crate::eve_agent_projection::EveAgentProjection;
use crate::eve_agent_store_helpers::{is_settled_session_tail, to_terminal_stream_failure_error};
use crate::message_response::MessageResponse;
use crate::open_stream::OpenStreamError;
use crate::optimistic_message_submissions::{OptimisticMessageSubmissions, SubmissionSettlement};
use crate::reducer::{ClientInputRespondedEvent, EveAgentReducer, EveAgentReducerEvent};
use crate::session::{ClientSession, SessionError};
use crate::session_controls::{CancelOptions, EndOptions};
use crate::session_event_stream::{
    Latch, SessionEventReader, SessionEventStream, SessionEventStreamOptions, SharedStreamError,
    StreamTransportOptions, reader_as_event_stream,
};
use crate::session_utils::{CurrentWork, PendingAuthorizations, WaitingOn, WorkProjection};
use crate::transport::TransportError;
use crate::types::{
    ClientSessionState, CreateSessionOptions, RespondTurnOptions, SendTurnOptions, SendTurnPayload,
    TurnPolicy,
};

/// Lifecycle state of an eve frontend session store: `Ready` (idle), `Resuming` (checking an
/// attached session for continuation), `Submitted` (turn sent, awaiting the first event),
/// `Streaming` (events arriving), and `Error` (session creation, streaming, resume, or a turn
/// failed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EveAgentStoreStatus {
    Ready,
    Resuming,
    Submitted,
    Streaming,
    Error,
}

/// Immutable projected state of an eve frontend session store.
#[derive(Clone)]
pub struct EveAgentStoreSnapshot<TData> {
    /// Typed native work, independent of transport readiness and optimistic submissions.
    pub work: CurrentWork,
    pub data: TData,
    /// The latest session creation, stream, resume, or turn failure's message.
    pub error: Option<String>,
    pub events: Vec<StreamEvent>,
    pub session: Option<ClientSessionState>,
    pub status: EveAgentStoreStatus,
}

/// Prepares one outbound turn immediately before the client sends it, for example to attach
/// fresh one-turn page state through `client_context` (`PrepareSend`).
pub type PrepareSend =
    Arc<dyn Fn(SendTurnPayload) -> BoxFuture<'static, SendTurnPayload> + Send + Sync>;

/// Hooks invoked during session creation and turn processing (`EveAgentStoreCallbacks`). The
/// observation callbacks do not alter execution; `prepare_send` may replace the outbound turn.
pub struct EveAgentStoreCallbacks<TData> {
    pub on_error: Option<Arc<dyn Fn(&StoreError) + Send + Sync>>,
    pub on_event: Option<Arc<dyn Fn(&StreamEvent) + Send + Sync>>,
    pub on_finish: Option<Arc<dyn Fn(&EveAgentStoreSnapshot<TData>) + Send + Sync>>,
    pub on_session_change: Option<Arc<dyn Fn(Option<&ClientSessionState>) + Send + Sync>>,
    pub prepare_send: Option<PrepareSend>,
}

impl<TData> Default for EveAgentStoreCallbacks<TData> {
    fn default() -> Self {
        Self {
            on_error: None,
            on_event: None,
            on_finish: None,
            on_session_change: None,
            prepare_send: None,
        }
    }
}

impl<TData> Clone for EveAgentStoreCallbacks<TData> {
    fn clone(&self) -> Self {
        Self {
            on_error: self.on_error.clone(),
            on_event: self.on_event.clone(),
            on_finish: self.on_finish.clone(),
            on_session_change: self.on_session_change.clone(),
            prepare_send: self.prepare_send.clone(),
        }
    }
}

/// Configuration for constructing an eve frontend session store (`EveAgentStoreInit`). Pass
/// either nothing (the store owns its session, created on first send or `prewarm()`), an
/// `initial_session` cursor for the store to attach, or an existing external `session`. Saved
/// events must be an ordered prefix of the same session stream.
pub struct EveAgentStoreInit {
    /// Create the store-owned session as soon as a framework attaches the store.
    pub prewarm: bool,
    /// An external session; the store never creates or clears it.
    pub session: Option<ClientSession>,
    /// A store-owned session to attach (`client.sessions.attach(...)`).
    pub initial_session: Option<ClientSessionState>,
    /// Ordered prefix of the session stream used to rehydrate projected state.
    pub initial_events: Vec<StreamEvent>,
    /// Project a submitted user message before the server confirms it (default: true).
    pub optimistic: bool,
}

impl Default for EveAgentStoreInit {
    fn default() -> Self {
        Self {
            prewarm: false,
            session: None,
            initial_session: None,
            initial_events: Vec::new(),
            optimistic: true,
        }
    }
}

/// A store operation's failure. Cloneable, because a shared `prewarm()`/`resume()` settles
/// every caller with the same outcome.
#[derive(Clone, Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Session(Arc<SessionError>),
    /// eve's `AbortError`.
    #[error("{0}")]
    Aborted(String),
    /// Any other failure, carrying eve's message.
    #[error("{0}")]
    Failed(String),
    /// Mirrors eve's `#sendFollowUp` guard message verbatim.
    #[error(
        "eve session is already processing a turn. Send a message with turnPolicy: \"steer\" to guide it at the next boundary."
    )]
    TurnInProgress,
    /// Mirrors eve's `#sendFollowUp` guard for a prepared follow-up that no longer steers.
    #[error("An in-flight follow-up requires a message with turnPolicy: \"steer\".")]
    RespondCannotSteer,
}

impl StoreError {
    /// `isAbortError`.
    pub fn is_abort(&self) -> bool {
        match self {
            StoreError::Aborted(_) => true,
            StoreError::Session(error) => matches!(
                error.as_ref(),
                SessionError::Transport(TransportError::Aborted)
                    | SessionError::Control(
                        crate::session_controls::SessionControlError::Transport(
                            TransportError::Aborted
                        )
                    )
            ),
            _ => false,
        }
    }

    fn aborted() -> Self {
        StoreError::Aborted("This operation was aborted".into())
    }
}

impl From<SessionError> for StoreError {
    fn from(value: SessionError) -> Self {
        StoreError::Session(Arc::new(value))
    }
}

impl From<SharedStreamError> for StoreError {
    fn from(value: SharedStreamError) -> Self {
        match value {
            SharedStreamError::Aborted(message) => StoreError::Aborted(message.to_string()),
            SharedStreamError::Failed(message) => StoreError::Failed(message.to_string()),
        }
    }
}

impl From<OpenStreamError> for StoreError {
    fn from(value: OpenStreamError) -> Self {
        match value {
            OpenStreamError::Aborted => StoreError::aborted(),
            other => StoreError::Failed(other.to_string()),
        }
    }
}

impl From<crate::session_controls::SessionControlError> for StoreError {
    fn from(value: crate::session_controls::SessionControlError) -> Self {
        SessionError::Control(value).into()
    }
}

type SharedOutcome = Shared<BoxFuture<'static, Result<(), StoreError>>>;
type BoxedReducer<TData> = Box<dyn EveAgentReducer<TData> + Send + Sync>;

/// eve's `EventDeduper.admit`: events persisted before stream version 20 carry no id and are
/// always admitted; otherwise an id is admitted once.
fn admit_event(seen: &mut HashSet<String>, event: &StreamEvent) -> bool {
    match event.id() {
        None => true,
        Some(id) => seen.insert(id.to_string()),
    }
}

/// `"data" in event && "turnId" in event.data`.
fn has_turn_id(event: &StreamEvent) -> bool {
    serde_json::to_value(&event.body)
        .ok()
        .and_then(|value| value.get("data").map(|data| data.get("turnId").is_some()))
        .unwrap_or(false)
}

/// `waitWithSignal`: aborts a caller's wait without cancelling shared work owned by the store.
async fn wait_with_signal<T>(
    future: impl std::future::Future<Output = T>,
    signal: Option<&CancelSignal>,
) -> Result<T, StoreError> {
    let Some(signal) = signal else {
        return Ok(future.await);
    };
    if signal.is_cancelled() {
        return Err(StoreError::aborted());
    }
    let cancelled = signal.cancelled();
    futures::pin_mut!(future, cancelled);
    match futures::future::select(future, cancelled).await {
        futures::future::Either::Left((value, _)) => Ok(value),
        futures::future::Either::Right(_) => Err(StoreError::aborted()),
    }
}

/// One cooperative yield, standing in for the microtask boundary of an `await` on a plain value.
#[derive(Default)]
struct YieldNow {
    yielded: bool,
}

impl std::future::Future for YieldNow {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.yielded {
            return std::task::Poll::Ready(());
        }
        self.yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

/// `signal?.throwIfAborted()`.
fn throw_if_aborted(signal: Option<&CancelSignal>) -> Result<(), StoreError> {
    if signal.is_some_and(CancelSignal::is_cancelled) {
        return Err(StoreError::aborted());
    }
    Ok(())
}

/// `createAbortSignal`.
fn create_abort_signal(first: Option<&CancelSignal>, second: &CancelSignal) -> CancelSignal {
    match first {
        Some(first) => CancelSignal::any([first.clone(), second.clone()]),
        None => second.clone(),
    }
}

fn with_signal(payload: SendTurnPayload, signal: CancelSignal) -> SendTurnPayload {
    match payload {
        SendTurnPayload::Message {
            message,
            mut options,
        } => {
            options.signal = Some(signal);
            SendTurnPayload::Message { message, options }
        }
        SendTurnPayload::InputResponses {
            input_responses,
            mut options,
        } => {
            options.signal = Some(signal);
            SendTurnPayload::InputResponses {
                input_responses,
                options,
            }
        }
    }
}

fn transport_options(options: &SendTurnOptions) -> StreamTransportOptions {
    StreamTransportOptions {
        headers: options.headers.clone(),
        stream_reconnect_policy: options.stream_reconnect_policy.clone(),
    }
}

/// How an [`ActiveTurn`] cancels (`createActiveTurn(cancel)`).
enum TurnCancel {
    /// A submitted turn: cancel through its response, or the session once steered.
    Submit,
    /// A resumed turn: cancel the session's active turn.
    Session(ClientSession),
}

#[derive(Default)]
struct TurnCounters {
    accepted_follow_ups: u64,
    received_follow_ups: u64,
    received_follow_up_events: Vec<(StreamEvent, u64)>,
    follow_up_submission_ids: HashSet<String>,
    follow_up_dispatches: u64,
}

/// `ActiveTurn`.
struct ActiveTurn {
    abort: CancelSignal,
    cancel: TurnCancel,
    counters: Mutex<TurnCounters>,
    dispatches_idle: tokio::sync::Notify,
    response: Latch<Result<Option<Arc<MessageResponse>>, StoreError>>,
    completion: Latch<()>,
}

impl ActiveTurn {
    fn new(cancel: TurnCancel) -> Arc<Self> {
        Arc::new(Self {
            abort: CancelSignal::new(),
            cancel,
            counters: Mutex::new(TurnCounters::default()),
            dispatches_idle: tokio::sync::Notify::new(),
            response: Latch::default(),
            completion: Latch::default(),
        })
    }

    fn counters(&self) -> MutexGuard<'_, TurnCounters> {
        self.counters.lock().unwrap()
    }

    /// `turn.receivedFollowUps += turn.receivedFollowUpEvents.get(event) ?? 0; delete(event)`.
    fn receive(&self, event: &StreamEvent) {
        let mut counters = self.counters();
        if let Some(index) = counters
            .received_follow_up_events
            .iter()
            .position(|(candidate, _)| candidate == event)
        {
            let (_, count) = counters.received_follow_up_events.remove(index);
            counters.received_follow_ups += count;
        }
    }

    fn follow_ups_settled(&self) -> bool {
        let counters = self.counters();
        counters.received_follow_ups >= counters.accepted_follow_ups
    }

    /// `while (turn.followUpDispatches.size > 0) await Promise.allSettled(...)`.
    async fn dispatches_settled(&self) {
        loop {
            let notified = self.dispatches_idle.notified();
            futures::pin_mut!(notified);
            notified.as_mut().enable();
            if self.counters().follow_up_dispatches == 0 {
                return;
            }
            notified.await;
        }
    }

    fn finish_dispatch(&self) {
        let mut counters = self.counters();
        counters.follow_up_dispatches -= 1;
        if counters.follow_up_dispatches == 0 {
            drop(counters);
            self.dispatches_idle.notify_waiters();
        }
    }
}

/// `followSteeredTurns`: keeps reading until every accepted steering follow-up has arrived.
async fn follow_steered_turns(
    turn: &ActiveTurn,
    reader: &mut SessionEventReader,
    is_active: impl Fn() -> bool,
) -> Result<(), StoreError> {
    turn.dispatches_settled().await;
    if turn.follow_ups_settled() {
        return Ok(());
    }
    while let Some(item) = reader.next().await {
        let event = item?;
        if !is_active() {
            return Ok(());
        }
        turn.receive(&event);
        if event.is_current_turn_boundary_event() {
            turn.dispatches_settled().await;
            if turn.follow_ups_settled() {
                return Ok(());
            }
        }
    }
    Ok(())
}

enum ControlTarget {
    Session(ClientSession),
    Prewarm(SharedOutcome),
    Submitted(Arc<ActiveTurn>),
    Absent,
}

struct ControlSession {
    session: ClientSession,
    generation: u64,
    signal: CancelSignal,
}

struct ModernSource {
    session: Option<crate::delivery_session::DeliverySession>,
    projection: Option<adam_protocol::delivery_projection::DeliveryProjection>,
    reads: Vec<adam_protocol::session_lines::MaterializedSessionLine>,
    follower: Option<CancelSignal>,
    terminal: bool,
    caught_up: bool,
    pending: HashSet<String>,
    error: Option<String>,
    uncertain: Option<crate::delivery_session::DeliveryDispatchError>,
    stream_reconnect_policy: Option<crate::open_stream::StreamReconnectPolicy>,
    stream_headers: Option<Vec<(String, String)>>,
}

struct Core<TData> {
    modern: Option<ModernSource>,
    attached: bool,
    stream: Option<SessionEventStream>,
    pending_authorizations: PendingAuthorizations,
    work: WorkProjection,
    projection: EveAgentProjection<TData, BoxedReducer<TData>>,
    submissions: OptimisticMessageSubmissions,
    seen_event_ids: HashSet<String>,
    active_turn: Option<Arc<ActiveTurn>>,
    callbacks: EveAgentStoreCallbacks<TData>,
    error: Option<StoreError>,
    events: Vec<StreamEvent>,
    prewarm_generation: u64,
    /// Bound to the same generation as reset/detach, including controls awaiting creation.
    lifetime_signal: CancelSignal,
    /// The shared in-flight `prewarm()`, tagged so it clears only itself once settled.
    prewarm: Option<(u64, SharedOutcome)>,
    prewarm_signal: Option<CancelSignal>,
    /// The shared in-flight `resume()`, tagged the same way.
    resume: Option<(u64, SharedOutcome)>,
    next_operation_id: u64,
    session: Option<ClientSession>,
    snapshot: EveAgentStoreSnapshot<TData>,
    status: EveAgentStoreStatus,
}

impl<TData: Clone> Core<TData> {
    fn create_snapshot(&self) -> EveAgentStoreSnapshot<TData> {
        EveAgentStoreSnapshot {
            work: self.work.snapshot(),
            data: self.projection.data().clone(),
            error: self.error.as_ref().map(ToString::to_string),
            events: self.events.clone(),
            session: self.session.as_ref().map(ClientSession::state),
            status: self.status,
        }
    }

    fn is_active_turn(&self, turn: &Arc<ActiveTurn>) -> bool {
        self.active_turn
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, turn))
    }

    fn session_state(&self) -> Option<ClientSessionState> {
        self.session.as_ref().map(ClientSession::state)
    }

    /// `#handleReconciliation`.
    fn handle_reconciliation(&mut self, reconciliation: Option<SubmissionSettlement>) -> bool {
        let Some(reconciliation) = reconciliation else {
            return false;
        };
        let (already_projected, event, ids) = match reconciliation {
            SubmissionSettlement::Received(received) => {
                (received.already_projected, received.event, received.ids)
            }
            SubmissionSettlement::Terminal {
                already_projected,
                event,
                ids,
            } => (already_projected, event, ids),
        };
        if let Some(turn) = &self.active_turn {
            let mut counters = turn.counters();
            let followed = ids
                .iter()
                .filter(|id| counters.follow_up_submission_ids.remove(*id))
                .count() as u64;
            if followed > 0 {
                if already_projected {
                    counters.received_follow_ups += followed;
                } else if let Some(entry) = counters
                    .received_follow_up_events
                    .iter_mut()
                    .find(|(seen, _)| *seen == event)
                {
                    entry.1 += followed;
                } else {
                    counters.received_follow_up_events.push((event, followed));
                }
            }
        }
        true
    }

    /// `#resetPrewarm`.
    fn reset_prewarm(&mut self) {
        if let Some(modern) = &mut self.modern
            && let Some(follower) = modern.follower.take()
        {
            follower.cancel();
        }
        self.prewarm_generation += 1;
        self.lifetime_signal.cancel();
        self.lifetime_signal = CancelSignal::new();
        if let Some(signal) = self.prewarm_signal.take() {
            signal.cancel();
        }
        self.prewarm = None;
    }
}

/// Framework-agnostic eve frontend session store (`EveAgentStore`).
pub struct AgentStore<TData: Clone + Send + Sync + 'static> {
    context: SessionContext,
    auto_prewarm: bool,
    external_session: bool,
    core: Mutex<Core<TData>>,
    subscribers: Mutex<Vec<(u64, Arc<dyn Fn() + Send + Sync>)>>,
    next_id: AtomicU64,
    command_queue: futures::lock::Mutex<()>,
}

impl<TData: Clone + Send + Sync + 'static> AgentStore<TData> {
    pub fn new(
        context: SessionContext,
        reducer: impl EveAgentReducer<TData> + Send + Sync + 'static,
        init: EveAgentStoreInit,
    ) -> Arc<Self> {
        let boxed: BoxedReducer<TData> = Box::new(reducer);
        // Seed the deduper from the saved log so a live stream that replays the same prefix
        // does not double-apply it.
        let mut seen_event_ids = HashSet::new();
        let mut pending_authorizations = PendingAuthorizations::default();
        let mut work = WorkProjection::default();
        let mut initial_events = Vec::new();
        for event in init.initial_events {
            if admit_event(&mut seen_event_ids, &event) {
                pending_authorizations.update(&event);
                work.observe(&event.body);
                initial_events.push(event.clone());
            }
        }
        let projection = EveAgentProjection::new(
            boxed,
            initial_events
                .iter()
                .cloned()
                .map(EveAgentReducerEvent::Server)
                .collect(),
        );
        let external_session = init.session.is_some();
        let session = init.session.or_else(|| {
            init.initial_session
                .map(|state| ClientSession::from_state(context.clone(), state))
        });
        let snapshot = EveAgentStoreSnapshot {
            work: work.snapshot(),
            data: projection.data().clone(),
            error: None,
            events: initial_events.clone(),
            session: session.as_ref().map(ClientSession::state),
            status: EveAgentStoreStatus::Ready,
        };
        let core = Core {
            modern: None,
            attached: false,
            stream: None,
            pending_authorizations,
            work,
            projection,
            submissions: OptimisticMessageSubmissions::new(init.optimistic),
            seen_event_ids,
            active_turn: None,
            callbacks: EveAgentStoreCallbacks::default(),
            error: None,
            events: initial_events,
            prewarm_generation: 0,
            lifetime_signal: CancelSignal::new(),
            prewarm: None,
            prewarm_signal: None,
            resume: None,
            next_operation_id: 0,
            session,
            snapshot,
            status: EveAgentStoreStatus::Ready,
        };
        Arc::new(Self {
            context,
            auto_prewarm: init.prewarm,
            external_session,
            core: Mutex::new(core),
            subscribers: Mutex::new(Vec::new()),
            next_id: AtomicU64::new(0),
            command_queue: futures::lock::Mutex::new(()),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Core<TData>> {
        self.core.lock().unwrap()
    }

    /// The snapshot published by the last state change.
    pub fn snapshot(&self) -> EveAgentStoreSnapshot<TData> {
        self.lock().snapshot.clone()
    }

    /// Replaces the lifecycle callbacks and `prepare_send` hook (`setCallbacks`).
    pub fn set_callbacks(&self, callbacks: EveAgentStoreCallbacks<TData>) {
        self.lock().callbacks = callbacks;
    }

    /// Registers a notification callback, called after every published state change. Returns a
    /// subscription id for [`AgentStore::unsubscribe`].
    pub fn subscribe(&self, callback: impl Fn() + Send + Sync + 'static) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        self.subscribers
            .lock()
            .unwrap()
            .push((id, Arc::new(callback)));
        id
    }

    pub fn unsubscribe(&self, id: u64) {
        self.subscribers
            .lock()
            .unwrap()
            .retain(|(candidate, _)| *candidate != id);
    }

    fn callbacks(&self) -> EveAgentStoreCallbacks<TData> {
        self.lock().callbacks.clone()
    }

    /// `#publish`: refreshes the snapshot and notifies every subscriber (outside the lock, so a
    /// subscriber may read [`AgentStore::snapshot`]).
    fn publish(&self) {
        {
            let mut core = self.lock();
            core.snapshot = core.create_snapshot();
        }
        let subscribers: Vec<Arc<dyn Fn() + Send + Sync>> = self
            .subscribers
            .lock()
            .unwrap()
            .iter()
            .map(|(_, callback)| callback.clone())
            .collect();
        for callback in subscribers {
            callback();
        }
    }

    fn report_session_change(&self) {
        let (callback, state) = {
            let core = self.lock();
            (
                core.callbacks.on_session_change.clone(),
                core.session_state(),
            )
        };
        if let Some(callback) = callback {
            callback(state.as_ref());
        }
    }

    fn report_error(&self, error: &StoreError) {
        if let Some(callback) = self.callbacks().on_error {
            callback(error);
        }
    }

    fn is_active_turn(&self, turn: &Arc<ActiveTurn>) -> bool {
        self.lock().is_active_turn(turn)
    }

    /// Creates this store's owned session without starting a turn (`prewarm()`). Concurrent
    /// calls share one creation request; the work runs whether or not the future is awaited.
    pub fn prewarm(self: &Arc<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        let mut core = self.lock();
        if let Some((_, prewarm)) = &core.prewarm {
            return prewarm.clone().boxed();
        }
        if core.session.is_some() || self.external_session {
            return futures::future::ready(Ok(())).boxed();
        }
        if let Some(turn) = core.active_turn.clone() {
            return async move {
                match turn.response.wait().await? {
                    Some(_) => Ok(()),
                    None => Err(StoreError::Aborted("Session creation was aborted.".into())),
                }
            }
            .boxed();
        }

        let generation = core.prewarm_generation;
        let id = core.next_operation_id;
        core.next_operation_id += 1;
        let signal = CancelSignal::new();
        core.prewarm_signal = Some(signal.clone());
        let store = self.clone();
        let work = async move {
            let outcome = store.run_prewarm(generation, signal).await;
            // eve clears `#prewarmPromise` as soon as it settles, before any awaiter resumes.
            let mut core = store.lock();
            if core
                .prewarm
                .as_ref()
                .is_some_and(|(current, _)| *current == id)
            {
                core.prewarm = None;
                core.prewarm_signal = None;
            }
            outcome
        }
        .boxed()
        .shared();
        core.prewarm = Some((id, work.clone()));
        drop(core);
        let driver = work.clone();
        crate::spawn_compat::spawn_detached(async move {
            let _ = driver.await;
        });
        work.boxed()
    }

    /// The body of eve's `prewarm()` promise.
    async fn run_prewarm(
        self: &Arc<Self>,
        generation: u64,
        signal: CancelSignal,
    ) -> Result<(), StoreError> {
        let created = ClientSession::prewarm(
            self.context.clone(),
            CreateSessionOptions {
                signal: Some(signal),
                headers: None,
            },
        )
        .await;
        match created {
            Ok(session) => {
                {
                    let mut core = self.lock();
                    if generation != core.prewarm_generation {
                        return Ok(());
                    }
                    core.session = Some(session);
                    core.error = None;
                    if core.status == EveAgentStoreStatus::Error {
                        core.status = EveAgentStoreStatus::Ready;
                    }
                }
                self.report_session_change();
                self.publish();
                self.ensure_stream(None, None)?;
                Ok(())
            }
            Err(error) => {
                let error = StoreError::from(error);
                let report = {
                    let mut core = self.lock();
                    let report = generation == core.prewarm_generation
                        && core.active_turn.is_none()
                        && core.error.is_none();
                    if report {
                        core.error = Some(error.clone());
                        core.status = EveAgentStoreStatus::Error;
                    }
                    report
                };
                if report {
                    self.report_error(&error);
                    self.publish();
                }
                Err(error)
            }
        }
    }

    /// Sends a message, creating the session first if this store has none yet. While a turn is
    /// in flight, a `turn_policy: Steer` message guides it at its next boundary; anything else
    /// rejects with [`StoreError::TurnInProgress`]. Turn failures do not reject: they are
    /// published as `status: Error` with the error on the snapshot, as in eve.
    pub async fn send(
        self: &Arc<Self>,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<(), StoreError> {
        let prepare = self.callbacks().prepare_send;
        self.submit(SendTurnPayload::Message { message, options }, prepare)
            .await
    }

    /// Answers pending HITL input requests (eve's `send({ inputResponses })`).
    pub async fn respond(
        self: &Arc<Self>,
        responses: Vec<InputResponse>,
        options: RespondTurnOptions,
    ) -> Result<(), StoreError> {
        let prepare = self.callbacks().prepare_send;
        self.submit(
            SendTurnPayload::InputResponses {
                input_responses: responses,
                options,
            },
            prepare,
        )
        .await
    }

    fn submit(
        self: &Arc<Self>,
        input: SendTurnPayload,
        prepare: Option<PrepareSend>,
    ) -> BoxFuture<'static, Result<(), StoreError>> {
        let store = self.clone();
        async move { store.submit_inner(input, prepare).await }.boxed()
    }

    async fn submit_inner(
        self: &Arc<Self>,
        input: SendTurnPayload,
        prepare: Option<PrepareSend>,
    ) -> Result<(), StoreError> {
        let active = {
            let core = self.lock();
            if core.active_turn.is_some() && core.status == EveAgentStoreStatus::Resuming {
                return Err(StoreError::Failed("eve session is resuming.".into()));
            }
            core.active_turn.clone()
        };
        if let Some(turn) = active {
            return self.send_follow_up(turn, input, prepare).await;
        }

        let turn = ActiveTurn::new(TurnCancel::Submit);
        {
            let mut core = self.lock();
            core.active_turn = Some(turn.clone());
            core.error = None;
            core.status = EveAgentStoreStatus::Submitted;
        }
        self.publish();

        let mut reader: Option<SessionEventReader> = None;
        let outcome = self
            .run_submitted_turn(&turn, input, prepare, &mut reader)
            .await;
        if let Err(error) = &outcome {
            turn.response.set(Err(error.clone()));
        }
        if let Err(error) = outcome
            && self.is_active_turn(&turn)
        {
            if error.is_abort() {
                let mut core = self.lock();
                core.status = EveAgentStoreStatus::Ready;
                let Core {
                    submissions,
                    projection,
                    ..
                } = &mut *core;
                submissions.fail(projection, &error.to_string(), None);
            } else {
                let (reported, error) = {
                    let mut core = self.lock();
                    let reported = core.error.is_some();
                    let error = core.error.get_or_insert(error).clone();
                    core.status = EveAgentStoreStatus::Error;
                    let Core {
                        submissions,
                        projection,
                        ..
                    } = &mut *core;
                    submissions.fail(projection, &error.to_string(), None);
                    (reported, error)
                };
                if !reported {
                    self.report_error(&error);
                }
            }
        }
        if let Some(reader) = reader {
            reader.dispose();
        }
        self.finish_turn(&turn);
        Ok(())
    }

    /// The `try` body of eve's `#submit`.
    async fn run_submitted_turn(
        self: &Arc<Self>,
        turn: &Arc<ActiveTurn>,
        input: SendTurnPayload,
        prepare: Option<PrepareSend>,
        reader_slot: &mut Option<SessionEventReader>,
    ) -> Result<(), StoreError> {
        let prepared = match prepare {
            // eve awaits the unprepared input too, which yields once before dispatching.
            None => {
                YieldNow::default().await;
                input
            }
            Some(prepare) => {
                let signal = create_abort_signal(input.options().signal.as_ref(), &turn.abort);
                wait_with_signal(prepare(input), Some(&signal)).await?
            }
        };
        if !self.is_active_turn(turn) {
            return Ok(());
        }

        let submission_id = {
            let mut core = self.lock();
            let start = core.events.len();
            let now = self.context.sleeper.now_millis();
            let Core {
                submissions,
                projection,
                ..
            } = &mut *core;
            submissions.submit(projection, &prepared, start, now)
        };
        self.project_input_responses(&prepared);
        self.publish();

        let signal = create_abort_signal(prepared.options().signal.as_ref(), &turn.abort);
        let (response, reader) = self.dispatch_turn(with_signal(prepared, signal)).await?;
        *reader_slot = Some(reader.clone());

        if !self.is_active_turn(turn) {
            return Ok(());
        }
        turn.response.set(Ok(Some(response.clone())));

        let reconciled = {
            let mut core = self.lock();
            let events = core.events.clone();
            let Core {
                submissions,
                projection,
                ..
            } = &mut *core;
            let reconciliation = submissions.correlate_outcome(
                projection,
                submission_id.as_deref(),
                response.delivery_id.as_deref(),
                &events,
            );
            core.handle_reconciliation(reconciliation)
        };
        if reconciled {
            self.publish();
        }

        let mut gated = response.consume(reader_as_event_stream(reader.clone()));
        while let Some(item) = gated.next().await {
            let event = item?;
            if !self.is_active_turn(turn) {
                return Ok(());
            }
            turn.receive(&event);
        }
        if !self.is_active_turn(turn) {
            return Ok(());
        }

        let mut reader = reader;
        let store = self.clone();
        let active = turn.clone();
        follow_steered_turns(turn, &mut reader, move || store.is_active_turn(&active)).await?;
        if !self.is_active_turn(turn) {
            return Ok(());
        }
        let mut core = self.lock();
        core.status = if core.error.is_none() {
            EveAgentStoreStatus::Ready
        } else {
            EveAgentStoreStatus::Error
        };
        Ok(())
    }

    /// Replays this store's attached durable session and follows an in-flight turn
    /// (`resume()`). Concurrent calls share one resume.
    pub fn resume(self: &Arc<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        let id = {
            let mut core = self.lock();
            if let Some((_, resume)) = &core.resume {
                return resume.clone().boxed();
            }
            let id = core.next_operation_id;
            core.next_operation_id += 1;
            id
        };
        match self.start_resume(id) {
            Err(error) => futures::future::ready(Err(error)).boxed(),
            Ok(work) => work.boxed(),
        }
    }

    /// `#resume`: runs its synchronous prefix now and the rest on a spawned task. The returned
    /// future settles once that task has finished.
    fn start_resume(self: &Arc<Self>, id: u64) -> Result<SharedOutcome, StoreError> {
        let (session, turn) = {
            let mut core = self.lock();
            if matches!(
                core.status,
                EveAgentStoreStatus::Resuming
                    | EveAgentStoreStatus::Streaming
                    | EveAgentStoreStatus::Submitted
            ) {
                return Err(StoreError::Failed(
                    "eve session is already processing a turn.".into(),
                ));
            }
            let Some(session) = core.session.clone() else {
                return Err(StoreError::Failed(
                    "An eve session is required before resuming.".into(),
                ));
            };
            let turn = ActiveTurn::new(TurnCancel::Session(session.clone()));
            core.active_turn = Some(turn.clone());
            turn.response.set(Ok(None));
            core.error = None;
            core.status = EveAgentStoreStatus::Resuming;
            (session, turn)
        };
        self.publish();

        let start_index = {
            let core = self.lock();
            let stream_index = session.state().stream_index;
            if core.events.len() as i64 == stream_index {
                stream_index
            } else {
                0
            }
        };
        let prepared = self.ensure_stream(None, Some(start_index)).map(|stream| {
            let reader = stream.subscribe(Some(turn.abort.clone()));
            (stream, reader)
        });

        let (done_tx, done_rx) = futures::channel::oneshot::channel::<()>();
        let work = async move {
            let _ = done_rx.await;
            Ok(())
        }
        .boxed()
        .shared();
        self.lock().resume = Some((id, work.clone()));

        let store = self.clone();
        crate::spawn_compat::spawn_detached(async move {
            let mut reader_slot = None;
            let outcome = match prepared {
                Ok((stream, reader)) => {
                    reader_slot = Some(reader.clone());
                    store.run_resume(&turn, stream, reader).await
                }
                Err(error) => Err(error),
            };
            if let Some(reader) = reader_slot {
                reader.dispose();
            }
            if let Err(error) = outcome
                && store.is_active_turn(&turn)
            {
                if error.is_abort() {
                    store.lock().status = EveAgentStoreStatus::Ready;
                } else {
                    {
                        let mut core = store.lock();
                        core.error = Some(error.clone());
                        core.status = EveAgentStoreStatus::Error;
                    }
                    store.report_error(&error);
                }
            }
            store.finish_turn(&turn);
            {
                let mut core = store.lock();
                if core
                    .resume
                    .as_ref()
                    .is_some_and(|(current, _)| *current == id)
                {
                    core.resume = None;
                }
            }
            let _ = done_tx.send(());
        });
        Ok(work)
    }

    /// The `try` body of eve's `#resume`.
    async fn run_resume(
        self: &Arc<Self>,
        turn: &Arc<ActiveTurn>,
        stream: SessionEventStream,
        mut reader: SessionEventReader,
    ) -> Result<(), StoreError> {
        stream.caught_up().await?;
        if !self.is_active_turn(turn) {
            return Ok(());
        }
        reader.discard();
        let tail = self.lock().events.last().cloned();
        if let Some(tail) = &tail {
            self.apply_terminal_stream_failure(tail);
        }
        let follow_live = {
            let core = self.lock();
            tail.is_some() && core.error.is_none() && !is_settled_session_tail(&core.events)
        };
        if follow_live {
            self.lock().status = EveAgentStoreStatus::Streaming;
            self.publish();
            while let Some(item) = reader.next().await {
                let event = item?;
                if !self.is_active_turn(turn) {
                    return Ok(());
                }
                turn.receive(&event);
                let settled = {
                    let core = self.lock();
                    core.pending_authorizations.is_empty()
                        && ((event.is_current_turn_boundary_event()
                            && (!matches!(event.body, StreamEventBody::SessionWaiting(_))
                                || core.work.waiting() != Some(WaitingOn::Work)))
                            || core.work.is_input_pause(&event.body))
                };
                if settled {
                    break;
                }
            }
        }
        let store = self.clone();
        let active = turn.clone();
        follow_steered_turns(turn, &mut reader, move || store.is_active_turn(&active)).await?;
        let mut core = self.lock();
        if core.is_active_turn(turn) {
            core.status = if core.error.is_none() {
                EveAgentStoreStatus::Ready
            } else {
                EveAgentStoreStatus::Error
            };
        }
        Ok(())
    }

    fn check_control_generation(&self, generation: u64) -> Result<(), StoreError> {
        if self.lock().prewarm_generation != generation {
            return Err(StoreError::aborted());
        }
        Ok(())
    }

    async fn control_target(self: &Arc<Self>) -> Result<Option<ControlSession>, StoreError> {
        let (generation, signal, target) = {
            let core = self.lock();
            let target = if let Some(session) = &core.session {
                ControlTarget::Session(session.clone())
            } else if let Some((_, prewarm)) = &core.prewarm {
                ControlTarget::Prewarm(prewarm.clone())
            } else if let Some(turn) = &core.active_turn {
                ControlTarget::Submitted(turn.clone())
            } else {
                ControlTarget::Absent
            };
            (
                core.prewarm_generation,
                core.lifetime_signal.clone(),
                target,
            )
        };
        let resolve = async {
            match target {
                ControlTarget::Session(session) => Ok(Some(session)),
                ControlTarget::Absent => Ok(None),
                ControlTarget::Prewarm(prewarm) => {
                    prewarm.await?;
                    self.check_control_generation(generation)?;
                    self.lock().session.clone().map(Some).ok_or_else(|| {
                        StoreError::Failed("Session creation completed without a session.".into())
                    })
                }
                ControlTarget::Submitted(turn) => {
                    let Some(response) = turn.response.wait().await? else {
                        return Ok(None);
                    };
                    self.check_control_generation(generation)?;
                    let session = self.lock().session.clone();
                    match session {
                        Some(session) if session.session_id() == response.session_id => {
                            Ok(Some(session))
                        }
                        _ => Err(StoreError::aborted()),
                    }
                }
            }
        };
        let session = wait_with_signal(resolve, Some(&signal)).await??;
        self.check_control_generation(generation)?;
        Ok(session.map(|session| ControlSession {
            session,
            generation,
            signal,
        }))
    }

    /// Queues a clear on this session, waiting for its current creation attempt if needed.
    pub async fn clear(self: &Arc<Self>) -> Result<SessionMaintenanceResult, StoreError> {
        let Some(target) = self.control_target().await? else {
            return Ok(SessionMaintenanceResult::NoActiveSession);
        };
        self.ensure_stream_in_generation(None, None, Some(target.generation))?;
        let result = wait_with_signal(
            target
                .session
                .clear_with_signal(Some(target.signal.clone())),
            Some(&target.signal),
        )
        .await??;
        self.check_control_generation(target.generation)?;
        Ok(result)
    }

    /// Queues compaction on this session without sending model input or resetting its view.
    pub async fn compact(self: &Arc<Self>) -> Result<SessionMaintenanceResult, StoreError> {
        let Some(target) = self.control_target().await? else {
            return Ok(SessionMaintenanceResult::NoActiveSession);
        };
        self.ensure_stream_in_generation(None, None, Some(target.generation))?;
        let result = wait_with_signal(
            target
                .session
                .compact_with_signal(Some(target.signal.clone())),
            Some(&target.signal),
        )
        .await??;
        self.check_control_generation(target.generation)?;
        Ok(result)
    }

    /// Terminally retires this exact server session while retaining its terminal stream output.
    pub async fn end(self: &Arc<Self>) -> Result<EndSessionResult, StoreError> {
        let Some(target) = self.control_target().await? else {
            return Ok(EndSessionResult::NoActiveSession);
        };
        self.ensure_stream_in_generation(None, None, Some(target.generation))?;
        let result = wait_with_signal(
            target.session.end(Some(EndOptions {
                reason: None,
                signal: Some(target.signal.clone()),
            })),
            Some(&target.signal),
        )
        .await??;
        self.check_control_generation(target.generation)?;
        Ok(result)
    }

    /// Requests cooperative cancellation of the active durable turn. If the server has not
    /// emitted `turn.started` yet, the request waits for that turn id. The event stream stays
    /// attached until the turn settles.
    pub async fn cancel(&self) -> Result<CancelTurnResult, StoreError> {
        let (turn, status, session, generation, signal) = {
            let core = self.lock();
            (
                core.active_turn.clone(),
                core.status,
                core.session.clone(),
                core.prewarm_generation,
                core.lifetime_signal.clone(),
            )
        };
        let cancel_session = |session: ClientSession, turn_id: Option<String>| {
            let signal = signal.clone();
            async move {
                session
                    .cancel(Some(CancelOptions {
                        signal: Some(signal),
                        tasks: None,
                        turn_id,
                    }))
                    .await
            }
        };
        let cancellation = async {
            let Some(turn) = turn else {
                return match session {
                    Some(session) if status == EveAgentStoreStatus::Streaming => {
                        Ok(cancel_session(session, None).await?)
                    }
                    _ => Ok(CancelTurnResult::NoActiveTurn),
                };
            };
            match &turn.cancel {
                TurnCancel::Session(session) => Ok(cancel_session(session.clone(), None).await?),
                TurnCancel::Submit => {
                    if turn.counters().accepted_follow_ups > 0
                        && let Some(session) = session
                    {
                        return Ok(cancel_session(session, None).await?);
                    }
                    match turn.response.wait().await? {
                        None => Ok(CancelTurnResult::NoActiveTurn),
                        Some(response) => {
                            // Bind to the accepted response, never a later store session.
                            let session = ClientSession::from_state(
                                self.context.clone(),
                                ClientSessionState {
                                    session_id: response.session_id.clone(),
                                    stream_index: 0,
                                },
                            );
                            Ok(response
                                .cancel_with(|turn_id| cancel_session(session, Some(turn_id)))
                                .await?)
                        }
                    }
                }
            }
        };
        let result = wait_with_signal(cancellation, Some(&signal)).await;
        if self.check_control_generation(generation).is_err() {
            return Ok(CancelTurnResult::NoActiveTurn);
        }
        result?
    }

    /// Starts mount-scoped session work after the framework commits (`attachEveAgentStore`).
    pub fn attach(self: &Arc<Self>) {
        let prewarm = {
            let mut core = self.lock();
            core.attached = true;
            self.auto_prewarm && core.session.is_none()
        };
        if prewarm {
            let work = self.prewarm();
            crate::spawn_compat::spawn_detached(async move {
                let _ = work.await;
            });
        }
    }

    /// Detaches local transport without cancelling durable server work (`detachEveAgentStore`).
    pub fn detach(&self) {
        let (stream, turn) = {
            let mut core = self.lock();
            core.attached = false;
            let stream = core.stream.take();
            let turn = core.active_turn.clone();
            core.reset_prewarm();
            core.resume = None;
            (stream, turn)
        };
        if let Some(stream) = stream {
            stream.close();
        }
        if let Some(turn) = turn {
            turn.abort.cancel();
        }
    }

    /// Clears local state (`reset()`): closes the stream, abandons the active turn, forgets a
    /// store-owned session, and publishes the cleared snapshot. Cancellation of durable server
    /// work stays an explicit [`AgentStore::cancel`].
    pub fn reset(self: &Arc<Self>) {
        let (stream, turn, prewarm) = {
            let mut core = self.lock();
            let stream = core.stream.take();
            core.pending_authorizations.clear();
            core.work = WorkProjection::default();
            let turn = core.active_turn.take();
            core.reset_prewarm();
            core.resume = None;
            if !self.external_session {
                core.session = None;
            }
            if let Some(modern) = &mut core.modern {
                modern.session = None;
                modern.projection = None;
                modern.reads.clear();
                modern.terminal = false;
                modern.caught_up = false;
                modern.pending.clear();
                modern.error = None;
                modern.uncertain = None;
                modern.stream_reconnect_policy = None;
                modern.stream_headers = None;
            }
            core.events.clear();
            core.seen_event_ids.clear();
            core.submissions.reset();
            core.projection.reset();
            core.error = None;
            core.status = EveAgentStoreStatus::Ready;
            (stream, turn, self.auto_prewarm && core.attached)
        };
        if let Some(stream) = stream {
            stream.close();
        }
        if let Some(turn) = turn {
            turn.response.set(Ok(None));
            turn.completion.set(());
            turn.abort.cancel();
        }
        self.report_session_change();
        self.publish();
        if prewarm {
            let work = self.prewarm();
            crate::spawn_compat::spawn_detached(async move {
                let _ = work.await;
            });
        }
    }

    /// `#sendFollowUp`.
    async fn send_follow_up(
        self: &Arc<Self>,
        turn: Arc<ActiveTurn>,
        input: SendTurnPayload,
        prepare: Option<PrepareSend>,
    ) -> Result<(), StoreError> {
        let steers = |payload: &SendTurnPayload| matches!(payload, SendTurnPayload::Message { options, .. } if options.turn_policy == Some(TurnPolicy::Steer));
        if !steers(&input) {
            return Err(StoreError::TurnInProgress);
        }

        let generation = self.lock().prewarm_generation;
        let signal = create_abort_signal(input.options().signal.as_ref(), &turn.abort);
        let prepared = match prepare {
            Some(prepare) => wait_with_signal(prepare(input), Some(&signal)).await?,
            None => input,
        };
        if generation != self.lock().prewarm_generation {
            return Ok(());
        }
        if !steers(&prepared) {
            return Err(StoreError::RespondCannotSteer);
        }
        if !self.is_active_turn(&turn) {
            return self.submit(prepared, None).await;
        }

        let submission_id = {
            let mut core = self.lock();
            let start = core.events.len();
            let now = self.context.sleeper.now_millis();
            let Core {
                submissions,
                projection,
                ..
            } = &mut *core;
            submissions.submit(projection, &prepared, start, now)
        };
        if let Some(id) = &submission_id {
            turn.counters().follow_up_submission_ids.insert(id.clone());
        }
        self.publish();
        self.ensure_stream(Some(transport_options(prepared.options())), None)?;

        turn.counters().follow_up_dispatches += 1;
        let dispatched = self
            .dispatch_follow_up(&turn, prepared, submission_id.as_deref())
            .await;
        if let Err(error) = &dispatched
            && self.is_active_turn(&turn)
        {
            {
                let mut core = self.lock();
                let Core {
                    submissions,
                    projection,
                    ..
                } = &mut *core;
                submissions.fail(projection, &error.to_string(), submission_id.as_deref());
            }
            self.publish();
        }
        turn.finish_dispatch();
        dispatched?;
        turn.completion.wait().await;
        Ok(())
    }

    /// The `dispatch` promise of eve's `#sendFollowUp`.
    async fn dispatch_follow_up(
        self: &Arc<Self>,
        turn: &Arc<ActiveTurn>,
        prepared: SendTurnPayload,
        submission_id: Option<&str>,
    ) -> Result<(), StoreError> {
        let SendTurnPayload::Message {
            message,
            mut options,
        } = prepared
        else {
            return Err(StoreError::RespondCannotSteer);
        };
        let signal = create_abort_signal(options.signal.as_ref(), &turn.abort);
        let _ = wait_with_signal(turn.response.wait(), Some(&signal)).await??;
        let session = {
            let core = self.lock();
            if !core.is_active_turn(turn) {
                None
            } else {
                core.session.clone()
            }
        };
        let Some(session) = session else {
            return Err(StoreError::Failed(
                "The active eve turn ended before the follow-up could be sent.".into(),
            ));
        };
        options.signal = Some(signal);
        let response = session.send(message, options).await?;
        turn.counters().accepted_follow_ups += 1;
        let reconciled = {
            let mut core = self.lock();
            let events = core.events.clone();
            let Core {
                submissions,
                projection,
                ..
            } = &mut *core;
            let reconciliation = submissions.correlate_outcome(
                projection,
                submission_id,
                response.delivery_id.as_deref(),
                &events,
            );
            core.handle_reconciliation(reconciliation)
        };
        if reconciled {
            self.publish();
        }
        Ok(())
    }

    /// `#dispatchTurn`.
    async fn dispatch_turn(
        self: &Arc<Self>,
        input: SendTurnPayload,
    ) -> Result<(Arc<MessageResponse>, SessionEventReader), StoreError> {
        let transport = transport_options(input.options());
        let signal = input.options().signal.clone();
        let prewarm = self
            .lock()
            .prewarm
            .as_ref()
            .map(|(_, prewarm)| prewarm.clone());
        if let Some(prewarm) = prewarm {
            // A failed speculative create must not prevent the user's message from being sent.
            let store = self.clone();
            wait_with_signal(
                async move {
                    match prewarm.await {
                        Err(error) if store.lock().session.is_some() => Err(error),
                        _ => Ok(()),
                    }
                },
                signal.as_ref(),
            )
            .await??;
            throw_if_aborted(signal.as_ref())?;
        }

        let session = self.lock().session.clone();
        let Some(session) = session else {
            if self.external_session {
                return Err(StoreError::Failed(
                    "An external eve session is required before sending.".into(),
                ));
            }
            let SendTurnPayload::Message { message, options } = input else {
                return Err(StoreError::Failed(
                    "Cannot answer an input request before the session starts.".into(),
                ));
            };
            let (response, session) =
                ClientSession::create(self.context.clone(), message, options).await?;
            throw_if_aborted(signal.as_ref())?;
            self.lock().session = Some(session);
            self.report_session_change();
            self.publish();
            let reader = self.ensure_stream(Some(transport), None)?.subscribe(signal);
            return Ok((Arc::new(response), reader));
        };

        let reader = self
            .ensure_stream(Some(transport), None)?
            .subscribe(signal.clone());
        let dispatched = match input {
            SendTurnPayload::Message { message, options } => session.send(message, options).await,
            SendTurnPayload::InputResponses {
                input_responses,
                options,
            } => session.respond(input_responses, options).await,
        };
        match dispatched {
            Ok(response) => Ok((Arc::new(response), reader)),
            Err(error) => {
                reader.dispose();
                Err(error.into())
            }
        }
    }

    /// `#ensureStream`: reuses the live stream (updating its transport options when given) or
    /// opens a new one. `catch_up_from` opens a catch-up stream from that index (`resume`).
    fn ensure_stream(
        self: &Arc<Self>,
        transport: Option<StreamTransportOptions>,
        catch_up_from: Option<i64>,
    ) -> Result<SessionEventStream, StoreError> {
        self.ensure_stream_in_generation(transport, catch_up_from, None)
    }

    fn ensure_stream_in_generation(
        self: &Arc<Self>,
        transport: Option<StreamTransportOptions>,
        catch_up_from: Option<i64>,
        expected_generation: Option<u64>,
    ) -> Result<SessionEventStream, StoreError> {
        let mut core = self.lock();
        if expected_generation.is_some_and(|expected| expected != core.prewarm_generation) {
            return Err(StoreError::aborted());
        }
        if let Some(stream) = &core.stream
            && !stream.ended()
        {
            if let Some(transport) = transport {
                stream.set_options(transport);
            }
            return Ok(stream.clone());
        }
        let Some(session) = core.session.clone() else {
            return Err(StoreError::Failed(
                "A session is required before opening its stream.".into(),
            ));
        };
        let generation = core.prewarm_generation;
        let on_event_store = Arc::downgrade(self);
        let on_error_store = Arc::downgrade(self);
        let stream = SessionEventStream::new(
            session,
            SessionEventStreamOptions {
                start_index: catch_up_from,
                catch_up: catch_up_from.is_some(),
                transport: transport.unwrap_or_default(),
                on_event: Arc::new(move |event| {
                    if let Some(store) = on_event_store.upgrade()
                        && store.lock().prewarm_generation == generation
                    {
                        store.accept_server_event(event);
                    }
                }),
                on_error: Arc::new(move |error| {
                    let Some(store) = on_error_store.upgrade() else {
                        return;
                    };
                    let error = {
                        let mut core = store.lock();
                        if core.prewarm_generation != generation {
                            return;
                        }
                        core.stream = None;
                        if core.active_turn.is_some() {
                            return;
                        }
                        let error = StoreError::from(error);
                        core.error = Some(error.clone());
                        core.status = EveAgentStoreStatus::Error;
                        error
                    };
                    store.report_error(&error);
                    store.publish();
                }),
            },
        );
        core.stream = Some(stream.clone());
        Ok(stream)
    }

    /// `#finishTurn`.
    fn finish_turn(&self, turn: &Arc<ActiveTurn>) {
        {
            let mut core = self.lock();
            if !core.is_active_turn(turn) {
                return;
            }
            turn.response.set(Ok(None));
            core.active_turn = None;
        }
        self.report_session_change();
        self.publish();
        let (on_finish, snapshot) = {
            let core = self.lock();
            (core.callbacks.on_finish.clone(), core.snapshot.clone())
        };
        if let Some(on_finish) = on_finish {
            on_finish(&snapshot);
        }
        turn.completion.set(());
    }

    /// `#projectInputResponses`.
    fn project_input_responses(&self, input: &SendTurnPayload) {
        let SendTurnPayload::InputResponses {
            input_responses, ..
        } = input
        else {
            return;
        };
        if input_responses.is_empty() {
            return;
        }
        let now = self.context.sleeper.now_millis();
        self.lock()
            .projection
            .append(EveAgentReducerEvent::ClientInputResponded(
                ClientInputRespondedEvent {
                    created_at: now,
                    responses: input_responses.clone(),
                },
            ));
    }

    /// `#acceptServerEvent`.
    fn accept_server_event(&self, event: StreamEvent) {
        let was_streaming = {
            let mut core = self.lock();
            if !admit_event(&mut core.seen_event_ids, &event) {
                return;
            }
            let was_streaming = core.status == EveAgentStoreStatus::Streaming;
            core.pending_authorizations.update(&event);
            core.work.observe(&event.body);
            core.events.push(event.clone());
            let Core {
                submissions,
                projection,
                ..
            } = &mut *core;
            let reconciliation = submissions.apply_outcome(projection, event.clone());
            core.handle_reconciliation(reconciliation);
            was_streaming
        };
        if let Some(on_event) = self.callbacks().on_event {
            on_event(&event);
        }
        self.apply_terminal_stream_failure(&event);
        let (idle, settled) = {
            let mut core = self.lock();
            let settled = core.pending_authorizations.is_empty()
                && ((event.is_current_turn_boundary_event()
                    && (!matches!(event.body, StreamEventBody::SessionWaiting(_))
                        || core.work.waiting() != Some(WaitingOn::Work)))
                    || core.work.is_input_pause(&event.body));
            if core.status != EveAgentStoreStatus::Resuming && core.error.is_none() {
                if has_turn_id(&event) {
                    core.status = EveAgentStoreStatus::Streaming;
                }
                if core.active_turn.is_none() && settled {
                    core.status = EveAgentStoreStatus::Ready;
                }
            }
            (core.active_turn.is_none(), settled)
        };
        self.report_session_change();
        self.publish();
        if idle && was_streaming && settled {
            let (on_finish, snapshot) = {
                let core = self.lock();
                (core.callbacks.on_finish.clone(), core.snapshot.clone())
            };
            if let Some(on_finish) = on_finish {
                on_finish(&snapshot);
            }
        }
    }

    /// `#applyTerminalStreamFailure`.
    fn apply_terminal_stream_failure(&self, event: &StreamEvent) {
        let Some(failure) = to_terminal_stream_failure_error(event) else {
            return;
        };
        let message = failure.to_string();
        let first = {
            let mut core = self.lock();
            core.status = EveAgentStoreStatus::Error;
            let Core {
                submissions,
                projection,
                ..
            } = &mut *core;
            submissions.fail_all(projection, &message);
            if core.error.is_none() {
                let error = StoreError::Failed(message);
                core.error = Some(error.clone());
                Some(error)
            } else {
                None
            }
        };
        if let Some(error) = first {
            self.report_error(&error);
        }
    }
}

/// Detaches local transport without cancelling durable server work (`detachEveAgentStore`).
pub fn detach_eve_agent_store<TData: Clone + Send + Sync + 'static>(store: &AgentStore<TData>) {
    store.detach();
}

/// Starts mount-scoped session work after the framework commits (`attachEveAgentStore`).
pub fn attach_eve_agent_store<TData: Clone + Send + Sync + 'static>(
    store: &Arc<AgentStore<TData>>,
) {
    store.attach();
}

// Both public store facades use Core's generation, subscriber list, and command ownership.
// The selected modern source owns one line follower; it never starts a legacy event follower.
impl AgentStore<crate::message_reducer_types::EveMessageData> {
    pub(crate) fn new_delivery(
        context: SessionContext,
        init: crate::delivery_store::DeliveryStoreInit,
    ) -> Result<Arc<Self>, crate::delivery_stream::DeliveryObservationError> {
        use crate::delivery_session::DeliverySession;
        use adam_protocol::delivery_projection::DeliveryProjection;
        use adam_protocol::session_lines::SessionLineReader;
        let store = Self::new(
            context.clone(),
            crate::default_message_reducer(),
            EveAgentStoreInit::default(),
        );
        let mut modern = ModernSource {
            session: None,
            projection: None,
            reads: vec![],
            follower: None,
            terminal: false,
            caught_up: false,
            pending: HashSet::new(),
            error: None,
            uncertain: None,
            stream_reconnect_policy: None,
            stream_headers: None,
        };
        if let Some(mut state) = init.session {
            let mut projection = DeliveryProjection::new(state.session_id.clone());
            let mut reader = SessionLineReader::new(0);
            for saved in init.lines {
                if saved.line.is_some_and(|line| line != reader.next_line()) {
                    return Err(adam_protocol::DeliveryReadError::InvalidLine(
                        "hydrated line gap".into(),
                    )
                    .into());
                }
                let raw = match (saved.line, &saved.stored) {
                    (Some(_), Some(line)) => serde_json::to_value(line).expect("line serializes"),
                    (Some(_), None) => serde_json::Value::Null,
                    (None, None) => serde_json::json!({"$eve":"position","next":saved.next_line}),
                    (None, Some(_)) => {
                        return Err(adam_protocol::DeliveryReadError::InvalidLine(
                            "stored line has no position".into(),
                        )
                        .into());
                    }
                };
                let read = reader.read(raw)?;
                if read.next_line != saved.next_line {
                    return Err(adam_protocol::DeliveryReadError::InvalidLine(
                        "hydrated coverage mismatch".into(),
                    )
                    .into());
                }
                projection.apply_read(&read)?;
                crate::eve_agent_store_helpers::update_delivery_pending(&mut modern.pending, &read);
                modern.reads.push(read);
            }
            // A handle can run ahead of this saved conversation. Its cursor is not evidence
            // that this store folded the omitted lines; replay from our own verified prefix.
            state.next_line = projection.next_line();
            modern.session = Some(DeliverySession::attach(context, state).map_err(|error| {
                adam_protocol::DeliveryReadError::InvalidLine(error.to_string())
            })?);
            modern.projection = Some(projection);
        } else if !init.lines.is_empty() {
            return Err(adam_protocol::DeliveryReadError::ReceiptMismatch.into());
        }
        store.lock().modern = Some(modern);
        Ok(store)
    }

    pub(crate) fn delivery_set_prepare(&self, prepare: Option<PrepareSend>) {
        self.lock().callbacks.prepare_send = prepare;
    }

    pub(crate) fn delivery_snapshot(&self) -> crate::delivery_store::DeliveryStoreSnapshot {
        let core = self.lock();
        let modern = core
            .modern
            .as_ref()
            .expect("modern facade selects modern source");
        let session = modern.session.as_ref().map(|session| {
            let mut state = session.state();
            state.next_line = modern
                .projection
                .as_ref()
                .map_or(0, |projection| projection.next_line());
            state
        });
        crate::delivery_store::DeliveryStoreSnapshot {
            session,
            lines: modern
                .reads
                .iter()
                .map(|read| crate::delivery_store::DeliverySavedLine {
                    line: read.line,
                    stored: read.stored.clone(),
                    next_line: read.next_line,
                })
                .collect(),
            facts: modern
                .reads
                .iter()
                .flat_map(|read| read.facts.iter().cloned())
                .collect(),
            error: modern.error.clone(),
            status: core.status,
        }
    }

    pub(crate) fn delivery_attach(self: &Arc<Self>) {
        self.lock().attached = true;
        let _ = self.delivery_resume();
    }

    pub(crate) fn delivery_resume(
        self: &Arc<Self>,
    ) -> Result<(), crate::delivery_stream::DeliveryObservationError> {
        use crate::delivery_stream::DeliveryStreamOptions;
        let (session, start, abort, generation) = {
            let mut core = self.lock();
            let generation = core.prewarm_generation;
            let lifetime = core.lifetime_signal.clone();
            let modern = core
                .modern
                .as_mut()
                .expect("modern facade selects modern source");
            if modern.follower.is_some() || modern.terminal {
                return Ok(());
            }
            let Some(session) = modern.session.clone() else {
                return Ok(());
            };
            let start = modern
                .projection
                .as_ref()
                .map_or(0, |projection| projection.next_line());
            let abort = CancelSignal::any([lifetime]);
            modern.follower = Some(abort.clone());
            modern.error = None;
            modern.caught_up = false;
            core.status = EveAgentStoreStatus::Resuming;
            (session, start, abort, generation)
        };
        let weak = Arc::downgrade(self);
        let policy_store = weak.clone();
        let headers_store = weak.clone();
        let caught_store = weak.clone();
        let source = session.lines(
            start as i64,
            DeliveryStreamOptions {
                signal: Some(abort.clone()),
                resolve_reconnect_policy: Some(Arc::new(move || {
                    policy_store.upgrade().and_then(|store| {
                        store
                            .lock()
                            .modern
                            .as_ref()
                            .and_then(|source| source.stream_reconnect_policy.clone())
                    })
                })),
                resolve_headers: Some(Arc::new(move || {
                    headers_store.upgrade().and_then(|store| {
                        store
                            .lock()
                            .modern
                            .as_ref()
                            .and_then(|source| source.stream_headers.clone())
                    })
                })),
                on_caught_up: Some(Arc::new(move || {
                    if let Some(store) = caught_store.upgrade() {
                        {
                            let mut core = store.lock();
                            if core.prewarm_generation != generation {
                                return;
                            }
                            let modern = core.modern.as_mut().expect("selected source");
                            modern.caught_up = true;
                            core.status = if modern.pending.is_empty() {
                                EveAgentStoreStatus::Ready
                            } else {
                                EveAgentStoreStatus::Streaming
                            };
                        }
                        store.publish();
                    }
                })),
                ..Default::default()
            },
        );
        crate::spawn_compat::spawn_detached(async move {
            let mut source = source;
            while let Some(read) = source.next().await {
                let Some(store) = weak.upgrade() else {
                    return;
                };
                let stop = {
                    let mut core = store.lock();
                    if core.prewarm_generation != generation {
                        return;
                    }
                    let modern = core.modern.as_mut().expect("selected source");
                    match read {
                        Ok(read) => {
                            let terminal = matches!(read.transport, Some(adam_protocol::session_lines::SessionTransportRecord::StreamEnded));
                            let changed = modern
                                .projection
                                .as_mut()
                                .expect("bound session projection")
                                .apply_read(&read);
                            match changed {
                                Ok(changed) => {
                                    if changed {
                                        crate::eve_agent_store_helpers::update_delivery_pending(
                                            &mut modern.pending,
                                            &read,
                                        );
                                        modern.reads.push(read);
                                    }
                                    if terminal {
                                        modern.terminal = true;
                                        modern.follower = None;
                                    }
                                    if terminal && !modern.pending.is_empty() {
                                        modern.error =
                                            Some("stream closed with unsettled deliveries".into());
                                    }
                                    core.status = if modern.error.is_some() {
                                        EveAgentStoreStatus::Error
                                    } else if !modern.caught_up {
                                        EveAgentStoreStatus::Resuming
                                    } else if modern.pending.is_empty() {
                                        EveAgentStoreStatus::Ready
                                    } else {
                                        EveAgentStoreStatus::Streaming
                                    };
                                    terminal
                                }
                                Err(error) => {
                                    modern.error = Some(error.to_string());
                                    modern.follower = None;
                                    core.status = EveAgentStoreStatus::Error;
                                    true
                                }
                            }
                        }
                        Err(error) => {
                            if !abort.is_cancelled() {
                                modern.error = Some(error.to_string());
                                core.status = EveAgentStoreStatus::Error;
                            }
                            core.modern.as_mut().expect("selected source").follower = None;
                            true
                        }
                    }
                };
                store.publish();
                if stop {
                    return;
                }
            }
            if let Some(store) = weak.upgrade() {
                {
                    let mut core = store.lock();
                    if core.prewarm_generation != generation {
                        return;
                    }
                    let modern = core.modern.as_mut().expect("selected source");
                    modern.follower = None;
                    if !abort.is_cancelled() && !modern.terminal && !modern.pending.is_empty() {
                        modern.error =
                            Some("session stream ended before delivery settlement".into());
                        core.status = EveAgentStoreStatus::Error;
                    }
                }
                store.publish();
            }
        });
        Ok(())
    }

    pub(crate) async fn delivery_wait_caught_up(
        self: &Arc<Self>,
    ) -> Result<(), crate::delivery_stream::DeliveryObservationError> {
        self.delivery_resume()?;
        let lifetime = self.lock().lifetime_signal.clone();
        loop {
            crate::delivery_stream::require_active(Some(&lifetime))?;
            let (tx, rx) = futures::channel::oneshot::channel();
            let tx = Mutex::new(Some(tx));
            let id = self.subscribe(move || {
                if let Some(tx) = tx.lock().expect("notification lock").take() {
                    let _ = tx.send(());
                }
            });
            let subscription = DeliverySubscription {
                store: Arc::downgrade(self),
                id,
            };
            let (ready, error) = {
                let core = self.lock();
                let modern = core.modern.as_ref().expect("selected source");
                (
                    modern.session.is_none() || modern.caught_up || modern.terminal,
                    modern.error.clone(),
                )
            };
            if let Some(error) = error {
                return Err(adam_protocol::DeliveryReadError::Conflict(error).into());
            }
            if ready {
                return Ok(());
            }
            futures::pin_mut!(rx);
            let cancelled = lifetime.cancelled();
            futures::pin_mut!(cancelled);
            futures::future::select(rx, cancelled).await;
            drop(subscription);
        }
    }

    pub(crate) fn delivery_follow(
        self: &Arc<Self>,
        receipt: adam_protocol::DeliveryReceipt,
    ) -> Result<crate::delivery::Delivery, crate::delivery_stream::DeliveryObservationError> {
        {
            let mut core = self.lock();
            let modern = core.modern.as_mut().expect("selected source");
            if !modern
                .session
                .as_ref()
                .is_some_and(|session| receipt.belongs_to(session.id()))
            {
                return Err(adam_protocol::DeliveryReadError::ReceiptMismatch.into());
            }
            if modern
                .projection
                .as_ref()
                .expect("bound session projection")
                .result::<serde_json::Value>(&receipt)
                .is_err()
            {
                modern.pending.insert(receipt.delivery_id.clone());
            }
        }
        self.delivery_resume()?;
        let weak = Arc::downgrade(self);
        let expected = receipt.session_id.clone();
        Ok(crate::delivery::Delivery::new(
            receipt,
            Arc::new(move |read| {
                let Some(store) = weak.upgrade() else {
                    return Box::pin(futures::stream::once(async {
                        Err(adam_protocol::DeliveryReadError::AdmissionUnavailable.into())
                    }));
                };
                if let Err(error) = store.delivery_resume() {
                    return Box::pin(futures::stream::once(async { Err(error) }));
                }
                store.delivery_stored_lines(expected.clone(), read)
            }),
        )?)
    }

    fn delivery_stored_lines(
        self: &Arc<Self>,
        expected: String,
        options: crate::delivery_stream::DeliveryReadOptions,
    ) -> crate::delivery_stream::DeliveryLineStream {
        let store = self.clone();
        Box::pin(async_stream::try_stream! {
            let (generation, lifetime) = {
                let core = store.lock();
                (core.prewarm_generation, core.lifetime_signal.clone())
            };
            let signal = CancelSignal::any(options.signal.into_iter().chain(std::iter::once(lifetime)));
            let mut index = 0;
            loop {
                crate::delivery_stream::require_active(Some(&signal))?;
                // Subscribe before inspecting state so a line arriving between inspection and
                // awaiting cannot strand an otherwise independent receipt reader.
                let (tx, rx) = futures::channel::oneshot::channel();
                let tx = Mutex::new(Some(tx));
                let subscription_id = store.subscribe(move || { if let Some(tx) = tx.lock().expect("notification lock").take() { let _ = tx.send(()); } });
                let mut subscription = Some(DeliverySubscription { store: Arc::downgrade(&store), id: subscription_id });
                let (read, error, terminal, valid) = {
                    let core = store.lock();
                    let modern = core.modern.as_ref().expect("selected source");
                    (modern.reads.get(index).cloned(), modern.error.clone(), modern.terminal,
                     core.prewarm_generation == generation && modern.session.as_ref().is_some_and(|session| session.id() == expected))
                };
                if !valid {
                    drop(subscription.take());
                    Err(adam_protocol::DeliveryReadError::ReceiptMismatch)?;
                }
                if let Some(read) = read {
                    drop(subscription.take());
                    index += 1;
                    yield read;
                    continue;
                }
                if let Some(error) = error {
                    drop(subscription.take());
                    Err(adam_protocol::DeliveryReadError::Conflict(error))?;
                }
                if terminal { drop(subscription.take()); return; }
                let cancelled = signal.cancelled();
                futures::pin_mut!(cancelled);
                futures::pin_mut!(rx);
                futures::future::select(rx, cancelled).await;
                drop(subscription.take());
            }
        })
    }

    pub(crate) async fn delivery_dispatch(
        self: &Arc<Self>,
        command: crate::delivery_store::DeliveryStoreCommand,
    ) -> Result<crate::delivery::Delivery, crate::delivery_session::DeliveryDispatchError> {
        use crate::delivery_session::{DeliveryDispatchError, DeliverySession};
        use crate::delivery_store::DeliveryStoreCommand;
        let (generation, lifetime) = {
            let core = self.lock();
            (core.prewarm_generation, core.lifetime_signal.clone())
        };
        let queue = self.command_queue.lock();
        futures::pin_mut!(queue);
        let cancelled = lifetime.cancelled();
        futures::pin_mut!(cancelled);
        let _queue = match futures::future::select(queue, cancelled).await {
            futures::future::Either::Left((guard, _)) => guard,
            futures::future::Either::Right(_) => return Err(DeliveryDispatchError::Aborted),
        };
        let session = {
            let core = self.lock();
            if core.prewarm_generation != generation {
                return Err(DeliveryDispatchError::Aborted);
            }
            let modern = core.modern.as_ref().expect("selected source");
            if let Some(error) = &modern.uncertain {
                return Err(error.clone());
            }
            modern.session.clone()
        };
        let mut command = command.with_lifetime(lifetime.clone());
        if let DeliveryStoreCommand::Send(message, options) = command {
            command = if let Some(prepare) = self.callbacks().prepare_send {
                let input = SendTurnPayload::Message {
                    message,
                    options: options.options,
                };
                let prepared = wait_with_signal(prepare(input), Some(&lifetime))
                    .await
                    .map_err(|_| DeliveryDispatchError::Aborted)?;
                let SendTurnPayload::Message {
                    message,
                    options: prepared,
                } = prepared
                else {
                    return Err(DeliveryDispatchError::Invalid(
                        "message preparation changed command kind".into(),
                    ));
                };
                DeliveryStoreCommand::Send(
                    message,
                    crate::delivery_session::DeliverySendOptions {
                        options: prepared,
                        idempotency_key: options.idempotency_key,
                    },
                )
            } else {
                DeliveryStoreCommand::Send(message, options)
            };
        }
        // Rebind after preparation; hooks may replace options but cannot detach the command
        // from the generation in which it was submitted.
        command = command.with_lifetime(lifetime.clone());
        {
            let mut core = self.lock();
            if core.prewarm_generation != generation {
                return Err(DeliveryDispatchError::Aborted);
            }
            let modern = core.modern.as_mut().expect("selected source");
            modern.stream_headers = match &command {
                DeliveryStoreCommand::Send(_, options) => options.options.headers.clone(),
                DeliveryStoreCommand::Respond(_, options) => options.command.headers.clone(),
                DeliveryStoreCommand::Cancel(_, options)
                | DeliveryStoreCommand::Clear(options)
                | DeliveryStoreCommand::Compact(options)
                | DeliveryStoreCommand::End(_, options) => options.headers.clone(),
            };
            match &command {
                DeliveryStoreCommand::Send(_, options) => {
                    modern.stream_reconnect_policy = options.options.stream_reconnect_policy.clone()
                }
                DeliveryStoreCommand::Respond(_, options) => {
                    modern.stream_reconnect_policy = options.stream_reconnect_policy.clone()
                }
                _ => {}
            }
        }
        let outcome = match (session, command) {
            (None, DeliveryStoreCommand::Send(message, options)) => {
                DeliverySession::create(self.context.clone(), message, options)
                    .await
                    .map(|(delivery, session)| (delivery, Some(session)))
            }
            (None, _) => Err(DeliveryDispatchError::Invalid(
                "a fixed session is required for this control".into(),
            )),
            (Some(session), command) => {
                let delivery = match command {
                    DeliveryStoreCommand::Send(message, options) => {
                        session.send(message, options).await
                    }
                    DeliveryStoreCommand::Respond(answers, options) => {
                        session.respond(answers, options).await
                    }
                    DeliveryStoreCommand::Cancel(target, options) => {
                        session.cancel(target, options).await
                    }
                    DeliveryStoreCommand::Clear(options) => session.clear(options).await,
                    DeliveryStoreCommand::Compact(options) => session.compact(options).await,
                    DeliveryStoreCommand::End(reason, options) => {
                        session.end(reason, options).await
                    }
                };
                delivery.map(|delivery| (delivery, None))
            }
        };
        let delivery = match outcome {
            Ok((delivery, created)) => {
                let mut core = self.lock();
                if core.prewarm_generation != generation {
                    return Err(DeliveryDispatchError::PotentiallyCommitted {
                        session_id: Some(delivery.session_id().into()),
                        delivery_id: Some(delivery.delivery_id().into()),
                        reason: "store generation changed after dispatch".into(),
                    });
                }
                if let Some(session) = created {
                    let modern = core.modern.as_mut().expect("selected source");
                    modern.projection = Some(
                        adam_protocol::delivery_projection::DeliveryProjection::new(session.id()),
                    );
                    modern.session = Some(session);
                }
                delivery
            }
            Err(error) => {
                if matches!(error, DeliveryDispatchError::PotentiallyCommitted { .. }) {
                    let mut core = self.lock();
                    if core.prewarm_generation == generation {
                        let modern = core.modern.as_mut().expect("selected source");
                        if modern.session.is_none()
                            && let Some(id) = error.known_session_id()
                            && let Ok(session) = crate::delivery_session::DeliverySession::attach(
                                self.context.clone(),
                                adam_protocol::DeliverySessionState {
                                    stream_version: adam_protocol::SessionStreamVersion27,
                                    session_id: id.into(),
                                    next_line: 0,
                                },
                            )
                        {
                            modern.projection = Some(
                                adam_protocol::delivery_projection::DeliveryProjection::new(id),
                            );
                            modern.session = Some(session);
                        }
                        modern.uncertain = Some(error.clone());
                        modern.error = Some(error.to_string());
                        core.status = EveAgentStoreStatus::Error;
                    }
                }
                self.publish();
                return Err(error);
            }
        };
        self.delivery_follow(delivery.receipt().clone())
            .map_err(|error| DeliveryDispatchError::PotentiallyCommitted {
                session_id: Some(delivery.session_id().into()),
                delivery_id: Some(delivery.delivery_id().into()),
                reason: error.to_string(),
            })
    }
}

struct DeliverySubscription {
    store: std::sync::Weak<AgentStore<crate::message_reducer_types::EveMessageData>>,
    id: u64,
}
impl Drop for DeliverySubscription {
    fn drop(&mut self) {
        if let Some(store) = self.store.upgrade() {
            store.unsubscribe(self.id);
        }
    }
}
