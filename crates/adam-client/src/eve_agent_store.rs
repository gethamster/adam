//! The framework-agnostic eve frontend session store (`client/eve-agent-store.ts`,
//! `client/eve-agent-store-state.ts`, `client/eve-agent-store-helpers.ts`).
//!
//! `AgentStore` follows the `useSyncExternalStore` shape eve's own store is built around:
//! [`AgentStore::subscribe`] registers a plain notification callback (no payload) and
//! [`AgentStore::snapshot`] pulls the current, immutable [`EveAgentStoreSnapshot`]. A later
//! Leptos `use_agent` hook wraps exactly this pair (a `create_signal` driven by `subscribe`,
//! read through `snapshot`), the same way eve's React/Vue/Svelte hooks wrap the TS store.
//!
//! One [`crate::session_event_stream::SessionEventStream`] carries every turn's events, exactly
//! as eve's `#ensureStream()` does: [`AgentStore::send`]/[`AgentStore::respond`] each subscribe
//! a fresh reader from it and drive their [`MessageResponse`] via
//! [`MessageResponse::consume`] instead of opening an independent connection. A `send()` issued
//! with `turn_policy: Steer` while a turn is in flight is dispatched immediately over that same
//! shared connection (eve's steer semantics); any other call made while a turn is in flight is
//! rejected with [`StoreError::TurnInProgress`], matching eve's `#sendFollowUp` guard verbatim
//! (eve's JS client has no automatic queueing — it is steer-or-reject).
//!
//! Scope note versus eve: `resume()` (reattaching to a session with an already in-flight turn on
//! store construction) and `prepareSend` (a last-moment `clientContext` hook) are not
//! implemented.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use adam_protocol::command_results::CancelTurnResult;
use adam_protocol::input::InputResponse;
use adam_protocol::message::StreamEvent;
use adam_protocol::user_content::UserContent;
use tokio::sync::{Mutex, Notify, mpsc};

use crate::client::SessionContext;
use crate::eve_agent_projection::EveAgentProjection;
use crate::eve_agent_store_helpers::{is_settled_session_tail, to_terminal_stream_failure_error};
use crate::message_response::{EventStream, MessageResponse};
use crate::optimistic_message_submissions::OptimisticMessageSubmissions;
use crate::reducer::{EveAgentReducer, EveAgentReducerEvent};
use crate::session::{ClientSession, SessionError};
use crate::session_event_stream::{SessionEventReader, SessionEventStream, reader_as_event_stream};
use crate::types::{
    ClientSessionState, FollowSessionOptions, RespondTurnOptions, SendTurnOptions, SendTurnPayload,
    TurnPolicy,
};

/// Lifecycle state of an eve frontend session store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EveAgentStoreStatus {
    /// Idle; no turn in flight.
    Ready,
    /// Turn sent, awaiting the first event.
    Submitted,
    /// Events arriving.
    Streaming,
    /// Session creation, streaming, resume, or a turn failed.
    Error,
}

/// Immutable projected state of an eve frontend session store.
#[derive(Clone)]
pub struct EveAgentStoreSnapshot<TData> {
    pub data: TData,
    pub error: Option<String>,
    pub events: Vec<StreamEvent>,
    pub session: Option<ClientSessionState>,
    pub status: EveAgentStoreStatus,
}

/// Configuration for constructing an eve frontend session store.
pub struct EveAgentStoreInit {
    /// An already-attached or newly created session. When absent, the first `send()` creates one.
    pub session: Option<ClientSession>,
    /// Ordered prefix of the session stream used to rehydrate projected state.
    pub initial_events: Vec<StreamEvent>,
    /// Project a submitted user message before the server confirms it (default: true).
    pub optimistic: bool,
}

impl Default for EveAgentStoreInit {
    fn default() -> Self {
        Self {
            session: None,
            initial_events: Vec::new(),
            optimistic: true,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error("no active session")]
    NoActiveSession,
    /// Mirrors eve's `#sendFollowUp` guard message verbatim.
    #[error(
        "eve session is already processing a turn. Send a message with turnPolicy: \"steer\" to guide it at the next boundary."
    )]
    TurnInProgress,
    /// Mirrors eve's `#sendFollowUp` guard for a non-message follow-up (only messages can steer).
    #[error("An in-flight follow-up requires a message with turnPolicy: \"steer\".")]
    RespondCannotSteer,
}

type BoxedReducer<TData> = Box<dyn EveAgentReducer<TData> + Send + Sync>;

struct StoreState<TData> {
    projection: EveAgentProjection<TData, BoxedReducer<TData>>,
    optimistic: OptimisticMessageSubmissions,
    events: Vec<StreamEvent>,
    /// eve's `#seenEvents` (`protocol/event-dedupe.ts`): ids of every admitted event, so a live
    /// stream re-delivering the hydrated prefix (or a reconnect's overlap) is folded in once.
    seen_event_ids: HashSet<String>,
    error: Option<String>,
    status: EveAgentStoreStatus,
    session: Option<ClientSessionState>,
}

/// eve's `EventDeduper.admit`: events persisted before stream version 20 carry no id and are
/// always admitted; otherwise an id is admitted once.
fn admit_event(seen: &mut HashSet<String>, event: &StreamEvent) -> bool {
    match event.id() {
        None => true,
        Some(id) => seen.insert(id.to_string()),
    }
}

/// One logical (possibly steer-extended) turn: the original dispatch plus any accepted
/// mid-turn follow-ups, all read from the same shared [`SessionEventStream`] subscription.
struct ActiveTurn {
    accepted_followups: AtomicU64,
    received_followups: AtomicU64,
    completion: Notify,
    /// The response currently being gated — cancelling the store cancels this one (or, once a
    /// follow-up has been accepted, the whole session — see [`AgentStore::cancel`]).
    active_response: Mutex<Option<Arc<MessageResponse>>>,
    followups_tx: mpsc::UnboundedSender<(Arc<MessageResponse>, SessionEventReader)>,
}

/// Framework-agnostic eve frontend session store.
pub struct AgentStore<TData: Clone + Send + 'static> {
    context: SessionContext,
    session: Mutex<Option<ClientSession>>,
    stream: Mutex<Option<SessionEventStream>>,
    state: Mutex<StoreState<TData>>,
    active_turn: Mutex<Option<Arc<ActiveTurn>>>,
    subscribers: Mutex<HashMap<u64, Arc<dyn Fn() + Send + Sync>>>,
    next_id: AtomicU64,
}

impl<TData: Clone + Send + Sync + 'static> AgentStore<TData> {
    pub fn new(
        context: SessionContext,
        reducer: impl EveAgentReducer<TData> + Send + Sync + 'static,
        init: EveAgentStoreInit,
    ) -> Arc<Self> {
        let boxed: BoxedReducer<TData> = Box::new(reducer);
        let mut seen_event_ids = HashSet::new();
        let initial_events: Vec<StreamEvent> = init
            .initial_events
            .into_iter()
            .filter(|event| admit_event(&mut seen_event_ids, event))
            .collect();
        let events: Vec<EveAgentReducerEvent> = initial_events
            .iter()
            .cloned()
            .map(EveAgentReducerEvent::Server)
            .collect();
        let projection = EveAgentProjection::new(boxed, events);
        let session_state = init.session.as_ref().map(ClientSession::state);
        Arc::new(Self {
            context,
            session: Mutex::new(init.session),
            stream: Mutex::new(None),
            state: Mutex::new(StoreState {
                projection,
                optimistic: OptimisticMessageSubmissions::new(init.optimistic),
                events: initial_events,
                seen_event_ids,
                error: None,
                status: EveAgentStoreStatus::Ready,
                session: session_state,
            }),
            active_turn: Mutex::new(None),
            subscribers: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
        })
    }

    /// Registers a notification callback, called after every state change. Returns a
    /// subscription id for [`AgentStore::unsubscribe`].
    pub async fn subscribe(&self, callback: impl Fn() + Send + Sync + 'static) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        self.subscribers.lock().await.insert(id, Arc::new(callback));
        id
    }

    pub async fn unsubscribe(&self, id: u64) {
        self.subscribers.lock().await.remove(&id);
    }

    /// Pulls the current, immutable projected state.
    pub async fn snapshot(&self) -> EveAgentStoreSnapshot<TData> {
        let state = self.state.lock().await;
        EveAgentStoreSnapshot {
            data: state.projection.data().clone(),
            error: state.error.clone(),
            events: state.events.clone(),
            session: state.session.clone(),
            status: state.status,
        }
    }

    /// Sends a message, creating a session first if this store has none attached yet.
    ///
    /// If a turn is already in flight: with `options.turn_policy == Some(TurnPolicy::Steer)`,
    /// the message is dispatched immediately over the shared stream and this call resolves once
    /// the (now-extended) turn finally settles; otherwise it returns
    /// [`StoreError::TurnInProgress`] without sending anything, exactly like eve's client.
    pub async fn send(
        self: &Arc<Self>,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<(), StoreError> {
        let existing = self.active_turn.lock().await.clone();
        match existing {
            Some(turn) if options.turn_policy == Some(TurnPolicy::Steer) => {
                self.send_follow_up(message, options, turn).await
            }
            Some(_) => Err(StoreError::TurnInProgress),
            None => {
                self.run_turn(SendTurnPayload::Message { message, options })
                    .await
            }
        }
    }

    /// Answers pending HITL input requests on the attached session. Input responses can never
    /// steer an in-flight turn (matching eve's `#sendFollowUp`, which requires a message), so
    /// this rejects with [`StoreError::TurnInProgress`] while one is active.
    pub async fn respond(
        self: &Arc<Self>,
        responses: Vec<InputResponse>,
        options: RespondTurnOptions,
    ) -> Result<(), StoreError> {
        if self.active_turn.lock().await.is_some() {
            return Err(StoreError::TurnInProgress);
        }
        self.run_turn(SendTurnPayload::InputResponses {
            input_responses: responses,
            options,
        })
        .await
    }

    /// Requests cooperative cancellation of the active turn.
    ///
    /// Once a mid-turn follow-up has been accepted, eve cancels via the session instead of the
    /// (now superseded) original response; otherwise it cancels the response currently being
    /// gated, which itself waits for `turn.started` if necessary (see
    /// [`MessageResponse::cancel`]).
    pub async fn cancel(&self) -> Result<CancelTurnResult, StoreError> {
        let Some(turn) = self.active_turn.lock().await.clone() else {
            return Ok(CancelTurnResult::NoActiveTurn);
        };
        if turn.accepted_followups.load(Ordering::SeqCst) > 0 {
            let session = self
                .session
                .lock()
                .await
                .clone()
                .ok_or(StoreError::NoActiveSession)?;
            Ok(session.cancel(None).await.map_err(SessionError::from)?)
        } else {
            let response = turn.active_response.lock().await.clone();
            match response {
                Some(response) => Ok(response.cancel().await.map_err(SessionError::from)?),
                None => Ok(CancelTurnResult::NoActiveTurn),
            }
        }
    }

    /// Resets the session: detaches any local stream and clears events and projected data
    /// (`client/eve-agent-store.ts`'s `reset()`). The store instance and every existing
    /// [`AgentStore::subscribe`] registration remain valid — this notifies them once, with the
    /// now-cleared snapshot, exactly like eve's store mutating itself in place rather than being
    /// replaced. A turn in flight is not cancelled by this call; callers that want that should
    /// `cancel()` first (eve's own hook does not couple the two either).
    pub async fn reset(&self) {
        if let Some(stream) = self.stream.lock().await.take() {
            stream.close();
        }
        *self.session.lock().await = None;
        *self.active_turn.lock().await = None;
        {
            let mut state = self.state.lock().await;
            state.projection.reset();
            state.optimistic.reset();
            state.events.clear();
            state.seen_event_ids.clear();
            state.error = None;
            state.status = EveAgentStoreStatus::Ready;
            state.session = None;
        }
        self.notify().await;
    }

    async fn run_turn(self: &Arc<Self>, payload: SendTurnPayload) -> Result<(), StoreError> {
        self.set_status(EveAgentStoreStatus::Submitted).await;
        let submission_id = self.submit_optimistic(&payload).await;
        self.notify().await;

        let existing_session = self.session.lock().await.clone();
        let (response, reader) = match existing_session {
            Some(session) => {
                let stream = self.ensure_stream(session.clone()).await;
                let reader = stream.subscribe().await;
                let dispatched = match &payload {
                    SendTurnPayload::Message { message, options } => {
                        session.send(message.clone(), options.clone()).await
                    }
                    SendTurnPayload::InputResponses {
                        input_responses,
                        options,
                    } => {
                        session
                            .respond(input_responses.clone(), options.clone())
                            .await
                    }
                };
                match dispatched {
                    Ok(response) => (response, reader),
                    Err(error) => {
                        self.fail_submission(submission_id.as_deref(), &error.to_string())
                            .await;
                        return Err(error.into());
                    }
                }
            }
            None => {
                let SendTurnPayload::Message { message, options } = payload.clone() else {
                    self.fail_submission(
                        submission_id.as_deref(),
                        "An external eve session is required before answering.",
                    )
                    .await;
                    return Err(StoreError::NoActiveSession);
                };
                match ClientSession::create(self.context.clone(), message, options).await {
                    Ok((response, session)) => {
                        *self.session.lock().await = Some(session.clone());
                        {
                            let mut state = self.state.lock().await;
                            state.session = Some(session.state());
                        }
                        // The just-created session has no shared stream yet; start one now and
                        // subscribe to it, matching eve's `#dispatchTurn` (it reuses the
                        // creation response but reads it through a freshly subscribed reader).
                        let stream = self.ensure_stream(session.clone()).await;
                        let reader = stream.subscribe().await;
                        (response, reader)
                    }
                    Err(error) => {
                        self.fail_submission(submission_id.as_deref(), &error.to_string())
                            .await;
                        return Err(error.into());
                    }
                }
            }
        };

        self.drive_turn(submission_id, Arc::new(response), reader)
            .await
    }

    async fn send_follow_up(
        self: &Arc<Self>,
        message: UserContent,
        options: SendTurnOptions,
        turn: Arc<ActiveTurn>,
    ) -> Result<(), StoreError> {
        let session = self
            .session
            .lock()
            .await
            .clone()
            .ok_or(StoreError::NoActiveSession)?;
        let stream = self
            .stream
            .lock()
            .await
            .clone()
            .ok_or(StoreError::NoActiveSession)?;
        // Subscribe before dispatching so no event of the follow-up's own turn can be fanned
        // out and missed before this reader is registered.
        let reader = stream.subscribe().await;

        let payload = SendTurnPayload::Message {
            message: message.clone(),
            options: options.clone(),
        };
        let submission_id = self.submit_optimistic(&payload).await;
        self.notify().await;

        let response = match session.send(message, options).await {
            Ok(response) => Arc::new(response),
            Err(error) => {
                self.fail_submission(submission_id.as_deref(), &error.to_string())
                    .await;
                return Err(error.into());
            }
        };
        self.correlate_optimistic(submission_id.as_deref(), response.delivery_id.as_deref())
            .await;

        turn.accepted_followups.fetch_add(1, Ordering::SeqCst);
        // The channel only closes once every sender (one per accepted follow-up, all cloned
        // from the same original) is dropped; the receiving end in `drive_turn` outlives this.
        let _ = turn.followups_tx.send((response, reader));

        // Waits for this exact turn generation to end, matching eve's `await turn.completion`.
        loop {
            let notified = turn.completion.notified();
            let still_active = self
                .active_turn
                .lock()
                .await
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &turn));
            if !still_active {
                break;
            }
            notified.await;
        }
        Ok(())
    }

    async fn drive_turn(
        self: &Arc<Self>,
        submission_id: Option<String>,
        response: Arc<MessageResponse>,
        reader: SessionEventReader,
    ) -> Result<(), StoreError> {
        self.correlate_optimistic(submission_id.as_deref(), response.delivery_id.as_deref())
            .await;

        let (followups_tx, mut followups_rx) = mpsc::unbounded_channel();
        let turn = Arc::new(ActiveTurn {
            accepted_followups: AtomicU64::new(0),
            received_followups: AtomicU64::new(0),
            completion: Notify::new(),
            active_response: Mutex::new(Some(response.clone())),
            followups_tx,
        });
        *self.active_turn.lock().await = Some(turn.clone());

        self.consume_gated(response.consume(reader_as_event_stream(reader)))
            .await;

        loop {
            if turn.received_followups.load(Ordering::SeqCst)
                >= turn.accepted_followups.load(Ordering::SeqCst)
            {
                break;
            }
            let Some((followup_response, followup_reader)) = followups_rx.recv().await else {
                break;
            };
            *turn.active_response.lock().await = Some(followup_response.clone());
            self.consume_gated(followup_response.consume(reader_as_event_stream(followup_reader)))
                .await;
            turn.received_followups.fetch_add(1, Ordering::SeqCst);
        }

        *self.active_turn.lock().await = None;
        turn.completion.notify_waiters();
        self.finalize_status().await;
        Ok(())
    }

    async fn consume_gated(self: &Arc<Self>, mut gated: EventStream) {
        use futures::StreamExt;
        while let Some(item) = gated.next().await {
            match item {
                Ok(event) => self.apply_event(event).await,
                Err(error) => {
                    self.record_error(error.to_string()).await;
                    break;
                }
            }
        }
    }

    async fn apply_event(self: &Arc<Self>, event: StreamEvent) {
        let session_state = self.session.lock().await.as_ref().map(ClientSession::state);
        let failure = to_terminal_stream_failure_error(&event);
        let mut state = self.state.lock().await;
        if !admit_event(&mut state.seen_event_ids, &event) {
            return;
        }
        state.events.push(event.clone());
        if let Some(session_state) = session_state {
            state.session = Some(session_state);
        }
        if let Some(failure) = &failure {
            state.status = EveAgentStoreStatus::Error;
            state.error.get_or_insert_with(|| failure.to_string());
        } else if !is_settled_session_tail(&state.events) {
            state.status = EveAgentStoreStatus::Streaming;
        }
        let StoreState {
            optimistic,
            projection,
            ..
        } = &mut *state;
        if let Some(failure) = &failure {
            optimistic.fail_all(projection, &failure.to_string());
        }
        optimistic.apply(projection, event);
        drop(state);
        self.notify().await;
    }

    async fn record_error(&self, message: String) {
        let mut state = self.state.lock().await;
        state.status = EveAgentStoreStatus::Error;
        state.error.get_or_insert(message);
        drop(state);
        self.notify().await;
    }

    async fn finalize_status(&self) {
        let mut state = self.state.lock().await;
        state.status = if state.error.is_some() {
            EveAgentStoreStatus::Error
        } else {
            EveAgentStoreStatus::Ready
        };
        drop(state);
        self.notify().await;
    }

    async fn submit_optimistic(&self, payload: &SendTurnPayload) -> Option<String> {
        let mut state = self.state.lock().await;
        let event_start_index = state.events.len();
        let now = self.context.sleeper.now_millis();
        let StoreState {
            optimistic,
            projection,
            ..
        } = &mut *state;
        optimistic.submit(projection, payload, event_start_index, now)
    }

    async fn correlate_optimistic(&self, submission_id: Option<&str>, delivery_id: Option<&str>) {
        let mut state = self.state.lock().await;
        let events = state.events.clone();
        let StoreState {
            optimistic,
            projection,
            ..
        } = &mut *state;
        optimistic.correlate(projection, submission_id, delivery_id, &events);
    }

    async fn fail_submission(&self, submission_id: Option<&str>, message: &str) {
        let mut state = self.state.lock().await;
        let StoreState {
            optimistic,
            projection,
            ..
        } = &mut *state;
        optimistic.fail(projection, message, submission_id);
        state.status = EveAgentStoreStatus::Error;
        state.error = Some(message.to_string());
        drop(state);
        self.notify().await;
    }

    async fn set_status(&self, status: EveAgentStoreStatus) {
        self.state.lock().await.status = status;
        self.notify().await;
    }

    async fn notify(&self) {
        let subscribers: Vec<Arc<dyn Fn() + Send + Sync>> =
            self.subscribers.lock().await.values().cloned().collect();
        for callback in subscribers {
            callback();
        }
    }

    /// Returns the shared stream for `session`, creating one if none exists or the previous one
    /// ended (matching eve's `#ensureStream`, which reopens once the old stream is spent).
    async fn ensure_stream(&self, session: ClientSession) -> SessionEventStream {
        let mut guard = self.stream.lock().await;
        if let Some(stream) = &*guard
            && !stream.ended()
        {
            return stream.clone();
        }
        let new_stream = SessionEventStream::new(session, FollowSessionOptions::default());
        *guard = Some(new_stream.clone());
        new_stream
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::build_session_context;
    use crate::clock::FakeSleeper;
    use crate::message_reducer::default_message_reducer;
    use crate::message_reducer_types::EveMessageData;
    use crate::transport::{RedirectPolicy, ScriptedResponse, ScriptedTransport};
    use std::sync::atomic::AtomicUsize;

    fn context(transport: ScriptedTransport) -> SessionContext {
        let transport: Arc<dyn crate::transport::HttpTransport> = Arc::new(transport);
        build_session_context(
            "https://agent.example.com".to_string(),
            RedirectPolicy::default(),
            transport,
            Arc::new(FakeSleeper::new()),
            None,
            None,
        )
    }

    fn single_turn_transport() -> ScriptedTransport {
        ScriptedTransport::with_handler(|request| {
            if request.url.contains("/stream") {
                ScriptedResponse::ndjson(
                    200,
                    vec![("x-eve-stream-version".into(), "25".into())],
                    vec![
                        r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a","deliveryIds":["d0"]}}"#,
                        r#"{"type":"message.completed","data":{"finishReason":"stop","message":"hi","sequence":2,"stepIndex":0,"turnId":"t1"},"meta":{"at":"b","deliveryIds":["d0"]}}"#,
                        r#"{"type":"session.completed","meta":{"at":"c","deliveryIds":["d0"]}}"#,
                    ],
                )
            } else {
                ScriptedResponse::json(
                    200,
                    serde_json::json!({"sessionId": "s1", "deliveryId": "d0"}),
                )
            }
        })
    }

    #[tokio::test]
    async fn send_creates_a_session_and_reaches_ready_once_the_turn_completes() {
        let store = AgentStore::<EveMessageData>::new(
            context(single_turn_transport()),
            default_message_reducer(),
            EveAgentStoreInit::default(),
        );
        store
            .send(UserContent::Text("hi".into()), SendTurnOptions::default())
            .await
            .unwrap();
        let snapshot = store.snapshot().await;
        assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
        assert_eq!(
            snapshot.session.as_ref().map(|s| s.session_id.as_str()),
            Some("s1")
        );
        assert_eq!(snapshot.events.len(), 3);
        assert!(
            snapshot
                .data
                .messages
                .iter()
                .any(|m| m.role == crate::message_reducer_types::MessageRole::Assistant)
        );
    }

    #[tokio::test]
    async fn notifies_subscribers_as_the_turn_progresses() {
        let store = AgentStore::<EveMessageData>::new(
            context(single_turn_transport()),
            default_message_reducer(),
            EveAgentStoreInit::default(),
        );
        let notifications = Arc::new(AtomicUsize::new(0));
        let counted = notifications.clone();
        store
            .subscribe(move || {
                counted.fetch_add(1, Ordering::SeqCst);
            })
            .await;
        store
            .send(UserContent::Text("hi".into()), SendTurnOptions::default())
            .await
            .unwrap();
        assert!(notifications.load(Ordering::SeqCst) > 0);
    }

    /// White-box: directly installs an [`ActiveTurn`] to exercise the mutual-exclusion guard
    /// without racing real concurrent tasks (see the module's steer-semantics doc comment for
    /// why this shape needs a turn already in flight).
    fn make_active_turn() -> (
        Arc<ActiveTurn>,
        mpsc::UnboundedReceiver<(Arc<MessageResponse>, SessionEventReader)>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            Arc::new(ActiveTurn {
                accepted_followups: AtomicU64::new(0),
                received_followups: AtomicU64::new(0),
                completion: Notify::new(),
                active_response: Mutex::new(None),
                followups_tx: tx,
            }),
            rx,
        )
    }

    #[tokio::test]
    async fn a_non_steer_send_while_a_turn_is_active_is_rejected_without_dispatching() {
        let transport = ScriptedTransport::empty();
        let store = AgentStore::<EveMessageData>::new(
            context(transport),
            default_message_reducer(),
            EveAgentStoreInit::default(),
        );
        let (turn, _rx) = make_active_turn();
        *store.active_turn.lock().await = Some(turn);

        let result = store
            .send(
                UserContent::Text("guide it".into()),
                SendTurnOptions::default(),
            )
            .await;
        assert!(matches!(result, Err(StoreError::TurnInProgress)));
    }

    #[tokio::test]
    async fn respond_while_a_turn_is_active_is_rejected() {
        let transport = ScriptedTransport::empty();
        let store = AgentStore::<EveMessageData>::new(
            context(transport),
            default_message_reducer(),
            EveAgentStoreInit::default(),
        );
        let (turn, _rx) = make_active_turn();
        *store.active_turn.lock().await = Some(turn);

        let result = store.respond(vec![], RespondTurnOptions::default()).await;
        assert!(matches!(result, Err(StoreError::TurnInProgress)));
    }

    #[tokio::test]
    async fn a_steer_send_while_a_turn_is_active_dispatches_immediately_over_the_shared_stream() {
        let transport = ScriptedTransport::with_handler(|request| {
            assert!(
                !request.url.contains("/stream"),
                "a steer follow-up must not open its own stream"
            );
            ScriptedResponse::json(
                200,
                serde_json::json!({"sessionId": "s1", "deliveryId": "d1"}),
            )
        });
        let ctx = context(transport);
        let store = AgentStore::<EveMessageData>::new(
            ctx.clone(),
            default_message_reducer(),
            EveAgentStoreInit::default(),
        );

        // Install a session and a (never-driven, for this test) shared stream so `send_follow_up`
        // has somewhere to subscribe from, then mark a turn active.
        let session = ClientSession::from_state(
            ctx,
            ClientSessionState {
                session_id: "s1".into(),
                stream_index: 0,
            },
        );
        *store.session.lock().await = Some(session.clone());
        *store.stream.lock().await = Some(SessionEventStream::new(
            session,
            FollowSessionOptions::default(),
        ));
        let (turn, mut rx) = make_active_turn();
        *store.active_turn.lock().await = Some(turn.clone());

        let store_for_task = store.clone();
        let options = SendTurnOptions {
            turn_policy: Some(TurnPolicy::Steer),
            ..Default::default()
        };
        let handle = tokio::spawn(async move {
            store_for_task
                .send(UserContent::Text("guide it".into()), options)
                .await
        });

        // The follow-up's dispatched response arrives on the channel once `send_follow_up` has
        // sent its message and accepted the follow-up — signal the turn's end so the call can
        // return, exactly as `drive_turn`'s own drain loop would once it caught up.
        let (_response, _reader) = rx.recv().await.expect("a follow-up response was queued");
        assert_eq!(turn.accepted_followups.load(Ordering::SeqCst), 1);
        *store.active_turn.lock().await = None;
        turn.completion.notify_waiters();

        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn cancel_without_an_active_turn_reports_no_active_turn() {
        let store = AgentStore::<EveMessageData>::new(
            context(ScriptedTransport::empty()),
            default_message_reducer(),
            EveAgentStoreInit::default(),
        );
        assert!(matches!(
            store.cancel().await,
            Ok(CancelTurnResult::NoActiveTurn)
        ));
    }
}
