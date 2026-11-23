//! Ports of eve `client/eve-agent-store.test.ts` (42 of its 43 cases; parameterized cases run
//! every parameter).
//!
//! eve's `vi.spyOn(globalThis, "fetch")` queue becomes a [`MockFetch`] with one queue for POSTs
//! (session create/send/cancel) and one for GETs (stream connections). eve's queue is ordered by
//! call, which JS makes deterministic because the store opens its stream synchronously; the Rust
//! store opens it on a spawned task, so a turn's POST and its stream GET can reach the transport
//! in either order. A queue that is empty hangs until the request's signal aborts (the
//! un-mocked `fetch` never settling), so a follow's later reconnect cannot fail a test.
//!
//! Not portable: "rejects a prepared turn containing both a message and input responses" —
//! adam's `SendTurnPayload` is an enum, so a turn holding both cannot be constructed (eve's own
//! test needs an `as never` cast past its types).
//!
//! eve's `turnEvents()` fixture carries no `deliveryIds`; adam's accepted-message gate needs
//! them to find the turn's boundary, so the fixtures stamp `delivery_1` (the default accepted
//! delivery id) unless a case sets its own, as eve's cases that care do.
// The live-stream cases hold real connections open, so waits and bounds use real (tokio) time.
#![allow(clippy::disallowed_methods)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_client::Client;
use adam_client::cancel::CancelSignal;
use adam_client::clock::TokioSleeper;
use adam_client::eve_agent_store::{
    AgentStore, EveAgentStoreCallbacks, EveAgentStoreInit, EveAgentStoreStatus, StoreError,
    detach_eve_agent_store,
};
use adam_client::message_reducer::default_message_reducer;
use adam_client::message_reducer_types::{EveMessageData, EveMessagePart, MessageRole, RunState};
use adam_client::open_stream::{
    ResolvedStreamReconnectPolicyOptions, StreamReconnectPolicy, StreamReconnectRetryPolicy,
};
use adam_client::transport::{
    HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};
use adam_client::types::{
    ClientOptions, ClientSessionState, HeadersValue, SendTurnOptions, TurnPolicy,
};
use adam_protocol::command_results::CancelTurnResult;
use adam_protocol::message::{StreamEvent, StreamEventBody, stamp_test_events};
use adam_protocol::user_content::UserContent;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use serde_json::{Value, json};

type Response = Result<TransportResponse, TransportError>;
type Handler = Box<dyn FnOnce(TransportRequest) -> BoxFuture<'static, Response> + Send>;
type Fallback = Arc<dyn Fn(TransportRequest) -> BoxFuture<'static, Response> + Send + Sync>;

// ---------------------------------------------------------------------------------------------
// fetch mock
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Route {
    queue: VecDeque<Handler>,
    fallback: Option<Fallback>,
}

#[derive(Default)]
struct MockFetch {
    post: Mutex<Route>,
    get: Mutex<Route>,
    calls: Mutex<Vec<TransportRequest>>,
}

impl MockFetch {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn route(&self, method: Method) -> &Mutex<Route> {
        match method {
            Method::Post => &self.post,
            Method::Get => &self.get,
        }
    }

    fn once(
        &self,
        method: Method,
        handler: impl FnOnce(TransportRequest) -> BoxFuture<'static, Response> + Send + 'static,
    ) {
        self.route(method)
            .lock()
            .unwrap()
            .queue
            .push_back(Box::new(handler));
    }

    /// `mockResolvedValueOnce` / `mockRejectedValueOnce`.
    fn resolve(&self, method: Method, response: Response) {
        self.once(method, move |_| futures::future::ready(response).boxed());
    }

    /// `mockReturnValueOnce(deferred.promise)`: settles when the test sends the response.
    fn deferred(&self, method: Method) -> futures::channel::oneshot::Sender<Response> {
        let (tx, rx) = futures::channel::oneshot::channel();
        self.once(method, move |_| {
            async move {
                rx.await
                    .unwrap_or_else(|_| Err(TransportError::Other("deferred dropped".into())))
            }
            .boxed()
        });
        tx
    }

    /// A request that only settles by rejecting with an `AbortError` once its signal aborts.
    fn abortable(&self, method: Method) {
        self.once(method, |request| hang(request).boxed());
    }

    fn fallback(
        &self,
        method: Method,
        handler: impl Fn(TransportRequest) -> BoxFuture<'static, Response> + Send + Sync + 'static,
    ) {
        self.route(method).lock().unwrap().fallback = Some(Arc::new(handler));
    }

    fn calls(&self) -> Vec<TransportRequest> {
        self.calls.lock().unwrap().clone()
    }

    fn count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }

    fn of(&self, method: Method) -> Vec<TransportRequest> {
        self.calls()
            .into_iter()
            .filter(|call| call.method == method)
            .collect()
    }
}

async fn hang(request: TransportRequest) -> Response {
    match request.signal {
        Some(signal) => {
            signal.cancelled().await;
            Err(TransportError::Aborted)
        }
        None => futures::future::pending().await,
    }
}

#[async_trait::async_trait]
impl HttpTransport for MockFetch {
    async fn send(&self, request: TransportRequest) -> Response {
        self.calls.lock().unwrap().push(request.clone());
        let handler = {
            let mut route = self.route(request.method).lock().unwrap();
            match route.queue.pop_front() {
                Some(handler) => Ok(handler),
                None => Err(route.fallback.clone()),
            }
        };
        match handler {
            Ok(handler) => handler(request).await,
            Err(Some(fallback)) => fallback(request).await,
            Err(None) => hang(request).await,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// responses and fixtures
// ---------------------------------------------------------------------------------------------

fn json_response(status: u16, body: Value) -> Response {
    Ok(TransportResponse {
        status,
        headers: vec![
            ("content-type".into(), "application/json".into()),
            ("x-eve-session-id".into(), "session_1".into()),
        ],
        body: Box::pin(futures::stream::iter(vec![Ok(Bytes::from(
            body.to_string(),
        ))])),
    })
}

fn started_response(delivery_id: &str) -> Response {
    json_response(
        202,
        json!({ "ok": true, "sessionId": "session_1", "status": "accepted", "deliveryId": delivery_id }),
    )
}

fn started() -> Response {
    started_response("delivery_1")
}

fn accepted_cancellation_response() -> Response {
    json_response(
        200,
        json!({ "ok": true, "sessionId": "session_1", "status": "accepted" }),
    )
}

fn line(event: &StreamEvent) -> Result<Bytes, TransportError> {
    Ok(Bytes::from(format!(
        "{}\n",
        serde_json::to_string(event).unwrap()
    )))
}

fn stream_with(
    version: &str,
    tail_index: Option<i64>,
    chunks: Vec<Result<Bytes, TransportError>>,
) -> Response {
    let mut headers = vec![("x-eve-stream-version".to_string(), version.to_string())];
    if let Some(tail) = tail_index {
        headers.push(("x-eve-stream-tail-index".into(), tail.to_string()));
    }
    Ok(TransportResponse {
        status: 200,
        headers,
        body: Box::pin(futures::stream::iter(chunks)),
    })
}

fn stream_response(events: &[StreamEvent]) -> Response {
    stream_with("25", None, events.iter().map(line).collect())
}

/// eve's `boundedStreamResponse`: the events plus an `x-eve-stream-tail-index` header.
fn bounded(events: &[StreamEvent], tail_index: Option<i64>) -> Response {
    let tail = tail_index.unwrap_or(events.len() as i64 - 1);
    stream_with("25", Some(tail), events.iter().map(line).collect())
}

/// eve's `disconnectingStreamResponse`: the events, then `TypeError("terminated")`.
fn disconnecting(version: &str, mut chunks: Vec<Result<Bytes, TransportError>>) -> Response {
    chunks.push(Err(TransportError::Disconnected("terminated".into())));
    stream_with(version, None, chunks)
}

/// eve's `controlledStreamResponse`: the test emits events and closes the body by hand.
struct Controlled {
    tx: futures::channel::mpsc::UnboundedSender<Result<Bytes, TransportError>>,
}

impl Controlled {
    fn new(tail_index: Option<i64>) -> (Self, Response) {
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let mut headers = vec![("x-eve-stream-version".to_string(), "25".to_string())];
        if let Some(tail) = tail_index {
            headers.push(("x-eve-stream-tail-index".into(), tail.to_string()));
        }
        let response = Ok(TransportResponse {
            status: 200,
            headers,
            body: Box::pin(rx),
        });
        (Self { tx }, response)
    }

    fn emit(&self, event: &StreamEvent) {
        self.tx.unbounded_send(line(event)).unwrap();
    }

    fn close(&self) {
        self.tx.close_channel();
    }
}

fn body(kind: &str, data: Value) -> StreamEventBody {
    let value = if data.is_null() {
        json!({ "type": kind })
    } else {
        json!({ "type": kind, "data": data })
    };
    serde_json::from_value(value).unwrap_or_else(|error| panic!("{kind}: {error}"))
}

fn received(message: &str, sequence: u64, turn: &str) -> StreamEventBody {
    body(
        "message.received",
        json!({ "message": message, "sequence": sequence, "turnId": turn }),
    )
}

fn turn_started(sequence: u64, turn: &str) -> StreamEventBody {
    body(
        "turn.started",
        json!({ "sequence": sequence, "turnId": turn }),
    )
}

fn completed(message: &str, sequence: u64, step: u64, turn: &str) -> StreamEventBody {
    body(
        "message.completed",
        json!({ "finishReason": "stop", "message": message, "sequence": sequence, "stepIndex": step, "turnId": turn }),
    )
}

fn waiting() -> StreamEventBody {
    body(
        "session.waiting",
        json!({ "continuationToken": "session_1", "wait": "next-user-message" }),
    )
}

fn session_failed() -> StreamEventBody {
    body(
        "session.failed",
        json!({ "code": "SESSION_FAILED", "message": "Session failed.", "sessionId": "session_1" }),
    )
}

fn with_delivery(mut events: Vec<StreamEvent>, delivery: &str) -> Vec<StreamEvent> {
    for event in &mut events {
        if let Some(meta) = event.meta.as_mut() {
            meta.delivery_ids = Some(vec![delivery.into()]);
        }
    }
    events
}

fn delivered(event: &StreamEvent, delivery: &str) -> StreamEvent {
    with_delivery(vec![event.clone()], delivery).remove(0)
}

fn renamed(event: &StreamEvent, prefix: &str) -> StreamEvent {
    let mut event = event.clone();
    if let Some(meta) = event.meta.as_mut() {
        meta.id = Some(format!("{prefix}-{}", meta.id.clone().unwrap_or_default()));
    }
    event
}

fn turn_bodies() -> Vec<StreamEventBody> {
    vec![
        received("Hello", 0, "turn_1"),
        completed("Hi there.", 1, 0, "turn_1"),
        waiting(),
    ]
}

/// eve's `turnEvents()`.
fn turn_events() -> Vec<StreamEvent> {
    with_delivery(stamp_test_events(turn_bodies()), "delivery_1")
}

/// eve's `streamingTurnEvents()`.
fn streaming_turn_events() -> Vec<StreamEvent> {
    let append = |delta: &str, sequence: u64| {
        body(
            "message.appended",
            json!({ "messageDelta": delta, "sequence": sequence, "stepIndex": 0, "turnId": "turn_1" }),
        )
    };
    with_delivery(
        stamp_test_events(vec![
            received("Hello", 0, "turn_1"),
            turn_started(1, "turn_1"),
            append("Hel", 2),
            append("lo", 3),
            completed("Hello", 4, 0, "turn_1"),
            waiting(),
        ]),
        "delivery_1",
    )
}

fn ids(events: &[StreamEvent]) -> Vec<Option<String>> {
    events.iter().map(|e| e.id().map(str::to_string)).collect()
}

fn types(events: &[StreamEvent]) -> Vec<&'static str> {
    events.iter().map(StreamEvent::event_type).collect()
}

fn done_text(text: &str) -> EveMessagePart {
    EveMessagePart::Text {
        text: text.into(),
        state: Some(RunState::Done),
        step_index: Some(0),
    }
}

fn query(request: &TransportRequest, key: &str) -> Option<String> {
    url::Url::parse(&request.url)
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.into_owned())
}

fn path(request: &TransportRequest) -> String {
    url::Url::parse(&request.url).unwrap().path().to_string()
}

fn request_body(request: &TransportRequest) -> Value {
    serde_json::from_slice(request.body.as_ref().unwrap()).unwrap()
}

// ---------------------------------------------------------------------------------------------
// store harness
// ---------------------------------------------------------------------------------------------

type Store = Arc<AgentStore<EveMessageData>>;

fn create_store(mock: &Arc<MockFetch>, init: EveAgentStoreInit) -> Store {
    let client = Client::with_transport(
        ClientOptions::new("https://eve.test"),
        mock.clone(),
        Arc::new(TokioSleeper),
    );
    AgentStore::new(client.sessions.context(), default_message_reducer(), init)
}

fn attached(session_id: &str, stream_index: i64) -> EveAgentStoreInit {
    EveAgentStoreInit {
        initial_session: Some(ClientSessionState {
            session_id: session_id.into(),
            stream_index,
        }),
        ..Default::default()
    }
}

/// `vi.waitFor`.
async fn wait_for(what: &str, condition: impl Fn() -> bool) {
    for _ in 0..2_000 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn settle<T>(handle: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("task settled")
        .expect("task did not panic")
}

async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("future settled")
}

fn send(store: &Store, message: &str) -> tokio::task::JoinHandle<Result<(), StoreError>> {
    send_with(store, message, SendTurnOptions::default())
}

fn send_with(
    store: &Store,
    message: &str,
    options: SendTurnOptions,
) -> tokio::task::JoinHandle<Result<(), StoreError>> {
    let store = store.clone();
    let message = UserContent::Text(message.into());
    tokio::spawn(async move { store.send(message, options).await })
}

fn steer() -> SendTurnOptions {
    SendTurnOptions {
        turn_policy: Some(TurnPolicy::Steer),
        ..Default::default()
    }
}

fn status(store: &Store) -> EveAgentStoreStatus {
    store.snapshot().status
}

fn on_error_log(store: &Store) -> Arc<Mutex<Vec<String>>> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = log.clone();
    store.set_callbacks(EveAgentStoreCallbacks {
        on_error: Some(Arc::new(move |error| {
            sink.lock().unwrap().push(error.to_string())
        })),
        ..Default::default()
    });
    log
}

fn streaming_text_log(store: &Store) -> Arc<Mutex<Vec<String>>> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let (sink, observed) = (log.clone(), Arc::downgrade(store));
    store.subscribe(move || {
        let Some(store) = observed.upgrade() else {
            return;
        };
        if let Some(EveMessagePart::Text {
            text,
            state: Some(RunState::Streaming),
            ..
        }) = store
            .snapshot()
            .data
            .messages
            .last()
            .and_then(|m| m.parts.last())
        {
            sink.lock().unwrap().push(text.clone());
        }
    });
    log
}

fn has_optimistic(store: &Store) -> bool {
    store
        .snapshot()
        .data
        .messages
        .iter()
        .any(|m| m.metadata.optimistic)
}

fn last_parts(store: &Store) -> Vec<EveMessagePart> {
    store
        .snapshot()
        .data
        .messages
        .last()
        .map(|m| m.parts.clone())
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------------------------
// EveAgentStore prewarming
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn settles_a_send_aborted_during_preparation_without_creating_a_session() {
    let mock = MockFetch::new();
    let store = create_store(&mock, EveAgentStoreInit::default());
    store.set_callbacks(EveAgentStoreCallbacks {
        prepare_send: Some(Arc::new(|_| futures::future::pending().boxed())),
        ..Default::default()
    });
    let controller = CancelSignal::new();
    let sending = send_with(
        &store,
        "Hello",
        SendTurnOptions {
            signal: Some(controller.clone()),
            ..Default::default()
        },
    );
    controller.cancel();
    settle(sending).await.unwrap();
    assert_eq!(mock.count(), 0);
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn aborts_a_send_waiting_for_prewarm_without_cancelling_shared_session_creation() {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    let (_live, live_response) = Controlled::new(None);
    mock.resolve(Method::Get, live_response);
    let store = create_store(&mock, EveAgentStoreInit::default());
    let prewarm = store.prewarm();
    let controller = CancelSignal::new();
    let sending = send_with(
        &store,
        "Hello",
        SendTurnOptions {
            signal: Some(controller.clone()),
            ..Default::default()
        },
    );
    wait_for("the prewarm request", || mock.count() == 1).await;
    wait_for("the send to start", || {
        status(&store) == EveAgentStoreStatus::Submitted
    })
    .await;
    controller.cancel();
    settle(sending).await.unwrap();
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
    assert!(!mock.calls()[0].signal.as_ref().unwrap().is_cancelled());
    accepted.send(started()).ok().unwrap();
    within(prewarm).await.unwrap();
    assert_eq!(
        store.snapshot().session.map(|s| s.session_id),
        Some("session_1".to_string())
    );
    assert_eq!(mock.of(Method::Post).len(), 1);
}

async fn aborts_prewarm_transport_on(action: &str) {
    let mock = MockFetch::new();
    mock.fallback(Method::Post, |request| hang(request).boxed());
    mock.fallback(Method::Get, |request| hang(request).boxed());
    let store = create_store(&mock, EveAgentStoreInit::default());
    let prewarm = store.prewarm();
    let sending = send(&store, "Hello");
    wait_for("the prewarm request", || mock.count() == 1).await;
    wait_for("the send to start", || {
        status(&store) == EveAgentStoreStatus::Submitted
    })
    .await;
    if action == "reset" {
        store.reset();
    } else {
        detach_eve_agent_store(&store);
    }
    let error = within(prewarm).await.unwrap_err();
    assert!(error.is_abort(), "{error:?}");
    settle(sending).await.unwrap();
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.error, None);
    assert_eq!(snapshot.session, None);
}

#[tokio::test]
async fn aborts_prewarm_transport_on_reset() {
    aborts_prewarm_transport_on("reset").await;
}

#[tokio::test]
async fn aborts_prewarm_transport_on_detach() {
    aborts_prewarm_transport_on("detach").await;
}

#[tokio::test]
async fn reports_a_standalone_creation_failure_and_allows_another_prewarm() {
    let mock = MockFetch::new();
    mock.resolve(
        Method::Post,
        Err(TransportError::Other("create failed".into())),
    );
    mock.resolve(Method::Post, started());
    mock.resolve(
        Method::Get,
        stream_response(&stamp_test_events(vec![waiting()])),
    );
    let store = create_store(&mock, EveAgentStoreInit::default());
    let errors = on_error_log(&store);

    let error = within(store.prewarm()).await.unwrap_err();
    assert_eq!(error.to_string(), "create failed");
    assert_eq!(status(&store), EveAgentStoreStatus::Error);
    assert_eq!(store.snapshot().error.as_deref(), Some("create failed"));
    assert_eq!(*errors.lock().unwrap(), ["create failed"]);

    within(store.prewarm()).await.unwrap();
    wait_for("the stream request", || mock.count() == 3).await;
    let snapshot = store.snapshot();
    assert_eq!(
        snapshot.session.map(|s| s.session_id),
        Some("session_1".to_string())
    );
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.error, None);
}

#[tokio::test]
async fn rejects_prewarm_when_the_first_send_it_joined_fails_to_create_a_session() {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    let store = create_store(&mock, EveAgentStoreInit::default());
    let errors = on_error_log(&store);

    let sending = send(&store, "Hello");
    wait_for("the send to start", || {
        status(&store) == EveAgentStoreStatus::Submitted
    })
    .await;
    let prewarm = store.prewarm();
    wait_for("the create request", || mock.count() == 1).await;
    accepted
        .send(Err(TransportError::Other("create failed".into())))
        .ok()
        .unwrap();
    settle(sending).await.unwrap();
    assert_eq!(
        within(prewarm).await.unwrap_err().to_string(),
        "create failed"
    );

    let snapshot = store.snapshot();
    assert_eq!(snapshot.session, None);
    assert_eq!(snapshot.status, EveAgentStoreStatus::Error);
    assert_eq!(*errors.lock().unwrap(), ["create failed"]);
}

async fn retries_a_waiting_send_after_prewarm_fails(send_fails: bool) {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    if send_fails {
        mock.resolve(
            Method::Post,
            Err(TransportError::Other("send failed".into())),
        );
    } else {
        mock.resolve(Method::Post, started());
        mock.resolve(Method::Get, stream_response(&turn_events()));
    }
    let store = create_store(&mock, EveAgentStoreInit::default());
    let errors = on_error_log(&store);

    let prewarm = store.prewarm();
    let sending = send(&store, "Hello");
    wait_for("the prewarm request", || mock.count() == 1).await;
    wait_for("the send to start", || {
        status(&store) == EveAgentStoreStatus::Submitted
    })
    .await;
    accepted
        .send(Err(TransportError::Other("prewarm failed".into())))
        .ok()
        .unwrap();
    assert_eq!(
        within(prewarm).await.unwrap_err().to_string(),
        "prewarm failed"
    );
    settle(sending).await.unwrap();

    let posts = mock.of(Method::Post);
    assert_eq!(path(&posts[1]), "/eve/v1/session");
    assert_eq!(request_body(&posts[1])["message"], "Hello");
    let snapshot = store.snapshot();
    if send_fails {
        assert_eq!(mock.count(), 2);
        assert_eq!(*errors.lock().unwrap(), ["send failed"]);
        assert_eq!(snapshot.error.as_deref(), Some("send failed"));
        assert_eq!(snapshot.status, EveAgentStoreStatus::Error);
    } else {
        assert_eq!(mock.count(), 3);
        assert!(errors.lock().unwrap().is_empty());
        assert_eq!(snapshot.error, None);
        assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
        assert_eq!(
            snapshot.session.map(|s| s.session_id),
            Some("session_1".to_string())
        );
    }
}

#[tokio::test]
async fn retries_a_waiting_send_after_prewarm_fails_send_fails_false() {
    retries_a_waiting_send_after_prewarm_fails(false).await;
}

#[tokio::test]
async fn retries_a_waiting_send_after_prewarm_fails_send_fails_true() {
    retries_a_waiting_send_after_prewarm_fails(true).await;
}

async fn does_not_retry_a_waiting_send_after(action: &str) {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    let store = create_store(&mock, EveAgentStoreInit::default());
    let errors = on_error_log(&store);

    let prewarm = store.prewarm();
    let sending = send(&store, "Hello");
    wait_for("the prewarm request", || mock.count() == 1).await;
    wait_for("the send to start", || {
        status(&store) == EveAgentStoreStatus::Submitted
    })
    .await;
    if action == "reset" {
        store.reset();
    } else {
        detach_eve_agent_store(&store);
    }
    accepted
        .send(Err(TransportError::Other("prewarm failed".into())))
        .ok()
        .unwrap();
    assert_eq!(
        within(prewarm).await.unwrap_err().to_string(),
        "prewarm failed"
    );
    settle(sending).await.unwrap();

    assert_eq!(mock.count(), 1);
    assert!(errors.lock().unwrap().is_empty());
    let snapshot = store.snapshot();
    assert_eq!(snapshot.session, None);
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn does_not_retry_a_waiting_send_after_reset() {
    does_not_retry_a_waiting_send_after("reset").await;
}

#[tokio::test]
async fn does_not_retry_a_waiting_send_after_detach() {
    does_not_retry_a_waiting_send_after("detach").await;
}

#[tokio::test]
async fn shares_one_creation_request_without_starting_a_turn() {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    mock.resolve(
        Method::Get,
        stream_response(&stamp_test_events(vec![waiting()])),
    );
    let store = create_store(&mock, EveAgentStoreInit::default());
    let finished = Arc::new(AtomicUsize::new(0));
    let prepared = Arc::new(AtomicUsize::new(0));
    let sessions = Arc::new(Mutex::new(Vec::new()));
    {
        let (finished, prepared, sessions) = (finished.clone(), prepared.clone(), sessions.clone());
        store.set_callbacks(EveAgentStoreCallbacks {
            on_finish: Some(Arc::new(move |_| {
                finished.fetch_add(1, Ordering::SeqCst);
            })),
            on_session_change: Some(Arc::new(move |session| {
                sessions.lock().unwrap().push(session.cloned())
            })),
            prepare_send: Some(Arc::new(move |input| {
                prepared.fetch_add(1, Ordering::SeqCst);
                futures::future::ready(input).boxed()
            })),
            ..Default::default()
        });
    }

    let first = store.prewarm();
    let second = store.prewarm();
    wait_for("the create request", || mock.count() == 1).await;
    accepted
        .send(json_response(
            202,
            json!({ "ok": true, "sessionId": "session_1", "status": "accepted" }),
        ))
        .ok()
        .unwrap();
    within(first).await.unwrap();
    within(second).await.unwrap();

    assert_eq!(mock.of(Method::Post).len(), 1);
    assert!(mock.calls()[0].body.is_none());
    let snapshot = store.snapshot();
    assert_eq!(
        snapshot.session.map(|s| s.session_id),
        Some("session_1".to_string())
    );
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert!(sessions.lock().unwrap().contains(&Some(ClientSessionState {
        session_id: "session_1".into(),
        stream_index: 0,
    })));
    assert_eq!(prepared.load(Ordering::SeqCst), 0);
    assert_eq!(finished.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn discards_a_creation_result_after_reset() {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    let store = create_store(&mock, EveAgentStoreInit::default());

    let prewarm = store.prewarm();
    store.reset();
    accepted
        .send(json_response(
            202,
            json!({ "ok": true, "sessionId": "stale_session", "status": "accepted" }),
        ))
        .ok()
        .unwrap();
    within(prewarm).await.unwrap();

    assert_eq!(store.snapshot().session, None);
}

#[tokio::test]
async fn sends_before_any_stream_event_and_keeps_one_stream_across_turns() {
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    let accepted = mock.deferred(Method::Post);
    mock.resolve(Method::Get, live_response);
    mock.fallback(Method::Post, |_| futures::future::ready(started()).boxed());
    let store = create_store(&mock, EveAgentStoreInit::default());
    let events = turn_events();

    let prewarm = store.prewarm();
    let first = send(&store, "Hello");
    wait_for("the send to start", || {
        status(&store) == EveAgentStoreStatus::Submitted
    })
    .await;
    accepted.send(started()).ok().unwrap();
    within(prewarm).await.unwrap();
    assert!(store.snapshot().events.is_empty());
    wait_for("the first message request", || mock.count() == 3).await;
    for event in &events {
        live.emit(event);
    }
    settle(first).await.unwrap();
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);

    let second = send(&store, "Hello again");
    wait_for("the second message request", || mock.count() == 4).await;
    for event in &events {
        live.emit(&renamed(event, "second"));
    }
    settle(second).await.unwrap();
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
    assert_eq!(mock.of(Method::Get).len(), 1);
    assert_eq!(store.snapshot().session.unwrap().stream_index, 6);
}

#[tokio::test]
async fn projects_a_background_turn_that_arrives_while_another_message_is_being_accepted() {
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    mock.resolve(Method::Get, live_response);
    let accepted = mock.deferred(Method::Post);
    let store = create_store(&mock, attached("session_1", 0));
    let sending = send(&store, "Next question");
    wait_for("the stream and message requests", || mock.count() == 2).await;

    let background = with_delivery(
        stamp_test_events(vec![
            turn_started(0, "turn_background"),
            completed("Background result", 1, 0, "turn_background"),
            waiting(),
        ]),
        "background-delivery",
    );
    for event in &background {
        live.emit(event);
    }
    wait_for("the background turn", || store.snapshot().events.len() == 3).await;
    assert!(has_optimistic(&store));

    accepted
        .send(started_response("message-delivery"))
        .ok()
        .unwrap();
    let message_turn: Vec<StreamEvent> = with_delivery(turn_events(), "message-delivery")
        .iter()
        .map(|event| renamed(event, "message"))
        .collect();
    for event in &message_turn {
        live.emit(event);
    }
    wait_for("the message turn", || store.snapshot().events.len() == 6).await;
    settle(sending).await.unwrap();

    let snapshot = store.snapshot();
    let expected: Vec<StreamEvent> = background.iter().chain(&message_turn).cloned().collect();
    assert_eq!(snapshot.events, expected);
    assert!(!has_optimistic(&store));
    let roles: Vec<MessageRole> = snapshot.data.messages.iter().map(|m| m.role).collect();
    assert!(roles.contains(&MessageRole::User));
    assert!(roles.contains(&MessageRole::Assistant));
    assert_eq!(mock.count(), 2);
}

#[tokio::test]
async fn honors_a_sends_disabled_reconnect_policy_on_an_existing_prewarmed_stream() {
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, live_response);
    mock.resolve(Method::Post, started());
    let store = create_store(&mock, EveAgentStoreInit::default());
    within(store.prewarm()).await.unwrap();
    wait_for("the prewarmed stream", || mock.count() == 2).await;
    let sending = send_with(
        &store,
        "Hello",
        SendTurnOptions {
            stream_reconnect_policy: Some(StreamReconnectPolicy::Disabled),
            ..Default::default()
        },
    );
    wait_for("the message request", || mock.count() == 3).await;
    live.close();
    settle(sending).await.unwrap();
    assert_eq!(status(&store), EveAgentStoreStatus::Error);
    assert_eq!(mock.count(), 3);
}

#[tokio::test]
async fn uses_the_latest_turn_headers_when_the_continuous_stream_reconnects() {
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    let (_reconnected, reconnected_response) = Controlled::new(None);
    let deliveries = Arc::new(AtomicUsize::new(0));
    mock.fallback(Method::Post, move |_| {
        let n = deliveries.fetch_add(1, Ordering::SeqCst) + 1;
        futures::future::ready(started_response(&format!("delivery_{n}"))).boxed()
    });
    let authorizations = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let responses = Arc::new(Mutex::new(VecDeque::from([
        live_response,
        reconnected_response,
    ])));
    {
        let authorizations = authorizations.clone();
        mock.fallback(Method::Get, move |request| {
            authorizations.lock().unwrap().push(
                request
                    .headers
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
                    .map(|(_, value)| value.clone()),
            );
            match responses.lock().unwrap().pop_front() {
                Some(response) => futures::future::ready(response).boxed(),
                None => hang(request).boxed(),
            }
        });
    }
    let store = create_store(&mock, attached("session_1", 0));
    let events: Vec<StreamEvent> = stamp_test_events(turn_bodies());
    let emit_turn = |delivery: &str, prefix: &str| {
        for event in &events {
            live.emit(&renamed(&delivered(event, delivery), prefix));
        }
    };
    let bearer = |token: &str| {
        Some(vec![(
            "authorization".to_string(),
            format!("Bearer {token}"),
        )])
    };

    let first = send_with(
        &store,
        "Hello",
        SendTurnOptions {
            headers: bearer("old"),
            stream_reconnect_policy: Some(StreamReconnectPolicy::Configured(
                ResolvedStreamReconnectPolicyOptions {
                    stream_idle_reconnect_policy: Some(StreamReconnectRetryPolicy {
                        base_delay_ms: Some(1),
                        max_attempts: Some(5),
                        max_delay_ms: Some(1),
                    }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        },
    );
    wait_for("the first turn's requests", || mock.count() == 2).await;
    emit_turn("delivery_1", "first");
    settle(first).await.unwrap();

    let second = send_with(
        &store,
        "Hello again",
        SendTurnOptions {
            headers: bearer("fresh"),
            ..Default::default()
        },
    );
    wait_for("the second message request", || mock.count() == 3).await;
    emit_turn("delivery_2", "second");
    settle(second).await.unwrap();

    live.close();
    wait_for("the reconnect", || {
        authorizations.lock().unwrap().len() == 2
    })
    .await;
    assert_eq!(
        *authorizations.lock().unwrap(),
        [
            Some("Bearer old".to_string()),
            Some("Bearer fresh".to_string())
        ]
    );
}

// ---------------------------------------------------------------------------------------------
// EveAgentStore stream overlap
// ---------------------------------------------------------------------------------------------

async fn assert_split_message_reconnects(prefix: Response, tail: &[StreamEvent]) {
    let mock = MockFetch::new();
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, prefix);
    mock.resolve(Method::Get, stream_response(tail));
    let store = create_store(&mock, EveAgentStoreInit::default());
    let streaming_text = streaming_text_log(&store);

    settle(send(&store, "Hello")).await.unwrap();

    let seen = streaming_text.lock().unwrap().clone();
    assert!(seen.iter().any(|t| t == "Hel"), "{seen:?}");
    assert!(seen.iter().any(|t| t == "Hello"), "{seen:?}");
    assert!(last_parts(&store).contains(&done_text("Hello")));
    let starts: Vec<Option<String>> = mock
        .of(Method::Get)
        .iter()
        .map(|request| query(request, "startIndex"))
        .collect();
    assert_eq!(starts[..2], [None, Some("3".to_string())]);
}

#[tokio::test]
async fn reconstructs_a_split_message_across_an_in_memory_stream_reconnect() {
    let events = streaming_turn_events();
    assert_split_message_reconnects(
        disconnecting("25", events[..3].iter().map(line).collect()),
        &events[3..],
    )
    .await;
}

async fn reconstructs_a_split_message_across_a_legacy_reconnect(legacy_version: &str) {
    let current = streaming_turn_events();
    let mut legacy_append = serde_json::to_value(&current[2]).unwrap();
    legacy_append["data"]["messageSoFar"] = json!("Hel");
    let mut chunks: Vec<Result<Bytes, TransportError>> = current[..2].iter().map(line).collect();
    chunks.push(Ok(Bytes::from(format!("{legacy_append}\n"))));
    assert_split_message_reconnects(disconnecting(legacy_version, chunks), &current[3..]).await;
}

#[tokio::test]
async fn reconstructs_a_split_message_across_a_v21_to_v25_reconnect() {
    reconstructs_a_split_message_across_a_legacy_reconnect("21").await;
}

#[tokio::test]
async fn reconstructs_a_split_message_across_a_v24_to_v25_reconnect() {
    reconstructs_a_split_message_across_a_legacy_reconnect("24").await;
}

#[tokio::test]
async fn folds_an_initial_events_prefix_that_the_live_stream_re_delivers_in_once() {
    let events = turn_events();
    let mock = MockFetch::new();
    mock.resolve(Method::Post, started());
    // The server-rendered prefix is replayed ahead of the live tail.
    mock.resolve(Method::Get, stream_response(&events));
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: events[..2].to_vec(),
            ..Default::default()
        },
    );
    let seen = Arc::new(Mutex::new(Vec::new()));
    {
        let seen = seen.clone();
        store.set_callbacks(EveAgentStoreCallbacks {
            on_event: Some(Arc::new(move |event| {
                seen.lock().unwrap().push(event.clone())
            })),
            ..Default::default()
        });
    }

    settle(send(&store, "Hello")).await.unwrap();

    // Only the events the prefix did not already carry reach subscribers.
    assert_eq!(ids(&seen.lock().unwrap()), ids(&events[2..]));
    let snapshot = store.snapshot();
    assert_eq!(ids(&snapshot.events), ids(&events));
    let assistant: Vec<_> = snapshot
        .data
        .messages
        .iter()
        .filter(|m| m.role == MessageRole::Assistant)
        .collect();
    assert_eq!(assistant.len(), 1);
    assert_eq!(
        assistant[0].parts,
        [EveMessagePart::StepStart, done_text("Hi there.")]
    );
}

#[tokio::test]
async fn applies_a_pre_v20_event_whose_envelope_has_no_id() {
    let mut legacy: StreamEvent = serde_json::from_value(json!({
        "type": "message.completed",
        "data": { "finishReason": "stop", "message": "Legacy response.", "sequence": 1, "stepIndex": 0, "turnId": "turn_legacy" },
        "meta": { "at": "2026-07-27T18:04:11.912Z" },
    }))
    .unwrap();
    legacy.meta.as_mut().unwrap().delivery_ids = Some(vec!["delivery_1".into()]);
    let boundary = with_delivery(stamp_test_events(vec![waiting()]), "delivery_1").remove(0);
    let mock = MockFetch::new();
    mock.resolve(Method::Post, started());
    mock.resolve(
        Method::Get,
        stream_response(&[legacy.clone(), boundary.clone()]),
    );
    let store = create_store(&mock, EveAgentStoreInit::default());
    let seen = Arc::new(Mutex::new(Vec::new()));
    {
        let seen = seen.clone();
        store.set_callbacks(EveAgentStoreCallbacks {
            on_event: Some(Arc::new(move |event| {
                seen.lock().unwrap().push(event.clone())
            })),
            ..Default::default()
        });
    }

    settle(send(&store, "Hello")).await.unwrap();

    assert_eq!(*seen.lock().unwrap(), [legacy.clone(), boundary.clone()]);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.events, [legacy, boundary]);
    let assistant = snapshot
        .data
        .messages
        .iter()
        .find(|m| m.role == MessageRole::Assistant)
        .unwrap();
    assert_eq!(
        assistant.parts,
        [EveMessagePart::StepStart, done_text("Legacy response.")]
    );
}

#[tokio::test]
async fn re_admits_events_after_reset_clears_the_window() {
    let events = turn_events();
    let mock = MockFetch::new();
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: events.clone(),
            ..Default::default()
        },
    );
    assert_eq!(store.snapshot().events.len(), 3);

    store.reset();
    assert!(store.snapshot().events.is_empty());

    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, stream_response(&events));
    settle(send(&store, "Hello")).await.unwrap();

    // A fresh session must not have the retired ids held against it.
    assert_eq!(ids(&store.snapshot().events), ids(&events));
}

// ---------------------------------------------------------------------------------------------
// EveAgentStore session resume
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn resumes_an_unused_prewarmed_session_and_sends_its_first_message_on_the_same_stream() {
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(Some(-1));
    mock.resolve(Method::Get, live_response);
    mock.resolve(Method::Post, started());
    let store = create_store(&mock, attached("session_1", 0));
    let resuming = store.resume();

    wait_for("ready", || status(&store) == EveAgentStoreStatus::Ready).await;
    within(resuming).await.unwrap();
    assert!(store.snapshot().events.is_empty());

    let sending = send(&store, "Hello");
    wait_for("the message request", || mock.count() == 2).await;
    for event in turn_events() {
        live.emit(&event);
    }
    settle(sending).await.unwrap();

    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    let roles: Vec<MessageRole> = snapshot.data.messages.iter().map(|m| m.role).collect();
    assert_eq!(roles, [MessageRole::User, MessageRole::Assistant]);
    assert_eq!(path(&mock.of(Method::Post)[0]), "/eve/v1/session/session_1");
    assert_eq!(mock.of(Method::Get).len(), 1);
}

async fn settles_steering_received_while_following_a_resumed_turn(optimistic: bool) {
    let events: Vec<StreamEvent> = stamp_test_events(vec![
        received("First", 0, "turn_0"),
        turn_started(1, "turn_0"),
        received("Instead", 2, "turn_0"),
        completed("Updated reply.", 3, 0, "turn_0"),
        waiting(),
    ])
    .into_iter()
    .enumerate()
    .map(|(index, event)| {
        if index < 2 {
            event
        } else {
            delivered(&event, "delivery_1")
        }
    })
    .collect();
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(Some(1));
    live.emit(&events[0]);
    live.emit(&events[1]);
    mock.resolve(Method::Get, live_response);
    mock.resolve(Method::Post, started());
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            optimistic,
            ..attached("session_1", 0)
        },
    );
    let finished = Arc::new(AtomicUsize::new(0));
    {
        let finished = finished.clone();
        store.set_callbacks(EveAgentStoreCallbacks {
            on_finish: Some(Arc::new(move |_| {
                finished.fetch_add(1, Ordering::SeqCst);
            })),
            ..Default::default()
        });
    }
    let resuming = store.resume();
    wait_for("streaming", || {
        status(&store) == EveAgentStoreStatus::Streaming
    })
    .await;

    let steering = send_with(&store, "Instead", steer());
    wait_for("the steering request", || mock.count() == 2).await;
    for event in &events[2..] {
        live.emit(event);
    }

    wait_for("ready", || status(&store) == EveAgentStoreStatus::Ready).await;
    within(resuming).await.unwrap();
    settle(steering).await.unwrap();
    assert_eq!(store.snapshot().events, events);
    assert_eq!(finished.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn settles_steering_received_while_following_a_resumed_turn_optimistic_true() {
    settles_steering_received_while_following_a_resumed_turn(true).await;
}

#[tokio::test]
async fn settles_steering_received_while_following_a_resumed_turn_optimistic_false() {
    settles_steering_received_while_following_a_resumed_turn(false).await;
}

#[tokio::test]
async fn finishes_a_settled_replay_without_waiting_for_the_probe_stream_to_idle() {
    let events = turn_events();
    let mock = MockFetch::new();
    let (_probe, probe_response) = Controlled::new(Some(events.len() as i64 - 1));
    mock.resolve(Method::Get, bounded(&events, None));
    mock.resolve(Method::Get, probe_response);
    let store = create_store(&mock, attached("session_1", 0));

    within(store.resume()).await.unwrap();

    let snapshot = store.snapshot();
    assert_eq!(snapshot.events, events);
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn continues_a_split_message_from_a_complete_hydrated_prefix() {
    let events = streaming_turn_events();
    let prefix = events[..3].to_vec();
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&events[3..4], Some(3)));
    mock.resolve(Method::Get, stream_response(&events[4..]));
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: prefix.clone(),
            ..attached("session_1", prefix.len() as i64)
        },
    );
    let streaming_text = streaming_text_log(&store);

    within(store.resume()).await.unwrap();

    assert_eq!(
        query(&mock.of(Method::Get)[0], "startIndex"),
        Some(prefix.len().to_string())
    );
    assert!(streaming_text.lock().unwrap().iter().any(|t| t == "Hello"));
    assert!(last_parts(&store).contains(&done_text("Hello")));
}

#[tokio::test]
async fn replays_a_split_message_from_index_zero_when_only_its_cursor_was_retained() {
    let events = streaming_turn_events();
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&events[..4], Some(3)));
    mock.resolve(Method::Get, stream_response(&events[4..]));
    let store = create_store(&mock, attached("session_1", 3));
    let streaming_text = streaming_text_log(&store);

    within(store.resume()).await.unwrap();

    assert_eq!(query(&mock.of(Method::Get)[0], "startIndex"), None);
    assert!(streaming_text.lock().unwrap().iter().any(|t| t == "Hello"));
    assert!(last_parts(&store).contains(&done_text("Hello")));
}

#[tokio::test]
async fn keeps_a_settled_hydrated_snapshot_resuming_until_catch_up_returns_ready() {
    let events = turn_events();
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&[], Some(events.len() as i64 - 1)));
    mock.resolve(Method::Get, bounded(&[], Some(events.len() as i64 - 1)));
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: events.clone(),
            ..attached("session_1", events.len() as i64)
        },
    );
    let statuses = Arc::new(Mutex::new(Vec::new()));
    {
        let (statuses, observed) = (statuses.clone(), Arc::downgrade(&store));
        store.subscribe(move || {
            if let Some(store) = observed.upgrade() {
                statuses.lock().unwrap().push(store.snapshot().status);
            }
        });
    }

    within(store.resume()).await.unwrap();

    let statuses = statuses.lock().unwrap().clone();
    assert_eq!(statuses[0], EveAgentStoreStatus::Resuming);
    assert!(!statuses.contains(&EveAgentStoreStatus::Submitted));
    assert!(!statuses.contains(&EveAgentStoreStatus::Streaming));
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events, events);
    assert_eq!(
        query(&mock.of(Method::Get)[0], "startIndex"),
        Some(events.len().to_string())
    );
}

#[tokio::test]
async fn replays_from_index_zero_when_the_hydrated_log_does_not_match_its_cursor() {
    let events = turn_events();
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&events, None));
    mock.resolve(Method::Get, bounded(&[], Some(events.len() as i64 - 1)));
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: events[..1].to_vec(),
            ..attached("session_1", 2)
        },
    );

    within(store.resume()).await.unwrap();

    assert_eq!(query(&mock.of(Method::Get)[0], "startIndex"), None);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.events, events);
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn moves_an_unsettled_hydrated_snapshot_to_streaming_before_following_it() {
    let events = stamp_test_events(vec![
        received("Hello", 0, "turn_1"),
        turn_started(1, "turn_1"),
        completed("Hi there.", 2, 0, "turn_1"),
        waiting(),
    ]);
    let initial = events[..2].to_vec();
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    mock.resolve(Method::Get, bounded(&[], Some(initial.len() as i64 - 1)));
    mock.resolve(Method::Get, live_response);
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: initial.clone(),
            ..attached("session_1", initial.len() as i64)
        },
    );

    let resuming = store.resume();
    assert_eq!(status(&store), EveAgentStoreStatus::Resuming);
    wait_for("streaming", || {
        status(&store) == EveAgentStoreStatus::Streaming
    })
    .await;
    assert_eq!(
        query(&mock.of(Method::Get)[0], "startIndex"),
        Some(initial.len().to_string())
    );

    live.emit(&events[2]);
    live.emit(&events[3]);
    live.close();
    within(resuming).await.unwrap();

    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn publishes_a_hydrated_terminal_failure_with_error_status() {
    let failed = stamp_test_events(vec![session_failed()]).remove(0);
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&[], Some(0)));
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: vec![failed],
            ..attached("session_1", 1)
        },
    );
    let published = Arc::new(Mutex::new(Vec::new()));
    {
        let (published, observed) = (published.clone(), Arc::downgrade(&store));
        store.subscribe(move || {
            if let Some(store) = observed.upgrade() {
                let snapshot = store.snapshot();
                published.lock().unwrap().push((
                    snapshot.events.last().map(StreamEvent::event_type),
                    snapshot.status,
                ));
            }
        });
    }

    within(store.resume()).await.unwrap();

    assert!(
        published
            .lock()
            .unwrap()
            .contains(&(Some("session.failed"), EveAgentStoreStatus::Error))
    );
    assert_eq!(store.snapshot().error.as_deref(), Some("Session failed."));
}

#[tokio::test]
async fn catches_up_through_the_initial_tail_without_opening_a_probe_stream() {
    let events = turn_events();
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&events, None));
    let store = create_store(&mock, attached("session_1", 0));
    let counts = Arc::new(Mutex::new(Vec::new()));
    {
        let (counts, observed) = (counts.clone(), Arc::downgrade(&store));
        store.subscribe(move || {
            if let Some(store) = observed.upgrade() {
                counts.lock().unwrap().push(store.snapshot().events.len());
            }
        });
    }

    within(store.resume()).await.unwrap();

    assert_eq!(mock.count(), 1);
    let first = &mock.calls()[0];
    assert_eq!(query(first, "startIndex"), None);
    assert_eq!(query(first, "includeTailIndex").as_deref(), Some("1"));
    assert!(counts.lock().unwrap().contains(&events.len()));
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events, events);
    assert_eq!(
        snapshot.session,
        Some(ClientSessionState {
            session_id: "session_1".into(),
            stream_index: events.len() as i64,
        })
    );
}

#[tokio::test]
async fn follows_a_turn_accepted_after_the_last_settled_event_was_persisted() {
    let events = stamp_test_events(vec![
        received("Hello", 0, "turn_1"),
        completed("Hi there.", 1, 0, "turn_1"),
        waiting(),
        received("Again", 0, "turn_2"),
        turn_started(1, "turn_2"),
        completed("A second reply.", 2, 0, "turn_2"),
        waiting(),
    ]);
    let settled = &events[..3];
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(Some(settled.len() as i64 - 1));
    for event in settled {
        live.emit(event);
    }
    mock.resolve(Method::Get, live_response);
    let store = create_store(&mock, attached("session_1", 0));

    within(store.resume()).await.unwrap();

    for event in &events[settled.len()..] {
        live.emit(event);
    }
    wait_for("the follow-up turn", || {
        store.snapshot().events.len() == events.len()
    })
    .await;
    assert_eq!(mock.count(), 1);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(
        types(&snapshot.events[settled.len()..]),
        [
            "message.received",
            "turn.started",
            "message.completed",
            "session.waiting"
        ]
    );
    assert!(last_parts(&store).contains(&done_text("A second reply.")));
}

#[tokio::test]
async fn reads_past_intermediate_boundaries_before_following_the_latest_turn() {
    let mut bodies = turn_bodies();
    bodies.extend(turn_bodies());
    bodies.extend([
        received("Again", 0, "turn_3"),
        turn_started(1, "turn_3"),
        completed("Latest reply.", 2, 0, "turn_3"),
        waiting(),
    ]);
    let events = stamp_test_events(bodies);
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&events, Some(7)));
    let store = create_store(&mock, attached("session_1", 0));

    within(store.resume()).await.unwrap();

    assert_eq!(mock.count(), 1);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events, events);
    assert_eq!(snapshot.session.unwrap().stream_index, events.len() as i64);
}

#[tokio::test]
async fn keeps_following_when_catch_up_ends_with_pending_authorization() {
    let events = stamp_test_events(vec![
        received("Hello", 0, "turn_1"),
        completed("Hi there.", 1, 0, "turn_1"),
        waiting(),
        body(
            "authorization.required",
            json!({
                "authorization": { "url": "https://idp.example.com/authorize" },
                "description": "Linear",
                "name": "linear",
                "attemptId": "linear-attempt",
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "turn_2",
                "webhookUrl": "https://agent.example.com/eve/v1/connections/linear/callback/hook",
            }),
        ),
        waiting(),
        body(
            "authorization.completed",
            json!({ "name": "linear", "attemptId": "linear-attempt", "outcome": "authorized", "sequence": 0, "stepIndex": 0, "turnId": "turn_2" }),
        ),
        waiting(),
    ]);
    let settled = 3;
    let mock = MockFetch::new();
    mock.resolve(Method::Get, bounded(&events, Some(settled + 1)));
    let store = create_store(&mock, attached("session_1", 0));

    within(store.resume()).await.unwrap();

    assert_eq!(mock.count(), 1);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events.len(), settled as usize + 4);
}

#[tokio::test]
async fn replays_history_and_follows_an_interrupted_turn_through_its_boundary() {
    let events = stamp_test_events(vec![
        received("Hello", 0, "turn_1"),
        turn_started(1, "turn_1"),
        completed("Hi there.", 2, 0, "turn_1"),
        waiting(),
    ]);
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    mock.resolve(Method::Get, bounded(&events[..2], None));
    mock.resolve(Method::Get, live_response);
    let store = create_store(&mock, attached("session_1", 0));

    let resuming = store.resume();
    // A second call joins the same resume instead of starting another.
    let joined = store.resume();
    wait_for("streaming", || {
        status(&store) == EveAgentStoreStatus::Streaming
    })
    .await;
    assert_eq!(
        types(&store.snapshot().events),
        ["message.received", "turn.started"]
    );

    live.emit(&events[2]);
    live.emit(&events[3]);
    live.close();
    within(resuming).await.unwrap();
    within(joined).await.unwrap();

    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
    assert!(last_parts(&store).contains(&done_text("Hi there.")));
    let gets = mock.of(Method::Get);
    assert_eq!(query(&gets[0], "startIndex"), None);
    assert_eq!(query(&gets[1], "startIndex").as_deref(), Some("2"));
}

// ---------------------------------------------------------------------------------------------
// EveAgentStore steering
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn prepares_a_steering_message_once_when_the_active_turn_finishes_during_preparation() {
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, live_response);
    mock.resolve(Method::Post, started_response("delivery_2"));
    let store = create_store(&mock, EveAgentStoreInit::default());
    let first = send(&store, "First");
    wait_for("the first turn's requests", || mock.count() == 2).await;

    let (release, gate) = futures::channel::oneshot::channel::<()>();
    let gate = gate.shared();
    let prepared = Arc::new(AtomicUsize::new(0));
    {
        let prepared = prepared.clone();
        store.set_callbacks(EveAgentStoreCallbacks {
            prepare_send: Some(Arc::new(move |input| {
                prepared.fetch_add(1, Ordering::SeqCst);
                let gate = gate.clone();
                async move {
                    let _ = gate.await;
                    input
                }
                .boxed()
            })),
            ..Default::default()
        });
    }
    let second = send_with(&store, "Second", steer());
    wait_for("preparation", || prepared.load(Ordering::SeqCst) == 1).await;
    for event in turn_events() {
        live.emit(&event);
    }
    settle(first).await.unwrap();
    release.send(()).unwrap();
    wait_for("the second message request", || mock.count() == 3).await;
    for event in turn_events() {
        live.emit(&renamed(&delivered(&event, "delivery_2"), "second"));
    }
    settle(second).await.unwrap();
    assert_eq!(prepared.load(Ordering::SeqCst), 1);
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn aborts_steering_transport_on_reset_without_publishing_into_the_new_conversation() {
    let mock = MockFetch::new();
    let (_live, live_response) = Controlled::new(None);
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, live_response);
    mock.abortable(Method::Post);
    let store = create_store(&mock, EveAgentStoreInit::default());
    let first = send(&store, "First");
    wait_for("the first turn's requests", || mock.count() == 2).await;
    let steering = send_with(&store, "Instead", steer());
    wait_for("the steering request", || mock.count() == 3).await;
    store.reset();
    let changes = Arc::new(AtomicUsize::new(0));
    {
        let changes = changes.clone();
        store.subscribe(move || {
            changes.fetch_add(1, Ordering::SeqCst);
        });
    }
    settle(first).await.unwrap();
    let error = settle(steering).await.unwrap_err();
    assert!(error.is_abort(), "{error:?}");
    assert_eq!(changes.load(Ordering::SeqCst), 0);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert!(snapshot.events.is_empty());
    assert_eq!(snapshot.error, None);
}

async fn completes_steering_received_in_the_active_turn(optimistic: bool) {
    let events = with_delivery(
        stamp_test_events(vec![
            turn_started(0, "turn_1"),
            received("First", 0, "turn_1"),
            received("Instead", 0, "turn_1"),
            completed("Updated reply.", 0, 1, "turn_1"),
            waiting(),
        ]),
        "delivery_1",
    );
    let mock = MockFetch::new();
    let (active, active_response) = Controlled::new(None);
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, active_response);
    mock.resolve(Method::Post, started());
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            optimistic,
            ..Default::default()
        },
    );
    let initial = send(&store, "First");
    wait_for("the first turn's requests", || mock.count() == 2).await;
    active.emit(&events[0]);
    active.emit(&events[1]);
    let steering = send_with(&store, "Instead", steer());
    wait_for("the steering request", || mock.count() == 3).await;
    for event in &events[2..] {
        active.emit(event);
    }
    active.close();
    settle(initial).await.unwrap();
    settle(steering).await.unwrap();
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events, events);
    assert_eq!(mock.count(), 3);
}

#[tokio::test]
async fn completes_steering_received_in_the_active_turn_optimistic_true() {
    completes_steering_received_in_the_active_turn(true).await;
}

#[tokio::test]
async fn completes_steering_received_in_the_active_turn_optimistic_false() {
    completes_steering_received_in_the_active_turn(false).await;
}

#[tokio::test]
async fn settles_steering_whose_delivery_event_arrives_before_its_response() {
    let events: Vec<StreamEvent> = stamp_test_events(vec![
        received("First", 0, "turn_1"),
        turn_started(1, "turn_1"),
        received("Instead", 2, "turn_1"),
        completed("Steered reply.", 3, 0, "turn_1"),
        waiting(),
    ])
    .iter()
    .enumerate()
    .map(|(index, event)| {
        delivered(
            event,
            if index == 2 {
                "steering-delivery"
            } else {
                "first-delivery"
            },
        )
    })
    .collect();
    let mock = MockFetch::new();
    let (active, active_response) = Controlled::new(None);
    mock.resolve(Method::Post, started_response("first-delivery"));
    mock.resolve(Method::Get, active_response);
    let steering_accepted = mock.deferred(Method::Post);
    let store = create_store(&mock, EveAgentStoreInit::default());

    let first = send(&store, "First");
    wait_for("the first turn's requests", || mock.count() == 2).await;
    active.emit(&events[0]);
    active.emit(&events[1]);

    let steering = send_with(&store, "Instead", steer());
    wait_for("the steering request", || mock.count() == 3).await;
    active.emit(&events[2]);
    active.emit(&events[3]);
    active.emit(&events[4]);
    wait_for("every event", || store.snapshot().events.len() == 5).await;
    steering_accepted
        .send(started_response("steering-delivery"))
        .ok()
        .unwrap();

    settle(first).await.unwrap();
    settle(steering).await.unwrap();
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
    assert!(!has_optimistic(&store));
}

#[tokio::test]
async fn follows_a_late_steering_delivery_after_the_active_turn_settles() {
    let events: Vec<StreamEvent> = stamp_test_events(vec![
        received("First", 0, "turn_1"),
        turn_started(1, "turn_1"),
        completed("First reply.", 2, 0, "turn_1"),
        waiting(),
        received("Instead", 0, "turn_2"),
        turn_started(1, "turn_2"),
        completed("Follow-up reply.", 2, 0, "turn_2"),
        waiting(),
    ])
    .iter()
    .enumerate()
    .map(|(index, event)| {
        delivered(
            event,
            if index < 4 {
                "first-delivery"
            } else {
                "delivery_1"
            },
        )
    })
    .collect();
    let mock = MockFetch::new();
    let (active, active_response) = Controlled::new(None);
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, active_response);
    mock.resolve(Method::Post, started());
    let store = create_store(&mock, EveAgentStoreInit::default());

    let first = send(&store, "First");
    wait_for("the first turn's requests", || mock.count() == 2).await;
    active.emit(&events[0]);
    active.emit(&events[1]);

    let steering = send_with(&store, "Instead", steer());
    wait_for("the steering request", || mock.count() == 3).await;
    let steering_body = request_body(&mock.of(Method::Post)[1]);
    assert_eq!(steering_body["message"], "Instead");
    assert_eq!(steering_body["turnPolicy"], "steer");

    let settled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let finished = {
        let settled = settled.clone();
        tokio::spawn(async move {
            first.await.unwrap().unwrap();
            steering.await.unwrap().unwrap();
            settled.store(true, Ordering::SeqCst);
        })
    };
    for event in &events[2..6] {
        active.emit(event);
    }
    wait_for("six events", || store.snapshot().events.len() == 6).await;
    assert!(!settled.load(Ordering::SeqCst));
    assert_eq!(status(&store), EveAgentStoreStatus::Streaming);
    active.emit(&events[6]);
    active.emit(&events[7]);
    settle(finished).await;
    assert_eq!(mock.count(), 3);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events, events);
    assert!(last_parts(&store).contains(&done_text("Follow-up reply.")));
}

// ---------------------------------------------------------------------------------------------
// EveAgentStore terminal failure
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn publishes_a_live_terminal_failure_with_error_status() {
    let failed = with_delivery(stamp_test_events(vec![session_failed()]), "delivery_1").remove(0);
    let mock = MockFetch::new();
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, stream_response(&[failed]));
    let store = create_store(&mock, EveAgentStoreInit::default());
    let published = Arc::new(Mutex::new(Vec::new()));
    {
        let (published, observed) = (published.clone(), Arc::downgrade(&store));
        store.subscribe(move || {
            if let Some(store) = observed.upgrade() {
                let snapshot = store.snapshot();
                published.lock().unwrap().push((
                    snapshot.events.last().map(StreamEvent::event_type),
                    snapshot.status,
                ));
            }
        });
    }

    settle(send(&store, "Hello")).await.unwrap();

    let failed_status = published
        .lock()
        .unwrap()
        .iter()
        .find(|(kind, _)| *kind == Some("session.failed"))
        .map(|(_, status)| *status);
    assert_eq!(failed_status, Some(EveAgentStoreStatus::Error));
    assert_eq!(store.snapshot().error.as_deref(), Some("Session failed."));
}

// ---------------------------------------------------------------------------------------------
// EveAgentStore cancellation
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn queues_cancellation_until_the_turn_id_arrives_and_keeps_streaming() {
    let events = with_delivery(
        stamp_test_events(vec![
            turn_started(0, "turn_1"),
            body(
                "turn.cancelled",
                json!({ "sequence": 1, "turnId": "turn_1" }),
            ),
            waiting(),
        ]),
        "delivery_1",
    );
    let mock = MockFetch::new();
    let (stream, stream_response) = Controlled::new(None);
    mock.resolve(Method::Post, started());
    mock.resolve(Method::Get, stream_response);
    mock.resolve(Method::Post, accepted_cancellation_response());
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            optimistic: false,
            ..Default::default()
        },
    );

    let sending = send(&store, "Hello");
    wait_for("the send to start", || {
        status(&store) == EveAgentStoreStatus::Submitted
    })
    .await;
    let cancellation = {
        let store = store.clone();
        tokio::spawn(async move { store.cancel().await })
    };
    let duplicate = {
        let store = store.clone();
        tokio::spawn(async move { store.cancel().await })
    };

    wait_for("the turn's requests", || mock.count() == 2).await;
    stream.emit(&events[0]);
    let accepted = json!({ "sessionId": "session_1", "status": "accepted" });
    for cancelled in [settle(cancellation).await, settle(duplicate).await] {
        let cancelled: CancelTurnResult = cancelled.unwrap();
        assert_eq!(serde_json::to_value(&cancelled).unwrap(), accepted);
    }

    assert_eq!(mock.count(), 3);
    let cancel = &mock.of(Method::Post)[1];
    assert_eq!(path(cancel), "/eve/v1/session/session_1/cancel");
    assert_eq!(request_body(cancel), json!({ "turnId": "turn_1" }));
    assert_eq!(status(&store), EveAgentStoreStatus::Streaming);

    stream.emit(&events[1]);
    stream.emit(&events[2]);
    stream.close();
    settle(sending).await.unwrap();

    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events, events);
}

#[tokio::test]
async fn returns_no_active_turn_when_idle() {
    let mock = MockFetch::new();
    let store = create_store(&mock, EveAgentStoreInit::default());
    assert_eq!(
        serde_json::to_value(store.cancel().await.unwrap()).unwrap(),
        json!({ "status": "no_active_turn" })
    );
}

#[tokio::test]
async fn resolves_a_queued_cancellation_when_reset_wins_before_dispatch() {
    let mock = MockFetch::new();
    let store = create_store(&mock, EveAgentStoreInit::default());

    // eve runs `send()` and `cancel()` up to their first `await` synchronously; polling each once
    // does the same before `reset()` wins.
    let mut sending = Box::pin(store.send("Hello".into(), SendTurnOptions::default()));
    assert!(futures::poll!(sending.as_mut()).is_pending());
    let mut cancellation = Box::pin(store.cancel());
    assert!(futures::poll!(cancellation.as_mut()).is_pending());
    store.reset();

    assert_eq!(
        serde_json::to_value(within(cancellation).await.unwrap()).unwrap(),
        json!({ "status": "no_active_turn" })
    );
    within(sending).await.unwrap();
    assert_eq!(mock.count(), 0);
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn detaches_local_transport_without_cancelling_durable_server_work() {
    let mock = MockFetch::new();
    let signal = Arc::new(Mutex::new(None::<CancelSignal>));
    {
        let signal = signal.clone();
        mock.once(Method::Post, move |request| {
            *signal.lock().unwrap() = request.signal.clone();
            hang(request).boxed()
        });
    }
    let store = create_store(&mock, EveAgentStoreInit::default());

    let sending = send(&store, "Hello");
    wait_for("the create request", || signal.lock().unwrap().is_some()).await;
    detach_eve_agent_store(&store);
    settle(sending).await.unwrap();

    assert!(signal.lock().unwrap().as_ref().unwrap().is_cancelled());
    assert_eq!(mock.count(), 1);
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);
}

#[tokio::test]
async fn keeps_following_background_completion_after_a_refused_approval_returns_to_waiting() {
    let initial_events = stamp_test_events(vec![
        body(
            "input.requested",
            json!({
                "requests":[{"action":{"kind":"tool-call","callId":"save-note-3762","toolName":"save_note","input":{}},
                    "kind":"tool-approval","requestId":"approval-3762","prompt":"Approve this note?"}],
                "sequence":0,"stepIndex":0,"turnId":"turn-note-3762"
            }),
        ),
        waiting(),
    ]);
    let mock = MockFetch::new();
    let (live, response) = Controlled::new(None);
    let live_response = Arc::new(Mutex::new(Some(response)));
    let prefix = initial_events.clone();
    mock.fallback(Method::Get, move |request| {
        let response = if query(&request, "includeTailIndex").as_deref() == Some("1") {
            bounded(&prefix, None)
        } else {
            live_response
                .lock()
                .unwrap()
                .take()
                .expect("one live source")
        };
        futures::future::ready(response).boxed()
    });
    mock.resolve(
        Method::Post,
        json_response(
            202,
            json!({
                "ok": true, "sessionId": "session_3762", "status": "accepted",
                "deliveryId": "approval-delivery-3762"
            }),
        ),
    );
    let store = create_store(
        &mock,
        EveAgentStoreInit {
            initial_events: initial_events.clone(),
            ..attached("session_3762", initial_events.len() as i64)
        },
    );
    let submission = {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .respond(
                    vec![adam_protocol::InputResponse {
                        request_id: "approval-3762".into(),
                        option_id: Some("approve".into()),
                        text: None,
                    }],
                    Default::default(),
                )
                .await
        })
    };
    wait_for("response submission and the live stream", || {
        mock.count() == 3
    })
    .await;
    let refusal: Vec<_> = with_delivery(
        stamp_test_events(vec![
            body(
                "approval.candidate",
                json!({"candidateId":"attempt-3762","requestId":"approval-3762",
            "responderPrincipalId":"alice","outcome":"rejected","reason":"Wrong responder.",
            "sequence":0,"stepIndex":0,"turnId":"turn-note-3762"}),
            ),
            waiting(),
        ]),
        "approval-delivery-3762",
    )
    .iter()
    .map(|event| renamed(event, "refusal-3762"))
    .collect();
    for event in &refusal {
        live.emit(event);
    }
    settle(submission).await.unwrap();
    assert_eq!(status(&store), EveAgentStoreStatus::Ready);

    let background: Vec<_> = with_delivery(
        stamp_test_events(vec![
            turn_started(1, "turn-report-3762"),
            completed(
                "The background report is complete.",
                1,
                0,
                "turn-report-3762",
            ),
            waiting(),
        ]),
        "background-delivery-3762",
    )
    .iter()
    .map(|event| renamed(event, "background-3762"))
    .collect();
    live.emit(&background[0]);
    wait_for("the same stream to resume background work", || {
        status(&store) == EveAgentStoreStatus::Streaming
    })
    .await;
    for event in &background[1..] {
        live.emit(event);
    }
    let expected: Vec<_> = initial_events
        .iter()
        .chain(&refusal)
        .chain(&background)
        .cloned()
        .collect();
    wait_for("background completion on the retained stream", || {
        store.snapshot().events == expected
    })
    .await;
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert!(
        snapshot
            .data
            .messages
            .iter()
            .flat_map(|message| &message.parts)
            .any(|part| matches!(part,
        EveMessagePart::Text {text,..} if text == "The background report is complete."))
    );
    assert_eq!(
        mock.count(),
        3,
        "one finite proof must preserve the existing live stream"
    );
    let gets = mock.of(Method::Get);
    assert_eq!(gets.len(), 2);
    assert_eq!(
        gets.iter()
            .filter(|request| query(request, "includeTailIndex").as_deref() == Some("1"))
            .count(),
        1
    );
    assert!(
        !gets
            .iter()
            .find(|request| query(request, "includeTailIndex").is_none())
            .unwrap()
            .signal
            .as_ref()
            .unwrap()
            .is_cancelled()
    );
    let replay = create_store(
        &MockFetch::new(),
        EveAgentStoreInit {
            initial_events: expected.clone(),
            ..attached("session_3762", expected.len() as i64)
        },
    );
    assert_eq!(
        snapshot.data,
        replay.snapshot().data,
        "reload must retain the same answerable approval"
    );
    let approval = snapshot
        .data
        .messages
        .iter()
        .flat_map(|message| &message.parts)
        .find_map(|part| match part {
            EveMessagePart::DynamicTool(tool) if tool.tool_call_id == "save-note-3762" => {
                Some(tool)
            }
            _ => None,
        })
        .expect("the original approval remains visible");
    assert!(matches!(
        &approval.state,
        adam_client::message_reducer_types::ToolPartState::ApprovalRequested { .. }
    ));
    assert!(
        approval
            .tool_metadata
            .as_ref()
            .and_then(|metadata| metadata.eve.as_ref())
            .unwrap()
            .input_response
            .is_none()
    );
}

// Creation-aware controls use the existing deferred transport and live stream fixtures.
#[derive(Clone, Copy, Debug)]
enum CreationControl {
    Clear,
    Compact,
    End,
}
impl CreationControl {
    fn route(self) -> &'static str {
        match self {
            Self::Clear => "clear",
            Self::Compact => "compact",
            Self::End => "end",
        }
    }
    fn expected(self, session: &str) -> Value {
        match self {
            Self::End => json!({"status":"reset", "previousSessionId":session}),
            _ => json!({"status":"accepted", "sessionId":session}),
        }
    }
}

fn queued_control(
    store: &Store,
    kind: CreationControl,
) -> BoxFuture<'static, Result<Value, StoreError>> {
    let store = store.clone();
    async move {
        match kind {
            CreationControl::Clear => Ok(serde_json::to_value(store.clear().await?).unwrap()),
            CreationControl::Compact => Ok(serde_json::to_value(store.compact().await?).unwrap()),
            CreationControl::End => Ok(serde_json::to_value(store.end().await?).unwrap()),
        }
    }
    .boxed()
}

fn creation_accepted(session: &str) -> Response {
    let mut response = json_response(
        202,
        json!({"ok":true, "status":"accepted", "sessionId":session, "deliveryId":"delivery_1"}),
    )?;
    response
        .headers
        .retain(|(name, _)| name != "x-eve-session-id");
    response
        .headers
        .push(("x-eve-session-id".into(), session.into()));
    Ok(response)
}

fn answer_controls(mock: &Arc<MockFetch>) {
    mock.fallback(Method::Post, |request| {
        async move {
            let route = path(&request);
            let parts: Vec<_> = route.split('/').collect();
            let session = parts.get(4).expect("control request has a session ID");
            match parts.get(5).copied() {
                Some("clear" | "compact" | "cancel") => json_response(
                    202,
                    json!({"ok":true,"status":"accepted","sessionId":session}),
                ),
                Some("end") => json_response(
                    200,
                    json!({"ok":true,"status":"reset","previousSessionId":session}),
                ),
                _ => panic!("unexpected control request: {route}"),
            }
        }
        .boxed()
    });
}

async fn creation_controls_wait_for_one_existing_attempt(submitted: bool) {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    let (stream, stream_response) = Controlled::new(None);
    mock.resolve(Method::Get, stream_response);
    answer_controls(&mock);
    let store = create_store(&mock, EveAgentStoreInit::default());
    let sending = submitted.then(|| send(&store, "Hello"));
    let prewarm = (!submitted).then(|| store.prewarm());
    wait_for("blocked creation", || mock.of(Method::Post).len() == 1).await;
    let mut controls = [
        CreationControl::Clear,
        CreationControl::Compact,
        CreationControl::End,
    ]
    .map(|kind| (kind, queued_control(&store, kind)));
    for (_, control) in &mut controls {
        assert!(futures::poll!(control.as_mut()).is_pending());
    }
    assert_eq!(
        mock.of(Method::Post).len(),
        1,
        "controls do not create or dispatch before acceptance"
    );
    if !submitted {
        assert_eq!(
            store.cancel().await.unwrap(),
            CancelTurnResult::NoActiveTurn
        );
    }
    accepted.send(creation_accepted("session_1")).ok().unwrap();
    for (kind, control) in controls {
        assert_eq!(within(control).await.unwrap(), kind.expected("session_1"));
    }
    if let Some(prewarm) = prewarm {
        within(prewarm).await.unwrap();
    }
    let posts = mock.of(Method::Post);
    assert_eq!(posts.len(), 4);
    for kind in [
        CreationControl::Clear,
        CreationControl::Compact,
        CreationControl::End,
    ] {
        assert_eq!(
            posts
                .iter()
                .filter(|request| path(request)
                    == format!("/eve/v1/session/session_1/{}", kind.route()))
                .count(),
            1
        );
    }
    assert!(
        store.snapshot().events.is_empty(),
        "controls returned before model/turn output"
    );
    // Remote end retains the accepted session and its live stream until terminal output arrives.
    for event in turn_events() {
        stream.emit(&event);
    }
    let terminal = renamed(
        &stamp_test_events(vec![body("session.completed", Value::Null)])[0],
        "terminal",
    );
    stream.emit(&terminal);
    stream.close();
    if let Some(sending) = sending {
        settle(sending).await.unwrap();
    }
    wait_for("terminal event remains observed", || {
        store
            .snapshot()
            .events
            .iter()
            .any(|event| event.event_type() == "session.completed")
    })
    .await;
    assert_eq!(store.snapshot().session.unwrap().session_id, "session_1");
    assert!(
        !store.snapshot().data.messages.is_empty(),
        "remote end does not clear the projected view"
    );
    assert_eq!(
        mock.of(Method::Post).len(),
        4,
        "end never prewarms a replacement"
    );
    detach_eve_agent_store(&store);
}

#[tokio::test]
async fn controls_wait_for_submitted_creation_and_retain_terminal_output() {
    creation_controls_wait_for_one_existing_attempt(true).await;
}
#[tokio::test]
async fn controls_wait_for_prewarm_without_creating_a_turn() {
    creation_controls_wait_for_one_existing_attempt(false).await;
}

async fn failed_creation_controls_never_adopt_a_retry(submitted: bool) {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    let store = create_store(&mock, EveAgentStoreInit::default());
    let errors = on_error_log(&store);
    let sending = submitted.then(|| send(&store, "Hello"));
    let prewarm = (!submitted).then(|| store.prewarm());
    wait_for("attempt A creation", || mock.count() == 1).await;
    let mut controls = [
        CreationControl::Clear,
        CreationControl::Compact,
        CreationControl::End,
    ]
    .map(|kind| queued_control(&store, kind));
    for control in &mut controls {
        assert!(futures::poll!(control.as_mut()).is_pending());
    }
    let mut cancelled = submitted.then(|| Box::pin(store.cancel()));
    if let Some(cancelled) = cancelled.as_mut() {
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
    }
    accepted
        .send(Err(TransportError::Other("attempt A failed".into())))
        .ok()
        .unwrap();
    if let Some(sending) = sending {
        settle(sending).await.unwrap();
    }
    if let Some(prewarm) = prewarm {
        assert_eq!(
            within(prewarm).await.unwrap_err().to_string(),
            "attempt A failed"
        );
    }
    wait_for("A failure published", || {
        store.snapshot().error.as_deref() == Some("attempt A failed")
    })
    .await;
    // A new attempt in the same lifetime clears core.error and adopts B before A's controls poll again.
    mock.resolve(Method::Post, creation_accepted("session_B"));
    let (stream, stream_response) = Controlled::new(None);
    mock.resolve(Method::Get, stream_response);
    within(store.prewarm()).await.unwrap();
    assert_eq!(store.snapshot().session.unwrap().session_id, "session_B");
    for control in controls {
        assert_eq!(
            within(control).await.unwrap_err().to_string(),
            "attempt A failed"
        );
    }
    if let Some(cancelled) = cancelled {
        assert_eq!(
            within(cancelled).await.unwrap_err().to_string(),
            "attempt A failed"
        );
    }
    assert_eq!(
        mock.of(Method::Post).len(),
        2,
        "only A/B creates; no old control retargets B"
    );
    assert_eq!(*errors.lock().unwrap(), ["attempt A failed"]);
    assert_eq!(store.snapshot().error, None);
    stream.close();
    detach_eve_agent_store(&store);
}
#[tokio::test]
async fn submitted_creation_failure_stays_bound_to_its_original_waiters() {
    failed_creation_controls_never_adopt_a_retry(true).await;
}
#[tokio::test]
async fn prewarm_failure_stays_bound_to_its_original_control_waiters() {
    failed_creation_controls_never_adopt_a_retry(false).await;
}

#[tokio::test]
async fn duplicate_controls_share_creation_but_preserve_each_explicit_action() {
    let mock = MockFetch::new();
    let accepted = mock.deferred(Method::Post);
    let (stream, stream_response) = Controlled::new(None);
    mock.resolve(Method::Get, stream_response);
    answer_controls(&mock);
    let store = create_store(&mock, EveAgentStoreInit::default());
    let prewarm = store.prewarm();
    wait_for("one shared create", || mock.count() == 1).await;
    let mut controls: Vec<_> = [
        CreationControl::Clear,
        CreationControl::Compact,
        CreationControl::End,
    ]
    .into_iter()
    .flat_map(|kind| [kind, kind])
    .map(|kind| (kind, queued_control(&store, kind)))
    .collect();
    for (_, control) in &mut controls {
        assert!(futures::poll!(control.as_mut()).is_pending());
    }
    accepted.send(creation_accepted("session_1")).ok().unwrap();
    for (kind, control) in controls {
        assert_eq!(within(control).await.unwrap(), kind.expected("session_1"));
    }
    within(prewarm).await.unwrap();
    for kind in [
        CreationControl::Clear,
        CreationControl::Compact,
        CreationControl::End,
    ] {
        assert_eq!(
            mock.of(Method::Post)
                .iter()
                .filter(|request| path(request).ends_with(kind.route()))
                .count(),
            2
        );
    }
    assert_eq!(mock.of(Method::Post).len(), 7);
    stream.close();
    detach_eve_agent_store(&store);
}

#[tokio::test]
async fn queued_controls_abort_when_reset_or_detach_replaces_their_lifetime() {
    for submitted in [false, true] {
        for reset in [false, true] {
            let mock = MockFetch::new();
            let accepted = mock.deferred(Method::Post);
            let store = create_store(&mock, EveAgentStoreInit::default());
            let sending = submitted.then(|| send(&store, "Hello"));
            let prewarm = (!submitted).then(|| store.prewarm());
            wait_for("old creation", || mock.count() == 1).await;
            let mut controls = [
                CreationControl::Clear,
                CreationControl::Compact,
                CreationControl::End,
            ]
            .map(|kind| queued_control(&store, kind));
            for control in &mut controls {
                assert!(futures::poll!(control.as_mut()).is_pending());
            }
            if reset {
                store.reset();
            } else {
                detach_eve_agent_store(&store);
            }
            for control in controls {
                assert!(within(control).await.unwrap_err().is_abort());
            }
            // The transport deliberately ignores abort and produces a late acceptance.
            accepted
                .send(creation_accepted("stale_session"))
                .ok()
                .unwrap();
            if let Some(sending) = sending {
                settle(sending).await.unwrap();
            }
            if let Some(prewarm) = prewarm {
                let _ = within(prewarm).await;
            }
            assert!(store.snapshot().session.is_none());
            assert!(store.snapshot().events.is_empty());
            mock.resolve(Method::Post, creation_accepted("session_B"));
            let (stream, response) = Controlled::new(None);
            mock.resolve(Method::Get, response);
            within(store.prewarm()).await.unwrap();
            assert_eq!(store.snapshot().session.unwrap().session_id, "session_B");
            assert_eq!(
                mock.of(Method::Post).len(),
                2,
                "old controls post neither to A nor B"
            );
            stream.close();
            detach_eve_agent_store(&store);
        }
    }
}

#[tokio::test]
async fn idle_maintenance_controls_never_create_a_session() {
    let mock = MockFetch::new();
    let store = create_store(&mock, EveAgentStoreInit::default());
    for kind in [
        CreationControl::Clear,
        CreationControl::Compact,
        CreationControl::End,
    ] {
        assert_eq!(
            within(queued_control(&store, kind)).await.unwrap(),
            json!({"status":"no_active_session"})
        );
    }
    assert_eq!(
        store.cancel().await.unwrap(),
        CancelTurnResult::NoActiveTurn
    );
    assert_eq!(mock.count(), 0);
}

#[tokio::test]
async fn failed_submitted_cancellation_retries_and_successful_duplicates_share_one_post() {
    let mock = MockFetch::new();
    mock.resolve(Method::Post, started());
    let (stream, response) = Controlled::new(None);
    mock.resolve(Method::Get, response);
    mock.resolve(
        Method::Post,
        Err(TransportError::Other("cancel failed".into())),
    );
    mock.resolve(Method::Post, accepted_cancellation_response());
    let store = create_store(&mock, EveAgentStoreInit::default());
    let sending = send(&store, "Hello");
    wait_for("created turn stream", || mock.count() == 2).await;
    let event = delivered(
        &stamp_test_events(vec![turn_started(0, "turn_1")])[0],
        "delivery_1",
    );
    stream.emit(&event);
    assert_eq!(
        within(store.cancel()).await.unwrap_err().to_string(),
        "cancel failed"
    );
    assert_eq!(
        within(store.cancel()).await.unwrap(),
        CancelTurnResult::Accepted {
            session_id: "session_1".into()
        }
    );
    assert_eq!(
        within(store.cancel()).await.unwrap(),
        CancelTurnResult::Accepted {
            session_id: "session_1".into()
        }
    );
    let posts = mock.of(Method::Post);
    assert_eq!(posts.len(), 3);
    for request in &posts[1..] {
        assert_eq!(request_body(request), json!({"turnId":"turn_1"}));
    }
    let finished = with_delivery(
        stamp_test_events(vec![
            body("turn.cancelled", json!({"sequence":1,"turnId":"turn_1"})),
            waiting(),
        ]),
        "delivery_1",
    );
    for event in finished {
        stream.emit(&renamed(&event, "finish"));
    }
    stream.close();
    settle(sending).await.unwrap();
    detach_eve_agent_store(&store);
}

#[tokio::test]
async fn reset_during_control_headers_aborts_old_waiters_without_posting_or_retargeting() {
    for kind in [
        Some(CreationControl::Clear),
        Some(CreationControl::Compact),
        Some(CreationControl::End),
        None,
    ] {
        let mock = MockFetch::new();
        mock.resolve(Method::Post, started());
        let (stream, response) = Controlled::new(None);
        mock.resolve(Method::Get, response);
        let block_next = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let header_calls = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = futures::channel::oneshot::channel();
        let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
        let (release_tx, release_rx) = futures::channel::oneshot::channel();
        let release_rx = Arc::new(Mutex::new(Some(release_rx)));
        let mut options = ClientOptions::new("https://eve.test");
        options.headers = Some(HeadersValue::Resolver(Arc::new({
            let block_next = block_next.clone();
            let header_calls = header_calls.clone();
            move || {
                let n = header_calls.fetch_add(1, Ordering::SeqCst) + 1;
                let gate = if block_next.swap(false, Ordering::SeqCst) {
                    entered_tx.lock().unwrap().take().unwrap().send(()).ok();
                    release_rx.lock().unwrap().take()
                } else {
                    None
                };
                async move {
                    if let Some(gate) = gate {
                        let _ = gate.await;
                    }
                    vec![("x-header-generation".into(), n.to_string())]
                }
                .boxed()
            }
        })));
        let client = Client::with_transport(options, mock.clone(), Arc::new(TokioSleeper));
        let store = AgentStore::new(
            client.sessions.context(),
            default_message_reducer(),
            EveAgentStoreInit::default(),
        );
        let sending = send(&store, "Hello");
        wait_for("old stream", || mock.count() == 2).await;
        let turn = delivered(
            &stamp_test_events(vec![turn_started(0, "turn_1")])[0],
            "delivery_1",
        );
        stream.emit(&turn);
        wait_for("turn selected", || {
            status(&store) == EveAgentStoreStatus::Streaming
        })
        .await;
        block_next.store(true, Ordering::SeqCst);
        let control: BoxFuture<'static, Result<Value, StoreError>> = match kind {
            Some(kind) => queued_control(&store, kind),
            None => {
                let store = store.clone();
                async move { Ok(serde_json::to_value(store.cancel().await?).unwrap()) }.boxed()
            }
        };
        let control = tokio::spawn(control);
        within(entered_rx).await.unwrap();
        let calls_at_reset = header_calls.load(Ordering::SeqCst);
        assert_eq!(
            mock.of(Method::Post).len(),
            1,
            "control is blocked before its POST"
        );
        store.reset();
        let outcome = settle(control).await;
        if kind.is_some() {
            assert!(outcome.unwrap_err().is_abort());
        } else {
            assert_eq!(outcome.unwrap(), json!({"status":"no_active_turn"}));
        }
        release_tx.send(()).ok();
        settle(sending).await.unwrap();
        assert_eq!(
            header_calls.load(Ordering::SeqCst),
            calls_at_reset,
            "no header retry after stale lifetime"
        );
        assert_eq!(
            mock.of(Method::Post).len(),
            1,
            "no control POST after reset wins during headers"
        );
        mock.resolve(Method::Post, creation_accepted("session_B"));
        let (new_stream, response) = Controlled::new(None);
        mock.resolve(Method::Get, response);
        within(store.prewarm()).await.unwrap();
        assert_eq!(store.snapshot().session.unwrap().session_id, "session_B");
        let posts = mock.of(Method::Post);
        assert_eq!(posts.len(), 2);
        assert!(
            posts
                .iter()
                .all(|request| path(request) == "/eve/v1/session"),
            "old waiter never targets B"
        );
        new_stream.close();
        detach_eve_agent_store(&store);
    }
}

#[path = "eve_agent_store/named_unread_settlement.rs"]
mod named_unread_settlement;

mod delivery_store_facade {
    use adam_client::clock::TokioSleeper;
    use adam_client::transport::{ScriptedResponse, ScriptedTransport};
    use adam_client::types::ClientOptions;
    use adam_client::{
        Client, DeliveryCommandOptions, DeliveryDispatchError, DeliveryReadOptions,
        DeliverySavedLine, DeliverySendOptions, DeliveryStore, DeliveryStoreInit,
    };
    use adam_protocol::{
        CommitLine, DeliveryReceipt, DeliverySessionState, RequestStatus, SessionStreamVersion27,
        StoredSessionLine,
    };
    use serde_json::json;
    use std::sync::Arc;

    fn state(next_line: u64) -> DeliverySessionState {
        DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: "s".into(),
            next_line,
        }
    }
    fn context(transport: Arc<ScriptedTransport>) -> adam_client::SessionContext {
        Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport,
            Arc::new(TokioSleeper),
        )
        .sessions
        .context()
    }

    #[tokio::test]
    async fn store_follows_receipts_from_its_own_complete_prefix_with_one_shared_follower() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            ScriptedResponse::text(200, "{\"$eve\":\"stream.ended\"}\n")
                .header("x-eve-stream-version", "27")
                .header("x-eve-session-id", "s")
                .header("x-eve-stream-tail-index", "3")
        }));
        let lines = vec![
            DeliverySavedLine {
                line: Some(0),
                next_line: 1,
                stored: Some(StoredSessionLine::Commit(CommitLine {
                    at: "now".into(),
                    facts: vec![
                        json!({"type":"delivery.admitted","data":{"deliveryId":"d"}}),
                        json!({"type":"delivery.settled","data":{"deliveryId":"d","outcome":"applied"}}),
                    ],
                })),
            },
            DeliverySavedLine {
                line: None,
                stored: None,
                next_line: 4,
            },
        ];
        let store = DeliveryStore::new(
            context(transport.clone()),
            DeliveryStoreInit {
                session: Some(state(99)),
                lines,
            },
        )
        .unwrap();
        assert_eq!(
            store.snapshot().session.unwrap().next_line,
            4,
            "shared handle cannot claim unconsumed coverage"
        );
        let receipt = DeliveryReceipt {
            session_id: "s".into(),
            delivery_id: "d".into(),
        };
        let first = store.follow(receipt.clone()).unwrap();
        let second = store.follow(receipt).unwrap();
        let (a, b) = tokio::join!(
            first.result::<serde_json::Value>(DeliveryReadOptions::default()),
            second.result::<serde_json::Value>(DeliveryReadOptions::default())
        );
        assert_eq!(a.unwrap().status, RequestStatus::Completed);
        assert_eq!(b.unwrap().status, RequestStatus::Completed);
        tokio::task::yield_now().await;
        assert_eq!(transport.requests.lock().await.len(), 1);
        assert!(
            transport.requests.lock().await[0]
                .url
                .contains("startIndex=4")
        );
        assert_eq!(store.snapshot().session.unwrap().next_line, 4);
        assert!(
            store
                .follow(DeliveryReceipt {
                    session_id: "foreign".into(),
                    delivery_id: "d".into()
                })
                .is_err()
        );
        store.detach();
    }

    #[tokio::test]
    async fn unknown_create_ack_pins_the_known_identity_and_blocks_automatic_recreation() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            ScriptedResponse::json(
                202,
                json!({"ok":true,"status":"accepted","sessionId":"s","deliveryId":"accepted"}),
            )
        }));
        let store =
            DeliveryStore::new(context(transport.clone()), DeliveryStoreInit::default()).unwrap();
        for _ in 0..2 {
            assert!(
                matches!(store.send("hello".into(),DeliverySendOptions::default()).await,
                Err(DeliveryDispatchError::PotentiallyCommitted { session_id:Some(ref id),delivery_id:Some(ref delivery),.. }) if id == "s" && delivery == "accepted")
            );
        }
        assert_eq!(
            transport.requests.lock().await.len(),
            1,
            "uncertain admission never becomes a second create"
        );
        assert_eq!(store.snapshot().session.unwrap().session_id, "s");
        assert!(store.snapshot().error.is_some());
    }

    #[tokio::test]
    async fn reset_revokes_preparation_and_controls_waiting_in_the_same_command_queue() {
        let transport = Arc::new(ScriptedTransport::new(vec![]));
        let store =
            DeliveryStore::new(context(transport.clone()), DeliveryStoreInit::default()).unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let notify = entered.clone();
        store.set_prepare_send(Some(Arc::new(move |input| {
            let notify = notify.clone();
            let release = release.clone();
            Box::pin(async move {
                notify.notify_one();
                release.notified().await;
                input
            })
        })));
        let sending = store.clone();
        let send = tokio::spawn(async move {
            sending
                .send("hello".into(), DeliverySendOptions::default())
                .await
        });
        entered.notified().await;
        let controlling = store.clone();
        let control =
            tokio::spawn(async move { controlling.clear(DeliveryCommandOptions::default()).await });
        tokio::task::yield_now().await;
        store.new_session();
        assert!(matches!(
            send.await.unwrap(),
            Err(DeliveryDispatchError::Aborted)
        ));
        assert!(matches!(
            control.await.unwrap(),
            Err(DeliveryDispatchError::Aborted)
        ));
        assert!(transport.requests.lock().await.is_empty());
        assert!(store.snapshot().session.is_none());
    }
}

#[tokio::test]
async fn current_authorization_store_follows_independent_attempts_until_actual_settlement() {
    let mut bodies = vec![
        received("Authorize both", 0, "owner"),
        turn_started(0, "owner"),
    ];
    for id in ["first", "second"] {
        bodies.push(body("authorization.required",json!({"name":"service","description":id,"attemptId":id,"webhookUrl":format!("https://fixture.invalid/{id}"),"sequence":0,"stepIndex":0,"turnId":"owner"})));
    }
    bodies.extend([
        body("authorization.completed",json!({"name":"service","attemptId":"first","outcome":"authorized","sequence":0,"stepIndex":0,"turnId":"owner"})),
        waiting(),
        body("authorization.completed",json!({"name":"service","attemptId":"second","outcome":"authorized","sequence":0,"stepIndex":0,"turnId":"owner"})),
        completed("Both attempts settled",0,1,"owner"),waiting(),
    ]);
    let events = stamp_test_events(bodies);
    let mock = MockFetch::new();
    let (live, live_response) = Controlled::new(None);
    mock.resolve(Method::Get, bounded(&events[..4], None));
    mock.resolve(Method::Get, live_response);
    let store = create_store(&mock, attached("session_1", 0));
    let mut resuming = store.resume();
    wait_for("both sign-in attempts", || {
        store.snapshot().events.len() == 4
    })
    .await;
    live.emit(&events[4]);
    live.emit(&events[5]);
    wait_for("first attempt completion and intermediate wait", || {
        store.snapshot().events.len() == 6
    })
    .await;
    assert_eq!(
        store.snapshot().status,
        EveAgentStoreStatus::Streaming,
        "the remaining attempt is still active"
    );
    assert!(futures::poll!(resuming.as_mut()).is_pending());
    for event in &events[6..] {
        live.emit(event);
    }
    live.close();
    within(resuming).await.unwrap();
    assert_eq!(store.snapshot().status, EveAgentStoreStatus::Ready);
    assert_eq!(
        store.snapshot().events,
        events,
        "catch-up must not stop at the first attempt's waiting boundary"
    );
    assert_eq!(mock.count(), 2);
}

#[tokio::test]
async fn current_work_snapshot_hydrates_exact_typed_work_without_optimistic_ownership() {
    use adam_client::session_utils::WaitingOn;
    let events = stamp_test_events(vec![
        turn_started(0, "owner"),
        body(
            "actions.requested",
            json!({"actions":[{"kind":"tool-call","callId":"current-call","toolName":"work","input":{}}],"sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
        body(
            "step.completed",
            json!({"finishReason":"tool-calls","sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
    ]);
    let mock = MockFetch::new();
    let mut init = attached("session_1", events.len() as i64);
    init.initial_events = events;
    let store = create_store(&mock, init);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.work.waiting, Some(WaitingOn::Work));
    assert_eq!(snapshot.work.runtime_calls[0].call_id, "current-call");
    assert_eq!(mock.count(), 0);
    store.reset();
    assert!(store.snapshot().work.runtime_calls.is_empty());
    assert_eq!(store.snapshot().work.turn_id, None);
}

#[tokio::test]
async fn current_work_store_keeps_live_runtime_wait_until_exact_result() {
    use adam_client::session_utils::WaitingOn;
    let events = stamp_test_events(vec![
        received("Run work", 0, "owner"),
        turn_started(0, "owner"),
        body(
            "actions.requested",
            json!({"actions":[{"kind":"tool-call","callId":"current-call","toolName":"work","input":{}}],"sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
        body(
            "step.completed",
            json!({"finishReason":"tool-calls","sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
        waiting(),
        body(
            "action.result",
            json!({"result":{"kind":"tool-result","callId":"current-call","toolName":"work","output":"done"},"status":"completed","sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
        completed("Done", 0, 1, "owner"),
        body("turn.completed", json!({"sequence":0,"turnId":"owner"})),
        waiting(),
    ]);
    let mock = MockFetch::new();
    let (live, response) = Controlled::new(None);
    mock.resolve(Method::Get, bounded(&events[..4], None));
    mock.resolve(Method::Get, response);
    let store = create_store(&mock, attached("session_1", 0));
    let mut resuming = store.resume();
    wait_for("runtime work hydrated", || {
        store.snapshot().events.len() == 4
    })
    .await;
    assert_eq!(store.snapshot().work.waiting, Some(WaitingOn::Work));
    live.emit(&events[4]);
    wait_for("intermediate transport boundary", || {
        store.snapshot().events.len() == 5
    })
    .await;
    assert_eq!(store.snapshot().status, EveAgentStoreStatus::Streaming);
    assert_eq!(
        store.snapshot().work.runtime_calls[0].call_id,
        "current-call"
    );
    assert!(futures::poll!(resuming.as_mut()).is_pending());
    for event in &events[5..] {
        live.emit(event);
    }
    live.close();
    within(resuming).await.unwrap();
    assert!(store.snapshot().work.runtime_calls.is_empty());
    assert_eq!(store.snapshot().work.waiting, None);
    assert_eq!(store.snapshot().status, EveAgentStoreStatus::Ready);
    assert_eq!(store.snapshot().events, events);
}

#[tokio::test]
async fn native_human_pause_readies_the_live_store_without_a_session_boundary() {
    use adam_client::session_utils::WaitingOn;
    let events = stamp_test_events(vec![
        turn_started(0, "owner"),
        body(
            "actions.requested",
            json!({"actions":[{"kind":"tool-call","callId":"receiving","toolName":"ask","input":{}}],"sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
        body(
            "step.completed",
            json!({"finishReason":"tool-calls","sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
        body(
            "input.requested",
            json!({"requests":[{"kind":"question","requestId":"a","prompt":"A","action":{"kind":"tool-call","callId":"receiving","toolName":"ask","input":{}}}],"sequence":0,"stepIndex":0,"turnId":"owner"}),
        ),
    ]);
    let mock = MockFetch::new();
    let (live, response) = Controlled::new(None);
    mock.resolve(Method::Get, bounded(&events[..3], None));
    mock.resolve(Method::Get, response);
    let store = create_store(&mock, attached("session_1", 0));
    let resuming = store.resume();
    wait_for("runtime call catch-up", || {
        store.snapshot().events.len() == 3
    })
    .await;
    live.emit(&events[3]);
    within(resuming).await.unwrap();
    assert_eq!(store.snapshot().status, EveAgentStoreStatus::Ready);
    assert_eq!(store.snapshot().work.waiting, Some(WaitingOn::Interaction));
    assert_eq!(store.snapshot().work.runtime_calls.len(), 1);
    assert!(!store.snapshot().events.iter().any(|event| matches!(
        event.body,
        StreamEventBody::TurnCompleted(_) | StreamEventBody::SessionWaiting(_)
    )));
    live.close();
    store.reset();
}
