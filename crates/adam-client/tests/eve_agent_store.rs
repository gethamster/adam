//! Ports of eve `client/eve-agent-store.test.ts` for the store behavior adam implements.
//!
//! adam's `AgentStore` has no `prewarm()`, `resume`, `prepareSend`/`setCallbacks`, or
//! `detachEveAgentStore` (see the scope note on `eve_agent_store.rs`), so the prewarming,
//! session-resume, prepared-send, and detach cases have nothing to drive here; docs/TEST-PARITY.md
//! lists them. eve's `vi.spyOn(globalThis, "fetch")` queue becomes a [`QueueTransport`] whose
//! responses are consumed in order.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use adam_client::Client;
use adam_client::clock::{FakeSleeper, Sleeper, TokioSleeper};
use adam_client::eve_agent_store::{AgentStore, EveAgentStoreInit, EveAgentStoreStatus};
use adam_client::message_reducer::default_message_reducer;
use adam_client::message_reducer_types::{EveMessageData, EveMessagePart, MessageRole, RunState};
use adam_client::transport::{
    HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};
use adam_client::types::{ClientOptions, SendTurnOptions};
use adam_protocol::command_results::CancelTurnResult;
use adam_protocol::message::{StreamEvent, StreamEventBody, stamp_test_events};
use bytes::Bytes;
use futures::channel::mpsc;
use futures::stream;
use serde_json::{Value, json};

type Response = Result<TransportResponse, TransportError>;

/// eve's chained `mockResolvedValueOnce` queue.
struct QueueTransport {
    queue: Mutex<VecDeque<Response>>,
    requests: Mutex<Vec<TransportRequest>>,
}

impl QueueTransport {
    fn new(responses: Vec<Response>) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(responses.into()),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<TransportRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl HttpTransport for QueueTransport {
    async fn send(&self, request: TransportRequest) -> Response {
        self.requests.lock().unwrap().push(request);
        self.queue
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Err(TransportError::Other("unexpected fetch".into())))
    }
}

fn store(
    transport: Arc<QueueTransport>,
    init: EveAgentStoreInit,
) -> Arc<AgentStore<EveMessageData>> {
    store_with_sleeper(transport, init, Arc::new(FakeSleeper::new()))
}

/// [`FakeSleeper`] elapses every sleep at once, including the 15 s stream-read idle timeout, so
/// tests that hold a live stream open use real (tokio) time.
fn store_with_sleeper(
    transport: Arc<QueueTransport>,
    init: EveAgentStoreInit,
    sleeper: Arc<dyn Sleeper>,
) -> Arc<AgentStore<EveMessageData>> {
    let client = Client::with_transport(ClientOptions::new("https://eve.test"), transport, sleeper);
    AgentStore::new(client.sessions.context(), default_message_reducer(), init)
}

fn started_response() -> Response {
    Ok(TransportResponse {
        status: 202,
        headers: vec![
            ("content-type".into(), "application/json".into()),
            ("x-eve-session-id".into(), "session_1".into()),
        ],
        body: Box::pin(stream::iter(vec![Ok(Bytes::from(
            json!({ "ok": true, "sessionId": "session_1", "status": "accepted", "deliveryId": "delivery_1" })
                .to_string(),
        ))])),
    })
}

fn line(event: &StreamEvent) -> Result<Bytes, TransportError> {
    Ok(Bytes::from(format!(
        "{}\n",
        serde_json::to_string(event).unwrap()
    )))
}

fn versioned(version: &str, chunks: Vec<Result<Bytes, TransportError>>) -> Response {
    Ok(TransportResponse {
        status: 200,
        headers: vec![("x-eve-stream-version".into(), version.into())],
        body: Box::pin(stream::iter(chunks)),
    })
}

fn stream_response(events: &[StreamEvent]) -> Response {
    versioned("25", events.iter().map(line).collect())
}

/// eve's `disconnectingStreamResponse`: the events, then `TypeError("terminated")`.
fn disconnecting_stream_response(events: &[StreamEvent]) -> Response {
    let mut chunks: Vec<_> = events.iter().map(line).collect();
    chunks.push(Err(TransportError::Disconnected("terminated".into())));
    versioned("25", chunks)
}

/// eve's `controlledStreamResponse`: the test emits events and closes the body by hand.
fn controlled_stream_response() -> (
    mpsc::UnboundedSender<Result<Bytes, TransportError>>,
    Response,
) {
    let (tx, rx) = mpsc::unbounded();
    let response = Ok(TransportResponse {
        status: 200,
        headers: vec![("x-eve-stream-version".into(), "25".into())],
        body: Box::pin(rx),
    });
    (tx, response)
}

fn body(kind: &str, data: Value) -> StreamEventBody {
    let value = if data.is_null() {
        json!({ "type": kind })
    } else {
        json!({ "type": kind, "data": data })
    };
    serde_json::from_value(value).unwrap_or_else(|error| panic!("{kind}: {error}"))
}

fn session_waiting() -> StreamEventBody {
    body(
        "session.waiting",
        json!({ "continuationToken": "session_1", "wait": "next-user-message" }),
    )
}

fn with_delivery(mut events: Vec<StreamEvent>) -> Vec<StreamEvent> {
    for event in &mut events {
        if let Some(meta) = event.meta.as_mut() {
            meta.delivery_ids = Some(vec!["delivery_1".into()]);
        }
    }
    events
}

/// eve's `turnEvents()`.
fn turn_events() -> Vec<StreamEvent> {
    with_delivery(stamp_test_events(vec![
        body(
            "message.received",
            json!({ "message": "Hello", "sequence": 0, "turnId": "turn_1" }),
        ),
        body(
            "message.completed",
            json!({ "finishReason": "stop", "message": "Hi there.", "sequence": 1, "stepIndex": 0, "turnId": "turn_1" }),
        ),
        session_waiting(),
    ]))
}

/// eve's `streamingTurnEvents()`.
fn streaming_turn_events() -> Vec<StreamEvent> {
    let append = |delta: &str, sequence: u64| {
        body(
            "message.appended",
            json!({ "messageDelta": delta, "sequence": sequence, "stepIndex": 0, "turnId": "turn_1" }),
        )
    };
    with_delivery(stamp_test_events(vec![
        body(
            "message.received",
            json!({ "message": "Hello", "sequence": 0, "turnId": "turn_1" }),
        ),
        body("turn.started", json!({ "sequence": 1, "turnId": "turn_1" })),
        append("Hel", 2),
        append("lo", 3),
        body(
            "message.completed",
            json!({ "finishReason": "stop", "message": "Hello", "sequence": 4, "stepIndex": 0, "turnId": "turn_1" }),
        ),
        session_waiting(),
    ]))
}

fn ids(events: &[StreamEvent]) -> Vec<Option<String>> {
    events.iter().map(|e| e.id().map(str::to_string)).collect()
}

fn text_part(state: RunState, text: &str) -> EveMessagePart {
    EveMessagePart::Text {
        text: text.into(),
        state: Some(state),
        step_index: Some(0),
    }
}

async fn send_hello(store: &Arc<AgentStore<EveMessageData>>) {
    store
        .send("Hello".into(), SendTurnOptions::default())
        .await
        .unwrap();
}

fn stream_start_indices(transport: &QueueTransport) -> Vec<Option<String>> {
    transport
        .requests()
        .iter()
        .filter(|r| r.method == Method::Get)
        .map(|r| {
            url::Url::parse(&r.url)
                .unwrap()
                .query_pairs()
                .find(|(k, _)| k == "startIndex")
                .map(|(_, v)| v.into_owned())
        })
        .collect()
}

async fn assert_split_message_reconnects(prefix: Response, tail: &[StreamEvent]) {
    let transport = QueueTransport::new(vec![started_response(), prefix, stream_response(tail)]);
    let store = store(transport.clone(), EveAgentStoreInit::default());
    let streaming_text = Arc::new(Mutex::new(Vec::<String>::new()));
    let (seen, observed) = (streaming_text.clone(), store.clone());
    store
        .subscribe(move || {
            // eve reads `store.snapshot` synchronously inside the callback; the store releases
            // its state lock before notifying, so the async snapshot resolves at once.
            let snapshot = futures::executor::block_on(observed.snapshot());
            if let Some(EveMessagePart::Text {
                text,
                state: Some(RunState::Streaming),
                ..
            }) = snapshot.data.messages.last().and_then(|m| m.parts.last())
            {
                seen.lock().unwrap().push(text.clone());
            }
        })
        .await;

    send_hello(&store).await;
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }

    let snapshot = store.snapshot().await;
    let parts = &snapshot.data.messages.last().unwrap().parts;
    assert!(
        parts.contains(&text_part(RunState::Done, "Hello")),
        "{parts:?}"
    );
    // eve reads the fetch log right after `send` settles, before the persistent follow's
    // idle-reconnect backoff elapses; under `FakeSleeper` that backoff is instant, so only the
    // turn's two connections are compared.
    assert_eq!(
        stream_start_indices(&transport)[..2],
        [None, Some("3".to_string())]
    );
    let seen = streaming_text.lock().unwrap().clone();
    assert!(seen.iter().any(|t| t == "Hel"), "{seen:?}");
    assert!(seen.iter().any(|t| t == "Hello"), "{seen:?}");
}

#[tokio::test]
async fn reconstructs_a_split_message_across_an_in_memory_stream_reconnect() {
    let events = streaming_turn_events();
    assert_split_message_reconnects(disconnecting_stream_response(&events[..3]), &events[3..])
        .await;
}

#[tokio::test]
async fn reconstructs_a_split_message_across_a_v_s_to_v25_reconnect() {
    for legacy_version in ["21", "24"] {
        let current = streaming_turn_events();
        let mut legacy_append = serde_json::to_value(&current[2]).unwrap();
        legacy_append["data"]["messageSoFar"] = json!("Hel");
        let mut chunks: Vec<Result<Bytes, TransportError>> =
            current[..2].iter().map(line).collect();
        chunks.push(Ok(Bytes::from(format!("{legacy_append}\n"))));
        chunks.push(Err(TransportError::Disconnected("terminated".into())));
        assert_split_message_reconnects(versioned(legacy_version, chunks), &current[3..]).await;
    }
}

#[tokio::test]
async fn folds_an_initial_events_prefix_that_the_live_stream_re_delivers_in_once() {
    let events = turn_events();
    let transport = QueueTransport::new(vec![started_response(), stream_response(&events)]);
    let store = store(
        transport,
        EveAgentStoreInit {
            initial_events: events[..2].to_vec(),
            ..Default::default()
        },
    );

    send_hello(&store).await;

    let snapshot = store.snapshot().await;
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
        [
            EveMessagePart::StepStart,
            text_part(RunState::Done, "Hi there.")
        ]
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
    // adam's accepted-message correlation needs the delivery id eve's fixture omits.
    legacy.meta.as_mut().unwrap().delivery_ids = Some(vec!["delivery_1".into()]);
    let boundary = with_delivery(stamp_test_events(vec![session_waiting()])).remove(0);
    let transport = QueueTransport::new(vec![
        started_response(),
        stream_response(&[legacy.clone(), boundary.clone()]),
    ]);
    let store = store(transport, EveAgentStoreInit::default());

    send_hello(&store).await;

    let snapshot = store.snapshot().await;
    assert_eq!(snapshot.events, [legacy, boundary]);
    let assistant = snapshot
        .data
        .messages
        .iter()
        .find(|m| m.role == MessageRole::Assistant)
        .unwrap();
    assert_eq!(
        assistant.parts,
        [
            EveMessagePart::StepStart,
            text_part(RunState::Done, "Legacy response.")
        ]
    );
}

#[tokio::test]
async fn re_admits_events_after_reset_clears_the_window() {
    let events = turn_events();
    let transport = QueueTransport::new(vec![started_response(), stream_response(&events)]);
    let store = store(
        transport,
        EveAgentStoreInit {
            initial_events: events.clone(),
            ..Default::default()
        },
    );
    assert_eq!(store.snapshot().await.events.len(), 3);

    store.reset().await;
    assert!(store.snapshot().await.events.is_empty());

    send_hello(&store).await;

    // A fresh session must not have the retired ids held against it.
    assert_eq!(ids(&store.snapshot().await.events), ids(&events));
}

#[tokio::test]
async fn publishes_a_live_terminal_failure_with_error_status() {
    let failed = with_delivery(stamp_test_events(vec![body(
        "session.failed",
        json!({ "code": "SESSION_FAILED", "message": "Session failed.", "sessionId": "session_1" }),
    )]))
    .remove(0);
    let transport = QueueTransport::new(vec![started_response(), stream_response(&[failed])]);
    let store = store(transport, EveAgentStoreInit::default());
    let published = Arc::new(Mutex::new(Vec::new()));
    let (sink, observed) = (published.clone(), store.clone());
    store
        .subscribe(move || {
            let snapshot = futures::executor::block_on(observed.snapshot());
            let kind = snapshot.events.last().map(|e| e.event_type().to_string());
            sink.lock().unwrap().push((kind, snapshot.status));
        })
        .await;

    let _ = store.send("Hello".into(), SendTurnOptions::default()).await;
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }

    let published = published.lock().unwrap().clone();
    let failed_status = published
        .iter()
        .find(|(kind, _)| kind.as_deref() == Some("session.failed"))
        .map(|(_, status)| *status);
    assert_eq!(failed_status, Some(EveAgentStoreStatus::Error));
    assert_eq!(
        store.snapshot().await.error.as_deref(),
        Some("Session failed.")
    );
}

#[tokio::test]
async fn queues_cancellation_until_the_turn_id_arrives_and_keeps_streaming() {
    let events = with_delivery(stamp_test_events(vec![
        body("turn.started", json!({ "sequence": 0, "turnId": "turn_1" })),
        body(
            "turn.cancelled",
            json!({ "sequence": 1, "turnId": "turn_1" }),
        ),
        session_waiting(),
    ]));
    let (live, live_response) = controlled_stream_response();
    let transport = QueueTransport::new(vec![
        started_response(),
        live_response,
        Ok(TransportResponse {
            status: 200,
            headers: vec![("content-type".into(), "application/json".into())],
            body: Box::pin(stream::iter(vec![Ok(Bytes::from(
                json!({ "ok": true, "sessionId": "session_1", "status": "accepted" }).to_string(),
            ))])),
        }),
    ]);
    let store = store_with_sleeper(
        transport.clone(),
        EveAgentStoreInit {
            optimistic: false,
            ..Default::default()
        },
        Arc::new(TokioSleeper),
    );

    let sending = {
        let store = store.clone();
        tokio::spawn(async move { send_hello(&store).await })
    };
    while transport.requests().len() < 2 {
        tokio::task::yield_now().await;
    }
    let cancellation = {
        let store = store.clone();
        tokio::spawn(async move { store.cancel().await })
    };
    let duplicate = {
        let store = store.clone();
        tokio::spawn(async move { store.cancel().await })
    };
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    live.unbounded_send(line(&events[0])).unwrap();

    let accepted = json!({ "sessionId": "session_1", "status": "accepted" });
    for cancelled in [cancellation.await.unwrap(), duplicate.await.unwrap()] {
        let cancelled: CancelTurnResult = cancelled.unwrap();
        assert_eq!(serde_json::to_value(&cancelled).unwrap(), accepted);
    }
    let requests = transport.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        url::Url::parse(&requests[2].url).unwrap().path(),
        "/eve/v1/session/session_1/cancel"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(requests[2].body.as_ref().unwrap()).unwrap(),
        json!({ "turnId": "turn_1" })
    );
    assert_eq!(
        store.snapshot().await.status,
        EveAgentStoreStatus::Streaming
    );

    live.unbounded_send(line(&events[1])).unwrap();
    live.unbounded_send(line(&events[2])).unwrap();
    live.close_channel();
    sending.await.unwrap();

    let snapshot = store.snapshot().await;
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(snapshot.events, events);
}

#[tokio::test]
async fn returns_no_active_turn_when_idle() {
    let store = store(
        QueueTransport::new(Vec::new()),
        EveAgentStoreInit::default(),
    );
    assert_eq!(
        serde_json::to_value(store.cancel().await.unwrap()).unwrap(),
        json!({ "status": "no_active_turn" })
    );
}
