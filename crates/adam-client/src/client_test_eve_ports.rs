//! 1:1 port of eve's `packages/eve/test/client.test.ts` (the public `Client` surface: health,
//! info, `sessions.attach(...).send`, stream reconnection, session state, `session.stream`, and
//! the auth/header resolvers).
//!
//! eve stubs `globalThis.fetch` with `mockResolvedValueOnce` chains; here [`FetchMock`] plays that
//! role: a queue of canned responses (plus an optional fallback for `mockImplementation`) that
//! records every request. eve's controlled `ReadableStream` is an unbounded channel whose sender
//! the test drives. Events compare without their stamped `meta`, as eve's
//! `({ meta: _meta, ...event }) => event` does. No case is adapted; "keeps
//! HandleMessageStreamEvent as an alias for MessageStreamEvent" is a compile-time identity check.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use adam_protocol::message::{
    EVE_MESSAGE_STREAM_VERSION, EVE_SESSION_ID_HEADER, EVE_STREAM_VERSION_HEADER,
    ResultCompletedData, SessionFailedData, StreamEventBody, TurnCompletedData, TurnStartedData,
    create_message_completed_event, create_message_received_event, create_session_waiting_event,
    encode_message_stream_event, stamp_message_stream_event,
};
use adam_protocol::user_content::UserContent;
use bytes::Bytes;
use futures::channel::mpsc;
use futures::{StreamExt, stream};
use serde_json::{Value, json};

use crate::agent_info::parse_agent_info_result;
use crate::agent_info::tests::valid_fixture;
use crate::client::{HealthError, InfoError};
use crate::clock::FakeSleeper;
use crate::session::SessionError;
use crate::session_utils::TurnStatus;
use crate::transport::{
    HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};
use crate::types::{
    ClientAuth, ClientOptions, ClientSessionState, HeadersValue, SendTurnOptions, StreamOptions,
    TokenValue,
};
use crate::{Client, HandleMessageStreamEvent, MessageStreamEvent};

type Fallback = Box<dyn Fn() -> TransportResponse + Send + Sync>;

/// eve's `vi.spyOn(globalThis, "fetch")`.
#[derive(Default)]
struct FetchMock {
    queue: Mutex<VecDeque<Result<TransportResponse, TransportError>>>,
    fallback: Option<Fallback>,
    requests: Mutex<Vec<TransportRequest>>,
}

impl FetchMock {
    fn once(responses: Vec<TransportResponse>) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(responses.into_iter().map(Ok).collect()),
            ..Default::default()
        })
    }
    fn always(fallback: impl Fn() -> TransportResponse + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            fallback: Some(Box::new(fallback)),
            ..Default::default()
        })
    }
    fn calls(&self) -> Vec<TransportRequest> {
        self.requests.lock().unwrap().clone()
    }
    fn call(&self, index: usize) -> TransportRequest {
        self.calls()[index].clone()
    }
}

#[async_trait::async_trait]
impl HttpTransport for FetchMock {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        self.requests.lock().unwrap().push(request);
        if let Some(response) = self.queue.lock().unwrap().pop_front() {
            return response;
        }
        match &self.fallback {
            Some(fallback) => Ok(fallback()),
            None => Err(TransportError::Other("fetch mock exhausted".into())),
        }
    }
}

const HOST: &str = "http://localhost:3000";

fn client_with(options: ClientOptions, fetch: Arc<FetchMock>) -> Client {
    Client::with_transport(options, fetch, Arc::new(FakeSleeper::new()))
}

fn client(fetch: Arc<FetchMock>) -> Client {
    client_with(ClientOptions::new(HOST), fetch)
}

fn header<'a>(request: &'a TransportRequest, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

fn path(request: &TransportRequest) -> String {
    url::Url::parse(&request.url).unwrap().path().to_string()
}

fn body_json(request: &TransportRequest) -> Value {
    serde_json::from_slice(request.body.as_ref().expect("request body")).unwrap()
}

fn response(status: u16, headers: Vec<(String, String)>, body: String) -> TransportResponse {
    TransportResponse {
        status,
        headers,
        body: Box::pin(stream::iter(vec![Ok(Bytes::from(body))])),
    }
}

fn json_response(status: u16, body: Value) -> TransportResponse {
    response(
        status,
        vec![("content-type".into(), "application/json".into())],
        body.to_string(),
    )
}

fn health_ok() -> TransportResponse {
    json_response(
        200,
        json!({ "ok": true, "status": "ready", "workflowId": "wf_001" }),
    )
}

fn text_response(status: u16, body: &str) -> TransportResponse {
    response(status, Vec::new(), body.to_string())
}

/// eve's `createStartedMessageResponse`.
fn started(session_id: &str, delivery_id: &str) -> TransportResponse {
    let mut response = json_response(
        202,
        json!({ "ok": true, "sessionId": session_id, "deliveryId": delivery_id }),
    );
    response
        .headers
        .push((EVE_SESSION_ID_HEADER.into(), session_id.into()));
    response
}

fn started_001() -> TransportResponse {
    started("session_001", "delivery_turn_001")
}

/// eve's `createResumedMessageResponse`.
fn resumed(delivery_id: &str) -> TransportResponse {
    json_response(200, json!({ "ok": true, "deliveryId": delivery_id }))
}

fn line(event: &StreamEventBody, delivery_id: &str) -> Bytes {
    encode_message_stream_event(&stamp_message_stream_event(
        event.clone(),
        Some(&[delivery_id.to_string()]),
    ))
}

fn stream_headers() -> Vec<(String, String)> {
    vec![(
        EVE_STREAM_VERSION_HEADER.into(),
        EVE_MESSAGE_STREAM_VERSION.into(),
    )]
}

/// eve's `createEagerStreamResponse`: the delivery defaults to `delivery_<first turnId>`.
fn eager_stream(events: &[StreamEventBody], delivery_id: Option<&str>) -> TransportResponse {
    let turn_id = events
        .iter()
        .find_map(|event| {
            serde_json::to_value(event).ok()?["data"]["turnId"]
                .as_str()
                .map(str::to_string)
        })
        .unwrap_or_else(|| "turn_001".into());
    let delivery_id = delivery_id.map_or_else(|| format!("delivery_{turn_id}"), str::to_string);
    let lines: Vec<Result<Bytes, TransportError>> =
        events.iter().map(|e| Ok(line(e, &delivery_id))).collect();
    TransportResponse {
        status: 200,
        headers: stream_headers(),
        body: Box::pin(stream::iter(lines)),
    }
}

/// eve's `createControlledStreamResponse`: the test pushes events (or an error) as it goes.
struct ControlledStream {
    sender: mpsc::UnboundedSender<Result<Bytes, TransportError>>,
}

impl ControlledStream {
    fn new() -> (Self, TransportResponse) {
        let (sender, receiver) = mpsc::unbounded();
        (
            Self { sender },
            TransportResponse {
                status: 200,
                headers: stream_headers(),
                body: Box::pin(receiver),
            },
        )
    }
    fn push(&self, event: StreamEventBody) {
        self.sender
            .unbounded_send(Ok(line(&event, "delivery_turn_001")))
            .unwrap();
    }
    fn error(&self, message: &str) {
        self.sender
            .unbounded_send(Err(TransportError::Disconnected(message.into())))
            .unwrap();
    }
}

fn turn_started(sequence: u64, turn_id: &str) -> StreamEventBody {
    StreamEventBody::TurnStarted(TurnStartedData {
        sequence,
        turn_id: turn_id.into(),
        trace: None,
    })
}

fn turn_completed(sequence: u64, turn_id: &str) -> StreamEventBody {
    StreamEventBody::TurnCompleted(TurnCompletedData {
        sequence,
        turn_id: turn_id.into(),
    })
}

fn message_received(message: &str, sequence: u64, turn_id: &str) -> StreamEventBody {
    create_message_received_event(
        None,
        &UserContent::from(message.to_string()),
        sequence,
        turn_id,
    )
}

fn message_completed(message: &str, sequence: u64, turn_id: &str) -> StreamEventBody {
    create_message_completed_event(None, Some(message.into()), sequence, 0, turn_id)
}

fn session_waiting() -> StreamEventBody {
    create_session_waiting_event("session_001")
}

/// eve's `singleTurnEvents`.
fn single_turn_events(message: &str, sequence: u64, turn_id: &str) -> Vec<StreamEventBody> {
    vec![
        turn_started(sequence, turn_id),
        message_received(message, sequence, turn_id),
        message_completed(&format!("Reply: {message}"), sequence, turn_id),
        turn_completed(sequence, turn_id),
        session_waiting(),
    ]
}

fn bodies(events: &[MessageStreamEvent]) -> Vec<StreamEventBody> {
    events.iter().map(|e| e.body.clone()).collect()
}

fn msg(text: &str) -> UserContent {
    UserContent::from(text.to_string())
}

fn counting_token(counter: Arc<AtomicUsize>, prefix: &'static str) -> TokenValue {
    TokenValue::Resolver(Arc::new(move || {
        let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { format!("{prefix}{n}") })
    }))
}

// -------------------------------------------------------------------------------------------
// Top level
// -------------------------------------------------------------------------------------------

#[test]
fn keeps_handle_message_stream_event_as_an_alias_for_message_stream_event() {
    fn identity(event: MessageStreamEvent) -> HandleMessageStreamEvent {
        event
    }
    let event = stamp_message_stream_event(session_waiting(), None);
    assert_eq!(identity(event.clone()), event);
}

// -------------------------------------------------------------------------------------------
// Client.health
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn health_returns_the_health_response_on_success() {
    let result = client(FetchMock::once(vec![health_ok()]))
        .health()
        .await
        .unwrap();
    assert!(result.ok());
    assert_eq!(result.status(), "ready");
    assert_eq!(result.workflow_id, "wf_001");
}

#[tokio::test]
async fn health_throws_client_error_on_non_200_response() {
    let fetch = FetchMock::once(vec![text_response(
        401,
        r#"{"ok":false,"error":"Unauthorized"}"#,
    )]);
    match client(fetch).health().await {
        Err(HealthError::Client(error)) => {
            assert_eq!(error.status, 401);
            assert!(error.body.contains("Unauthorized"));
        }
        other => panic!("expected ClientError, got {other:?}"),
    }
}

#[tokio::test]
async fn sends_bearer_auth_header_when_configured_with_a_static_token() {
    let fetch = FetchMock::once(vec![health_ok()]);
    let mut options = ClientOptions::new(HOST);
    options.auth = Some(ClientAuth::Bearer(TokenValue::static_value("my-token")));
    client_with(options, fetch.clone()).health().await.unwrap();
    assert_eq!(
        header(&fetch.call(0), "authorization"),
        Some("Bearer my-token")
    );
}

#[tokio::test]
async fn resolves_bearer_auth_via_callback_on_each_request() {
    let fetch = FetchMock::always(health_ok);
    let count = Arc::new(AtomicUsize::new(0));
    let mut options = ClientOptions::new(HOST);
    options.auth = Some(ClientAuth::Bearer(counting_token(count.clone(), "token_")));
    let client = client_with(options, fetch.clone());
    client.health().await.unwrap();
    client.health().await.unwrap();
    assert_eq!(
        header(&fetch.call(0), "authorization"),
        Some("Bearer token_1")
    );
    assert_eq!(
        header(&fetch.call(1), "authorization"),
        Some("Bearer token_2")
    );
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn sends_basic_auth_header() {
    let fetch = FetchMock::once(vec![health_ok()]);
    let mut options = ClientOptions::new(HOST);
    options.auth = Some(ClientAuth::Basic {
        username: "admin".into(),
        password: TokenValue::static_value("secret"),
    });
    client_with(options, fetch.clone()).health().await.unwrap();
    // btoa("admin:secret")
    assert_eq!(
        header(&fetch.call(0), "authorization"),
        Some("Basic YWRtaW46c2VjcmV0")
    );
}

#[tokio::test]
async fn sends_custom_headers() {
    let fetch = FetchMock::once(vec![health_ok()]);
    let mut options = ClientOptions::new(HOST);
    options.headers = Some(HeadersValue::Static(vec![(
        "x-custom".into(),
        "value".into(),
    )]));
    client_with(options, fetch.clone()).health().await.unwrap();
    assert_eq!(header(&fetch.call(0), "x-custom"), Some("value"));
}

// -------------------------------------------------------------------------------------------
// Client.info
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn fetches_the_agent_info_payload_from_the_info_route() {
    let payload = valid_fixture();
    let fetch = FetchMock::once(vec![json_response(200, payload.clone())]);
    let result = client(fetch.clone()).info(None).await.unwrap();
    // `AgentInfoResult` has no `PartialEq`; its `Debug` rendering covers every field.
    assert_eq!(
        format!("{result:?}"),
        format!(
            "{:?}",
            parse_agent_info_result(&payload.to_string()).unwrap()
        )
    );
    assert_eq!(fetch.call(0).url, "http://localhost:3000/eve/v1/info");
}

#[tokio::test]
async fn info_throws_client_error_on_non_200_response() {
    let fetch = FetchMock::once(vec![text_response(401, r#"{"error":"Unauthorized"}"#)]);
    match client(fetch).info(None).await {
        Err(InfoError::Client(error)) => assert_eq!(error.status, 401),
        other => panic!("expected ClientError, got {other:?}"),
    }
}

// -------------------------------------------------------------------------------------------
// Session.send (result)
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn sends_the_first_message_and_returns_the_result() {
    let events = single_turn_events("Hello", 1, "turn_001");
    let fetch = FetchMock::once(vec![started_001(), eager_stream(&events, None)]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    let res = session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap();
    assert_eq!(res.session_id, "session_001");
    let result = res.result::<Value>().await.unwrap();
    assert_eq!(result.message.as_deref(), Some("Reply: Hello"));
    assert_eq!(result.session_id, "session_001");
    assert_eq!(result.status, TurnStatus::Completed);
    assert_eq!(bodies(&result.events), events);
}

#[tokio::test]
async fn sends_follow_up_messages_through_the_fixed_session_id() {
    let first = single_turn_events("Hello", 1, "turn_001");
    let second = single_turn_events("Follow up", 2, "turn_002");
    let fetch = FetchMock::once(vec![
        started_001(),
        eager_stream(&first, None),
        resumed("delivery_follow_up"),
        eager_stream(&second, Some("delivery_follow_up")),
    ]);
    let session = client(fetch.clone())
        .sessions
        .attach("session_001", None)
        .unwrap();
    session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    let result = session
        .send(msg("Follow up"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.message.as_deref(), Some("Reply: Follow up"));
    assert_eq!(result.status, TurnStatus::Completed);
    let post = fetch.call(2);
    assert_eq!(body_json(&post)["message"], "Follow up");
    assert_eq!(path(&post), "/eve/v1/session/session_001");
    assert!(fetch.call(3).url.contains("startIndex=5"));
}

#[tokio::test]
async fn returns_status_failed_when_the_session_fails_without_throwing() {
    let events = vec![
        turn_started(1, "turn_001"),
        StreamEventBody::SessionFailed(SessionFailedData {
            code: "internal_error".into(),
            details: None,
            message: "Something went wrong".into(),
            session_id: "session_001".into(),
        }),
    ];
    let fetch = FetchMock::once(vec![started_001(), eager_stream(&events, None)]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    let result = session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.status, TurnStatus::Failed);
    assert_eq!(result.message, None);
    assert_eq!(bodies(&result.events), events);
}

#[tokio::test]
async fn returns_status_completed_when_the_session_completes() {
    let events = vec![
        turn_started(1, "turn_001"),
        message_completed("Done", 1, "turn_001"),
        turn_completed(1, "turn_001"),
        StreamEventBody::SessionCompleted,
    ];
    let fetch = FetchMock::once(vec![started_001(), eager_stream(&events, None)]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    let result = session
        .send(msg("Do a task"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.status, TurnStatus::Completed);
    assert_eq!(result.message.as_deref(), Some("Done"));
}

#[tokio::test]
async fn sends_output_schema_and_exposes_completed_structured_data() {
    let output_schema = json!({
        "properties": { "title": { "type": "string" } },
        "required": ["title"],
        "type": "object",
    });
    let events = vec![
        turn_started(1, "turn_001"),
        message_received("Summarize", 1, "turn_001"),
        message_completed("Done", 1, "turn_001"),
        StreamEventBody::ResultCompleted(ResultCompletedData {
            result: json!({ "title": "Done" }),
            sequence: 1,
            step_index: 0,
            turn_id: "turn_001".into(),
        }),
        turn_completed(1, "turn_001"),
        session_waiting(),
    ];
    let fetch = FetchMock::once(vec![started_001(), eager_stream(&events, None)]);
    let session = client(fetch.clone())
        .sessions
        .attach("session_001", None)
        .unwrap();

    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Output {
        title: String,
    }
    let response = session
        .send(
            msg("Summarize"),
            SendTurnOptions {
                output_schema: Some(output_schema.as_object().unwrap().clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = response.result::<Output>().await.unwrap();
    assert_eq!(
        result.data,
        Some(Output {
            title: "Done".into()
        })
    );
    assert_eq!(body_json(&fetch.call(0))["outputSchema"], output_schema);
}

#[tokio::test]
async fn keeps_the_handle_pinned_after_session_completed() {
    let first = vec![
        turn_started(1, "turn_001"),
        message_completed("Done", 1, "turn_001"),
        StreamEventBody::SessionCompleted,
    ];
    let second = single_turn_events("New conversation", 1, "turn_001");
    let fetch = FetchMock::once(vec![
        started_001(),
        eager_stream(&first, None),
        resumed("delivery_follow_up"),
        eager_stream(&second, Some("delivery_follow_up")),
    ]);
    let session = client(fetch.clone())
        .sessions
        .attach("session_001", None)
        .unwrap();
    for text in ["Task", "New conversation"] {
        session
            .send(msg(text), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();
    }
    assert_eq!(path(&fetch.call(2)), "/eve/v1/session/session_001");
}

#[tokio::test]
async fn throws_client_error_when_the_post_fails() {
    let fetch = FetchMock::once(vec![text_response(
        400,
        r#"{"ok":false,"error":"Bad request"}"#,
    )]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    match session.send(msg("Hello"), SendTurnOptions::default()).await {
        Err(SessionError::Client(error)) => assert_eq!(error.status, 400),
        Err(other) => panic!("expected ClientError, got {other:?}"),
        Ok(_) => panic!("expected ClientError, got a response"),
    }
}

// -------------------------------------------------------------------------------------------
// Session.send (stream)
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn yields_events_one_at_a_time() {
    let (stream, stream_response) = ControlledStream::new();
    let fetch = FetchMock::once(vec![started_001(), stream_response]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    let res = session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap();
    let iteration = tokio::spawn(async move {
        let mut collected = Vec::new();
        let mut events = res.events();
        while let Some(event) = events.next().await {
            collected.push(event.unwrap());
        }
        collected
    });
    stream.push(turn_started(1, "turn_001"));
    stream.push(message_completed("Hi", 1, "turn_001"));
    stream.push(session_waiting());
    let collected = iteration.await.unwrap();
    let types: Vec<&str> = collected.iter().map(|e| e.event_type()).collect();
    assert_eq!(
        types,
        vec!["turn.started", "message.completed", "session.waiting"]
    );
}

#[tokio::test]
async fn provides_session_id_before_streaming_begins() {
    let (stream, stream_response) = ControlledStream::new();
    let fetch = FetchMock::once(vec![started_001(), stream_response]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    let res = session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap();
    assert_eq!(res.session_id, "session_001");
    stream.push(session_waiting());
    let mut events = res.events();
    while events.next().await.is_some() {}
}

#[tokio::test]
async fn throws_when_consumed_twice() {
    let fetch = FetchMock::once(vec![
        started_001(),
        eager_stream(&single_turn_events("Hello", 1, "turn_001"), None),
    ]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    let res = session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap();
    res.result::<Value>().await.unwrap();
    let error = res
        .events()
        .next()
        .await
        .expect("an error item")
        .expect_err("second consumption fails");
    assert!(
        error.to_string().contains("already been consumed"),
        "{error}"
    );
}

// -------------------------------------------------------------------------------------------
// Session.send (reconnection)
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn reconnects_when_the_stream_disconnects_mid_turn() {
    let (first, first_response) = ControlledStream::new();
    let reconnect_events = vec![
        message_received("Hello", 1, "turn_001"),
        message_completed("Reply", 1, "turn_001"),
        turn_completed(1, "turn_001"),
        session_waiting(),
    ];
    let fetch = FetchMock::once(vec![
        started_001(),
        first_response,
        eager_stream(&reconnect_events, None),
    ]);
    let session = client(fetch.clone())
        .sessions
        .attach("session_001", None)
        .unwrap();
    let res = session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap();
    first.push(turn_started(1, "turn_001"));
    first.error("terminated");
    let result = res.result::<Value>().await.unwrap();
    assert_eq!(result.message.as_deref(), Some("Reply"));
    assert_eq!(result.status, TurnStatus::Completed);
    assert_eq!(result.events.len(), 5);
    assert_eq!(fetch.calls().len(), 3);
    assert!(fetch.call(2).url.contains("startIndex=1"));
}

// -------------------------------------------------------------------------------------------
// Session state
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn exposes_state_after_a_turn_completes() {
    let fetch = FetchMock::once(vec![
        started_001(),
        eager_stream(&single_turn_events("Hello", 1, "turn_001"), None),
    ]);
    let session = client(fetch).sessions.attach("session_001", None).unwrap();
    assert_eq!(
        session.state(),
        ClientSessionState {
            session_id: "session_001".into(),
            stream_index: 0
        }
    );
    session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(
        session.state(),
        ClientSessionState {
            session_id: "session_001".into(),
            stream_index: 5
        }
    );
}

#[tokio::test]
async fn resumes_from_a_saved_client_session_state() {
    let events = single_turn_events("I'm back", 2, "turn_002");
    let fetch = FetchMock::once(vec![
        resumed("delivery_turn_002"),
        eager_stream(&events, None),
    ]);
    let session = client(fetch.clone())
        .sessions
        .attach("session_001", Some(5))
        .unwrap();
    session
        .send(msg("I'm back"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert!(fetch.call(1).url.contains("startIndex=5"));
}

#[tokio::test]
async fn attaches_a_fixed_session_id_without_sending_it_in_the_body() {
    let events = single_turn_events("Hello", 1, "turn_001");
    let fetch = FetchMock::once(vec![started_001(), eager_stream(&events, None)]);
    let session = client(fetch.clone())
        .sessions
        .attach("session_001", None)
        .unwrap();
    session
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    let post = fetch.call(0);
    assert_eq!(path(&post), "/eve/v1/session/session_001");
    assert!(body_json(&post).get("sessionId").is_none());
}

#[tokio::test]
async fn allows_multiple_independent_sessions_on_the_same_client() {
    let fetch = FetchMock::once(vec![
        started("session_a", "delivery_turn_a"),
        eager_stream(&single_turn_events("A", 1, "turn_a"), None),
        started("session_b", "delivery_turn_b"),
        eager_stream(&single_turn_events("B", 1, "turn_b"), None),
    ]);
    let client = client(fetch);
    let session_a = client.sessions.attach("session_a", None).unwrap();
    let session_b = client.sessions.attach("session_b", None).unwrap();
    let result_a = session_a
        .send(msg("A"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    let result_b = session_b
        .send(msg("B"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result_a.message.as_deref(), Some("Reply: A"));
    assert_eq!(result_b.message.as_deref(), Some("Reply: B"));
    assert_eq!(session_a.state().session_id, "session_a");
    assert_eq!(session_b.state().session_id, "session_b");
}

#[tokio::test]
async fn creating_a_new_session_starts_a_fresh_conversation() {
    let fetch = FetchMock::once(vec![
        started_001(),
        eager_stream(&single_turn_events("Hello", 1, "turn_001"), None),
        started("session_002", "delivery_turn_001"),
        eager_stream(&single_turn_events("Fresh start", 1, "turn_001"), None),
    ]);
    let client = client(fetch);
    let first = client
        .sessions
        .create(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap();
    first.response.result::<Value>().await.unwrap();
    let second = client
        .sessions
        .create(msg("Fresh start"), SendTurnOptions::default())
        .await
        .unwrap();
    second.response.result::<Value>().await.unwrap();
    assert_eq!(first.session.state().session_id, "session_001");
    assert_eq!(second.session.state().session_id, "session_002");
}

// -------------------------------------------------------------------------------------------
// Session.stream
// -------------------------------------------------------------------------------------------

#[test]
fn rejects_an_empty_session_id_at_attach_time() {
    let client = client(FetchMock::once(Vec::new()));
    match client.sessions.attach("", None) {
        Err(error) => assert!(
            error
                .to_string()
                .contains("sessionId must be a non-empty string"),
            "{error}"
        ),
        Ok(_) => panic!("expected attach to reject an empty session id"),
    }
}

#[tokio::test]
async fn uses_the_session_session_id_and_stream_index() {
    let events = vec![message_completed("Hi", 2, "turn_002"), session_waiting()];
    let fetch = FetchMock::once(vec![eager_stream(&events, None)]);
    let session = client(fetch.clone())
        .sessions
        .attach("session_001", Some(10))
        .unwrap();
    let mut collected = Vec::new();
    let mut stream = session.stream(StreamOptions::default()).unwrap();
    while let Some(event) = stream.next().await {
        let event = event.unwrap();
        let boundary = event.event_type() == "session.waiting";
        collected.push(event);
        // stream() follows the durable log across transport ends; the boundary event is the
        // caller's stop signal.
        if boundary {
            break;
        }
    }
    assert_eq!(bodies(&collected), events);
    let url = fetch.call(0).url;
    assert!(url.contains("session_001/stream"), "{url}");
    assert!(url.contains("startIndex=10"), "{url}");
}

// -------------------------------------------------------------------------------------------
// Client auth / headers resolvers
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn resolves_auth_before_each_request_in_send() {
    let fetch = FetchMock::once(vec![
        started_001(),
        eager_stream(&single_turn_events("Hello", 1, "turn_001"), None),
    ]);
    let counter = Arc::new(AtomicUsize::new(0));
    let mut options = ClientOptions::new(HOST);
    options.auth = Some(ClientAuth::Bearer(counting_token(
        counter.clone(),
        "oidc_token_",
    )));
    client_with(options, fetch.clone())
        .sessions
        .attach("session_001", None)
        .unwrap()
        .send(msg("Hello"), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 2);
    assert_eq!(fetch.call(0).method, Method::Post);
    assert_eq!(
        header(&fetch.call(0), "authorization"),
        Some("Bearer oidc_token_1")
    );
    assert_eq!(
        header(&fetch.call(1), "authorization"),
        Some("Bearer oidc_token_2")
    );
}

#[tokio::test]
async fn resolves_password_callback_for_basic_auth() {
    let fetch = FetchMock::once(vec![health_ok()]);
    let mut options = ClientOptions::new(HOST);
    options.auth = Some(ClientAuth::Basic {
        username: "admin".into(),
        password: TokenValue::Resolver(Arc::new(|| {
            Box::pin(async { "dynamic-secret".to_string() })
        })),
    });
    client_with(options, fetch.clone()).health().await.unwrap();
    // btoa("admin:dynamic-secret")
    assert_eq!(
        header(&fetch.call(0), "authorization"),
        Some("Basic YWRtaW46ZHluYW1pYy1zZWNyZXQ=")
    );
}

#[tokio::test]
async fn resolves_the_headers_callback_before_every_request() {
    let fetch = FetchMock::always(health_ok);
    let counter = Arc::new(AtomicUsize::new(0));
    let resolver_counter = counter.clone();
    let mut options = ClientOptions::new(HOST);
    options.headers = Some(HeadersValue::Resolver(Arc::new(move || {
        let n = resolver_counter.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { vec![("x-bypass-token".to_string(), format!("token_{n}"))] })
    })));
    let client = client_with(options, fetch.clone());
    client.health().await.unwrap();
    client.health().await.unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 2);
    assert_eq!(header(&fetch.call(0), "x-bypass-token"), Some("token_1"));
    assert_eq!(header(&fetch.call(1), "x-bypass-token"), Some("token_2"));
}
