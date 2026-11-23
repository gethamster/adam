//! Ports of eve `client/session.test.ts` ("ClientSession"), driven through the public client
//! over an in-memory transport.
//!
//! eve stubs `globalThis.fetch`; here a [`TestTransport`] handler plays that role. eve's
//! `TypeError` classes map onto adam's transport errors: a recognized fetch failure (`fetch
//! failed`) and any mid-stream body error are [`TransportError::Disconnected`]; an unrecognized
//! failure while opening (`Load failed`, `network error`) is [`TransportError::Other`]. Fake
//! timers become [`FakeSleeper`], which records each requested backoff and advances its clock.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_client::cancel::CancelSignal;
use adam_client::clock::{FakeSleeper, Sleeper, TokioSleeper};
use adam_client::open_stream::{
    OpenStreamError, ResolvedStreamReconnectPolicyOptions, StreamReconnectPolicy,
    StreamReconnectRetryPolicy,
};
use adam_client::session::SessionError;
use adam_client::session_controls::{CancelOptions, EndOptions, ResetOptions, SessionControlError};
use adam_client::session_utils::TurnStatus;
use adam_client::transport::{
    ByteStream, HttpTransport, Method, RedirectPolicy, TransportError, TransportRequest,
    TransportResponse,
};
use adam_client::types::{
    ClientContext, ClientOptions, HeadersValue, SendTurnOptions, StreamOptions, TurnPolicy,
};
use adam_client::{Client, ClientSession};
use adam_protocol::input::InputResponse;
use adam_protocol::message::StreamEvent;
use bytes::Bytes;
use futures::{StreamExt, stream};
use serde_json::{Value, json};

#[path = "session/resumed_answer_cancel.rs"]
mod resumed_answer_cancel;

type Handler =
    dyn Fn(&TransportRequest, usize) -> Result<TransportResponse, TransportError> + Send + Sync;

/// eve's `vi.spyOn(globalThis, "fetch")`: records every call and answers from a handler.
struct TestTransport {
    handler: Box<Handler>,
    requests: Mutex<Vec<TransportRequest>>,
}

impl TestTransport {
    fn new(
        handler: impl Fn(&TransportRequest, usize) -> Result<TransportResponse, TransportError>
        + Send
        + Sync
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            handler: Box::new(handler),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn requests(&self) -> Vec<TransportRequest> {
        self.requests.lock().unwrap().clone()
    }

    fn stream_start_indices(&self) -> Vec<Option<String>> {
        self.requests()
            .iter()
            .filter(|r| r.method == Method::Get)
            .map(|r| query(&r.url, "startIndex"))
            .collect()
    }
}

#[async_trait::async_trait]
impl HttpTransport for TestTransport {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(request.clone());
            requests.len()
        };
        if request
            .signal
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
        {
            return Err(TransportError::Aborted);
        }
        (self.handler)(&request, index)
    }
}

fn query(url: &str, name: &str) -> Option<String> {
    url::Url::parse(url)
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

fn path(url: &str) -> String {
    url::Url::parse(url).unwrap().path().to_string()
}

fn header<'a>(request: &'a TransportRequest, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

fn body_json(request: &TransportRequest) -> Value {
    request
        .body
        .as_ref()
        .map_or(Value::Null, |b| serde_json::from_slice(b).unwrap())
}

fn json_response(status: u16, body: Value) -> Result<TransportResponse, TransportError> {
    Ok(TransportResponse {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: Box::pin(stream::iter(vec![Ok(Bytes::from(body.to_string()))])),
    })
}

fn accepted() -> Result<TransportResponse, TransportError> {
    json_response(
        202,
        json!({ "ok": true, "sessionId": "session_1", "deliveryId": "delivery_1" }),
    )
}

fn session_not_ready() -> Result<TransportResponse, TransportError> {
    json_response(
        409,
        json!({ "code": "session_not_ready", "error": "The session is not ready to accept messages yet.", "ok": false }),
    )
}

fn control_accepted() -> Result<TransportResponse, TransportError> {
    json_response(
        202,
        json!({ "ok": true, "sessionId": "session_1", "status": "accepted" }),
    )
}

fn line(event: &Value) -> Result<Bytes, TransportError> {
    let mut event = event.clone();
    if event.get("meta").is_none() {
        event["meta"] = json!({ "at": "2026-01-01T00:00:00.000Z", "deliveryIds": ["delivery_1"] });
    }
    Ok(Bytes::from(format!("{event}\n")))
}

fn stream_body(body: ByteStream) -> Result<TransportResponse, TransportError> {
    Ok(TransportResponse {
        status: 200,
        headers: vec![("x-eve-stream-version".into(), "25".into())],
        body,
    })
}

/// eve's `createStreamResponse`.
fn stream_response(events: &[Value]) -> Result<TransportResponse, TransportError> {
    stream_body(Box::pin(stream::iter(
        events.iter().map(line).collect::<Vec<_>>(),
    )))
}

/// eve's `createBoundedStreamResponse`.
fn bounded_stream_response(events: &[Value]) -> Result<TransportResponse, TransportError> {
    let mut response = stream_response(events)?;
    response.headers.push((
        "x-eve-stream-tail-index".into(),
        (events.len() as i64 - 1).to_string(),
    ));
    Ok(response)
}

/// One event, then a body error.
fn disconnecting_stream(
    event: Value,
    error: TransportError,
) -> Result<TransportResponse, TransportError> {
    stream_body(Box::pin(stream::iter(vec![line(&event), Err(error)])))
}

fn turn_started() -> Value {
    json!({ "type": "turn.started", "data": { "sequence": 0, "turnId": "turn_1" } })
}

fn waiting() -> Value {
    json!({ "type": "session.waiting", "data": { "continuationToken": "session-id", "wait": "next-user-message" } })
}

fn is_post(request: &TransportRequest) -> bool {
    request.method == Method::Post
}

struct Setup {
    headers: Option<HeadersValue>,
    redirect: Option<RedirectPolicy>,
    sleeper: Arc<dyn Sleeper>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            headers: None,
            redirect: None,
            sleeper: Arc::new(FakeSleeper::new()),
        }
    }
}

fn create_session_with(
    transport: Arc<TestTransport>,
    stream_index: i64,
    setup: Setup,
) -> ClientSession {
    let mut options = ClientOptions::new("https://eve.test");
    options.headers = setup.headers;
    options.redirect = setup.redirect;
    Client::with_transport(options, transport, setup.sleeper)
        .sessions
        .attach("session_1", Some(stream_index))
        .unwrap()
}

fn create_session(transport: Arc<TestTransport>, stream_index: i64) -> ClientSession {
    create_session_with(transport, stream_index, Setup::default())
}

fn counting_headers(name: &'static str, format: fn(usize) -> String) -> HeadersValue {
    let counter = Arc::new(AtomicUsize::new(0));
    HeadersValue::Resolver(Arc::new(move || {
        let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { vec![(name.to_string(), format(n))] })
    }))
}

fn no_reconnect() -> Option<StreamReconnectPolicy> {
    Some(StreamReconnectPolicy::Disabled)
}

fn open_policy(base_delay_ms: u64, max_attempts: u64) -> Option<StreamReconnectPolicy> {
    Some(StreamReconnectPolicy::Configured(
        ResolvedStreamReconnectPolicyOptions {
            stream_open_reconnect_policy: Some(StreamReconnectRetryPolicy {
                base_delay_ms: Some(base_delay_ms),
                max_attempts: Some(max_attempts),
                max_delay_ms: None,
            }),
            ..Default::default()
        },
    ))
}

async fn event_types(
    mut events: impl futures::Stream<Item = Result<StreamEvent, OpenStreamError>> + Unpin,
) -> (Vec<String>, Option<OpenStreamError>) {
    let mut types = Vec::new();
    while let Some(event) = events.next().await {
        match event {
            Ok(event) => types.push(event.event_type().to_string()),
            Err(error) => return (types, Some(error)),
        }
    }
    (types, None)
}

#[tokio::test]
async fn cancels_an_accepted_turn_before_its_stream_settles_with_freshly_resolved_auth() {
    let transport = TestTransport::new(|request, _| {
        if path(&request.url).ends_with("/cancel") {
            control_accepted()
        } else {
            accepted()
        }
    });
    let session = create_session_with(
        transport.clone(),
        0,
        Setup {
            headers: Some(counting_headers("authorization", |n| {
                format!("Bearer token-{n}")
            })),
            redirect: Some(RedirectPolicy::Error),
            ..Default::default()
        },
    );

    let turn = session
        .send("wait".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let cancelled = session.cancel(None).await.unwrap();

    assert_eq!(turn.session_id, "session_1");
    assert_eq!(session.state().session_id, "session_1");
    assert_eq!(
        serde_json::to_value(&cancelled).unwrap(),
        json!({ "sessionId": "session_1", "status": "accepted" })
    );
    let requests = transport.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(path(&requests[1].url), "/eve/v1/session/session_1/cancel");
    assert_eq!(requests[1].method, Method::Post);
    assert_eq!(
        header(&requests[1], "authorization"),
        Some("Bearer token-2")
    );
}

#[tokio::test]
async fn sends_tasks_in_the_cancel_body_and_uses_signal_only_for_fetch() {
    let transport = TestTransport::new(|_, _| control_accepted());
    let session = create_session(transport.clone(), 0);
    let signal = CancelSignal::new();

    let result = session
        .cancel(Some(CancelOptions {
            signal: Some(signal.clone()),
            tasks: Some(true),
            turn_id: Some("turn_1".into()),
        }))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({ "sessionId": "session_1", "status": "accepted" })
    );

    let requests = transport.requests();
    assert_eq!(requests.len(), 1);
    let forwarded = requests[0].signal.clone().expect("fetch signal");
    signal.cancel();
    assert!(
        forwarded.is_cancelled(),
        "the caller's signal reaches fetch"
    );
    assert_eq!(
        body_json(&requests[0]),
        json!({ "tasks": true, "turnId": "turn_1" })
    );
}

#[tokio::test]
async fn snapshots_the_session_from_the_start_through_one_pinned_durable_tail() {
    let transport =
        TestTransport::new(|_, _| bounded_stream_response(&[turn_started(), waiting()]));
    let session = create_session(transport.clone(), 9);
    let initial_state = session.state();

    let snapshot = session.snapshot(None).await.unwrap();

    let url = &transport.requests()[0].url;
    assert_eq!(query(url, "startIndex"), None);
    assert_eq!(query(url, "includeTailIndex").as_deref(), Some("1"));
    let types: Vec<&str> = snapshot
        .events
        .iter()
        .map(StreamEvent::event_type)
        .collect();
    assert_eq!(types, ["turn.started", "session.waiting"]);
    assert_eq!(snapshot.session.session_id, "session_1");
    assert_eq!(snapshot.session.stream_index, 2);
    assert_eq!(session.state(), initial_state);
}

async fn snapshot_cursor(events: &[Value], stream_index: i64) -> (i64, i64) {
    let events = events.to_vec();
    let transport = TestTransport::new(move |_, _| bounded_stream_response(&events));
    let session = create_session(transport, stream_index);
    let snapshot = session.snapshot(None).await.unwrap();
    assert_eq!(snapshot.session.session_id, "session_1");
    (snapshot.session.stream_index, session.state().stream_index)
}

#[tokio::test]
async fn returns_a_completed_stream_cursor_without_resetting_the_handle() {
    // eve's fixture carries `data: { reason: "completed" }`; eve's protocol has no data on
    // `session.completed`.
    let (snapshot, handle) = snapshot_cursor(&[json!({ "type": "session.completed" })], 0).await;
    assert_eq!((snapshot, handle), (1, 0));
}

#[tokio::test]
async fn returns_a_failed_stream_cursor_without_resetting_the_handle() {
    let failed = json!({
        "type": "session.failed",
        "data": { "code": "failed", "message": "The session failed.", "sessionId": "session_1" },
    });
    let (snapshot, handle) = snapshot_cursor(&[failed], 4).await;
    assert_eq!((snapshot, handle), (1, 4));
}

#[tokio::test]
async fn snapshots_an_active_turn_without_changing_the_fixed_handle() {
    let (snapshot, handle) = snapshot_cursor(&[turn_started()], 4).await;
    assert_eq!((snapshot, handle), (1, 4));
}

#[tokio::test]
async fn preserves_an_empty_session_without_mutating_its_handle() {
    let transport = TestTransport::new(|_, _| bounded_stream_response(&[]));
    let session = create_session(transport, 0);
    let snapshot = session.snapshot(None).await.unwrap();
    assert!(snapshot.events.is_empty());
    assert_eq!(snapshot.session.session_id, "session_1");
    assert_eq!(snapshot.session.stream_index, 0);
    assert_eq!(session.state().stream_index, 0);
}

#[tokio::test]
async fn does_not_mutate_the_handle_when_a_snapshot_is_aborted() {
    let transport = TestTransport::new(|_, _| bounded_stream_response(&[]));
    let session = create_session(transport, 3);
    let signal = CancelSignal::new();
    signal.cancel();

    let error = session.snapshot(Some(signal)).await.unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("abort"),
        "{error}"
    );
    assert_eq!(session.state().stream_index, 3);
}

#[tokio::test]
async fn rejects_a_cancel_response_for_a_different_session() {
    let transport = TestTransport::new(|_, _| {
        json_response(
            202,
            json!({ "ok": true, "sessionId": "another-session", "status": "accepted" }),
        )
    });
    let session = create_session(transport, 0);
    let error = session.cancel(None).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Cancel route returned an invalid response"),
        "{error}"
    );
}

#[tokio::test]
async fn retries_session_not_ready_beyond_three_seconds_with_current_headers() {
    let transport = TestTransport::new(|_, call| {
        if call <= 4 {
            session_not_ready()
        } else {
            accepted()
        }
    });
    let sleeper = Arc::new(FakeSleeper::new());
    let session = create_session_with(
        transport.clone(),
        0,
        Setup {
            headers: Some(counting_headers("x-attempt", |n| n.to_string())),
            sleeper: sleeper.clone(),
            ..Default::default()
        },
    );

    let sent = session
        .send("ready soon".into(), SendTurnOptions::default())
        .await
        .unwrap();
    assert_eq!(sent.session_id, "session_1");

    // eve advances fake timers 250 / 500 / 1000 / 2000 ms between attempts.
    let delays: Vec<u128> = sleeper
        .recorded()
        .await
        .iter()
        .map(|d| d.as_millis())
        .collect();
    assert_eq!(delays, [250, 500, 1_000, 2_000]);
    let requests = transport.requests();
    assert_eq!(requests.len(), 5);
    let attempts: Vec<&str> = requests
        .iter()
        .map(|r| header(r, "x-attempt").unwrap_or(""))
        .collect();
    assert_eq!(attempts, ["1", "2", "3", "4", "5"]);
    assert!(
        requests
            .iter()
            .all(|r| path(&r.url) == "/eve/v1/session/session_1")
    );
}

#[tokio::test]
async fn exposes_the_typed_session_not_ready_conflict_after_the_readiness_deadline() {
    let transport = TestTransport::new(|_, _| session_not_ready());
    let session = create_session(transport.clone(), 0);

    let error = session
        .send("too late".into(), SendTurnOptions::default())
        .await
        .err()
        .expect("send fails");
    let SessionError::Client(error) = error else {
        panic!("expected a ClientError, got {error}");
    };
    assert_eq!(error.code.as_deref(), Some("session_not_ready"));
    assert_eq!(
        error.to_string(),
        "The session is not ready to accept messages yet."
    );
    assert_eq!(error.status, 409);
    assert_eq!(transport.calls(), 14);
}

#[tokio::test]
async fn does_not_retry_s_from_send() {
    for code in ["session_not_active", "another_conflict"] {
        let transport = TestTransport::new(move |_, _| {
            json_response(
                409,
                json!({ "code": code, "error": "The request conflicts.", "ok": false }),
            )
        });
        let session = create_session(transport.clone(), 0);
        let error = session
            .send("conflict".into(), SendTurnOptions::default())
            .await
            .err()
            .expect("send fails");
        let SessionError::Client(error) = error else {
            panic!("expected a ClientError, got {error}");
        };
        assert_eq!(error.code.as_deref(), Some(code));
        assert_eq!(error.status, 409);
        assert_eq!(transport.calls(), 1, "{code}");
    }
}

fn approve() -> Vec<InputResponse> {
    vec![InputResponse {
        option_id: Some("approve".into()),
        request_id: "approval_1".into(),
        text: None,
    }]
}

#[tokio::test]
async fn does_not_retry_session_not_ready_from_respond() {
    let transport = TestTransport::new(|_, _| session_not_ready());
    let session = create_session(transport.clone(), 0);
    let error = session
        .respond(approve(), SendTurnOptions::default())
        .await
        .err()
        .expect("respond fails");
    let SessionError::Client(error) = error else {
        panic!("expected a ClientError, got {error}");
    };
    assert_eq!(error.code.as_deref(), Some("session_not_ready"));
    assert_eq!(error.status, 409);
    assert_eq!(transport.calls(), 1);
}

/// A backoff that never elapses on its own, so only an abort can end it.
struct NeverSleeper;

#[async_trait::async_trait]
impl Sleeper for NeverSleeper {
    async fn sleep(&self, _duration: std::time::Duration) {
        futures::future::pending::<()>().await;
    }

    fn now_millis(&self) -> u64 {
        0
    }
}

#[tokio::test]
// A bounded wait so a regression (a backoff that ignores the abort) fails instead of hanging.
#[allow(clippy::disallowed_methods)]
async fn stops_session_not_ready_backoff_when_send_is_aborted() {
    let transport = TestTransport::new(|_, _| session_not_ready());
    let session = create_session_with(
        transport.clone(),
        0,
        Setup {
            sleeper: Arc::new(NeverSleeper),
            ..Default::default()
        },
    );
    let signal = CancelSignal::new();
    let options = SendTurnOptions {
        signal: Some(signal.clone()),
        ..Default::default()
    };
    let sent = tokio::spawn(async move { session.send("stop".into(), options).await.err() });
    while transport.calls() == 0 {
        tokio::task::yield_now().await;
    }
    signal.cancel();
    let error = tokio::time::timeout(std::time::Duration::from_secs(5), sent)
        .await
        .expect("the abort ends the backoff")
        .unwrap()
        .expect("send fails");
    assert!(
        matches!(error, SessionError::Transport(TransportError::Aborted)),
        "expected an abort, got {error}"
    );
    assert_eq!(transport.calls(), 1);
}

async fn maintenance_request(clear: bool) {
    let transport = TestTransport::new(|_, _| control_accepted());
    let session = create_session(transport.clone(), 4);
    let result = if clear {
        session.clear().await
    } else {
        session.compact().await
    }
    .unwrap();
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({ "sessionId": "session_1", "status": "accepted" })
    );
    assert_eq!(session.state().stream_index, 4);
    let request = &transport.requests()[0];
    let route = if clear { "clear" } else { "compact" };
    assert_eq!(
        path(&request.url),
        format!("/eve/v1/session/session_1/{route}")
    );
    assert_eq!(request.method, Method::Post);
    let body = body_json(request);
    assert!(body.is_null() || body == json!({}), "{body}");
}

#[tokio::test]
async fn queues_a_context_clear_without_clearing_the_local_session_cursor() {
    maintenance_request(true).await;
}

#[tokio::test]
async fn queues_compaction_without_clearing_the_local_session_cursor() {
    maintenance_request(false).await;
}

#[tokio::test]
async fn resets_the_exact_session_while_keeping_the_handle_pinned_to_its_id() {
    let transport = TestTransport::new(|_, _| {
        json_response(
            200,
            json!({ "ok": true, "previousSessionId": "session_1", "status": "reset" }),
        )
    });
    let session = create_session_with(
        transport.clone(),
        4,
        Setup {
            headers: Some(counting_headers("authorization", |n| {
                format!("Bearer token-{n}")
            })),
            redirect: Some(RedirectPolicy::Error),
            ..Default::default()
        },
    );
    let signal = CancelSignal::new();
    let result = session
        .reset(Some(ResetOptions {
            reason: None,
            signal: Some(signal.clone()),
        }))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({ "previousSessionId": "session_1", "status": "reset" })
    );
    assert_eq!(session.state().session_id, "session_1");
    assert_eq!(session.state().stream_index, 4);
    let requests = transport.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(path(&requests[0].url), "/eve/v1/session/session_1/reset");
    assert_eq!(requests[0].method, Method::Post);
    assert_eq!(
        header(&requests[0], "authorization"),
        Some("Bearer token-1")
    );
    let forwarded = requests[0].signal.clone().expect("fetch signal");
    signal.cancel();
    assert!(forwarded.is_cancelled());
    let body = body_json(&requests[0]);
    assert!(body.is_null() || body == json!({}), "{body}");
}

#[tokio::test]
async fn preserves_the_local_session_when_the_reset_response_names_another_owner() {
    let transport = TestTransport::new(|_, _| {
        json_response(
            200,
            json!({ "ok": true, "previousSessionId": "another-session", "status": "reset" }),
        )
    });
    let session = create_session(transport, 4);
    let error = session.reset(None).await.unwrap_err();
    assert!(matches!(error, SessionControlError::Invalid(_)));
    assert!(
        error
            .to_string()
            .contains("Reset route returned an invalid response"),
        "{error}"
    );
    assert_eq!(session.state().stream_index, 4);
}

#[tokio::test]
async fn ends_the_exact_session_while_keeping_the_handle_pinned_to_its_id() {
    let transport = TestTransport::new(|_, _| {
        json_response(
            200,
            json!({ "ok": true, "previousSessionId": "session_1", "status": "reset" }),
        )
    });
    let session = create_session_with(
        transport.clone(),
        4,
        Setup {
            headers: Some(counting_headers("authorization", |n| {
                format!("Bearer token-{n}")
            })),
            redirect: Some(RedirectPolicy::Error),
            ..Default::default()
        },
    );
    let signal = CancelSignal::new();
    let result = session
        .end(Some(EndOptions {
            reason: None,
            signal: Some(signal.clone()),
        }))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({ "previousSessionId": "session_1", "status": "reset" })
    );
    assert_eq!(session.state().session_id, "session_1");
    assert_eq!(session.state().stream_index, 4);
    let requests = transport.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(path(&requests[0].url), "/eve/v1/session/session_1/end");
    assert_eq!(requests[0].method, Method::Post);
    assert_eq!(
        header(&requests[0], "authorization"),
        Some("Bearer token-1")
    );
    let forwarded = requests[0].signal.clone().expect("fetch signal");
    signal.cancel();
    assert!(forwarded.is_cancelled());
    let body = body_json(&requests[0]);
    assert!(body.is_null() || body == json!({}), "{body}");
}

#[tokio::test]
async fn preserves_the_local_session_when_the_end_response_names_another_owner() {
    let transport = TestTransport::new(|_, _| {
        json_response(
            200,
            json!({ "ok": true, "previousSessionId": "another-session", "status": "reset" }),
        )
    });
    let session = create_session(transport, 4);
    let error = session.end(None).await.unwrap_err();
    assert!(matches!(error, SessionControlError::Invalid(_)));
    assert!(
        error
            .to_string()
            .contains("End route returned an invalid response"),
        "{error}"
    );
    assert_eq!(session.state().stream_index, 4);
}

#[tokio::test]
async fn serializes_client_context_with_a_fixed_session_message() {
    let transport = TestTransport::new(|_, _| accepted());
    let session = create_session(transport.clone(), 0);
    let mut context = serde_json::Map::new();
    context.insert("selectedWord".into(), json!("jazz"));
    session
        .send(
            "What word is selected?".into(),
            SendTurnOptions {
                client_context: Some(ClientContext::Object(context)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(transport.calls(), 1);
    assert_eq!(
        body_json(&transport.requests()[0]),
        json!({ "clientContext": { "selectedWord": "jazz" }, "message": "What word is selected?" })
    );
}

#[tokio::test]
async fn serializes_turn_policy_with_a_fixed_session_message() {
    let transport = TestTransport::new(|_, _| accepted());
    let session = create_session(transport.clone(), 0);
    session
        .send(
            "Wait your turn".into(),
            SendTurnOptions {
                turn_policy: Some(TurnPolicy::Queue),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        body_json(&transport.requests()[0]),
        json!({ "message": "Wait your turn", "turnPolicy": "queue" })
    );
}

#[tokio::test]
async fn serializes_task_delivery_policy_with_a_fixed_session_message() {
    let transport = TestTransport::new(|_, _| accepted());
    let session = create_session(transport.clone(), 0);
    session
        .send(
            "Wait your turn".into(),
            SendTurnOptions {
                task_delivery_policy: Some(adam_protocol::TaskDeliveryPolicy::Cohort),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        body_json(&transport.requests()[0]),
        json!({ "message": "Wait your turn", "taskDeliveryPolicy": "cohort" })
    );
}

#[tokio::test]
async fn serializes_client_context_when_continuing_a_session() {
    let transport = TestTransport::new(|_, _| accepted());
    let session = create_session(transport.clone(), 0);
    session
        .respond(
            approve(),
            SendTurnOptions {
                client_context: Some(ClientContext::Text("approve button visible".into())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(transport.calls(), 1);
    assert_eq!(
        body_json(&transport.requests()[0]),
        json!({
            "clientContext": "approve button visible",
            "inputResponses": [{ "requestId": "approval_1", "optionId": "approve" }],
        })
    );
}

#[tokio::test]
async fn rejects_empty_input_responses() {
    let transport = TestTransport::new(|_, _| accepted());
    let session = create_session(transport.clone(), 0);
    let mut context = serde_json::Map::new();
    context.insert("selectedWord".into(), json!("jazz"));
    let error = session
        .respond(
            Vec::new(),
            SendTurnOptions {
                client_context: Some(ClientContext::Object(context)),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("respond fails");
    assert!(
        error
            .to_string()
            .contains("ClientSession.respond() requires at least one input response."),
        "{error}"
    );
    assert_eq!(transport.calls(), 0);
}

async fn second_send_after(boundary: Value, drain_with_result: bool) {
    let transport = TestTransport::new(move |request, _| {
        if is_post(request) {
            accepted()
        } else {
            stream_response(std::slice::from_ref(&boundary))
        }
    });
    let session = create_session(transport.clone(), 0);
    let first = session
        .send("first".into(), SendTurnOptions::default())
        .await
        .unwrap();
    if drain_with_result {
        first.result::<Value>().await.unwrap();
    } else {
        let (_, error) = event_types(first.events()).await;
        assert!(error.is_none(), "{error:?}");
    }
    session
        .send("second".into(), SendTurnOptions::default())
        .await
        .unwrap();

    assert_eq!(transport.calls(), 3);
    let posts: Vec<TransportRequest> = transport.requests().into_iter().filter(is_post).collect();
    assert_eq!(path(&posts[1].url), "/eve/v1/session/session_1");
    assert_eq!(body_json(&posts[1]), json!({ "message": "second" }));
}

#[tokio::test]
async fn continues_the_session_after_consuming_through_session_waiting() {
    second_send_after(waiting(), false).await;
}

#[tokio::test]
async fn cancels_a_parked_stream_after_collecting_its_result() {
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    let transport = TestTransport::new(move |request, _| {
        if is_post(request) {
            return accepted();
        }
        let guard = DropFlag(flag.clone());
        // One boundary event, then the body stays open (a parked stream).
        let body = stream::iter(vec![line(&waiting())])
            .chain(stream::pending())
            .map(move |chunk| {
                let _ = &guard;
                chunk
            });
        stream_body(Box::pin(body))
    });
    let session = create_session_with(
        transport,
        0,
        Setup {
            sleeper: Arc::new(TokioSleeper),
            ..Default::default()
        },
    );
    let result = session
        .send("first".into(), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.status, TurnStatus::Waiting);
    assert!(cancelled.load(Ordering::SeqCst));
}

#[tokio::test]
async fn keeps_the_fixed_session_id_after_consuming_through_session_completed() {
    second_send_after(json!({ "type": "session.completed" }), true).await;
}

#[tokio::test]
async fn returns_input_requests_emitted_during_the_consumed_turn() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            return accepted();
        }
        stream_response(&[
            json!({
                "type": "input.requested",
                "data": {
                    "requests": [{
                        "action": { "callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "bash" },
                        "kind": "tool-approval",
                        "prompt": "Approve?",
                        "requestId": "approval_1",
                    }],
                    "sequence": 1, "stepIndex": 0, "turnId": "turn_1",
                },
            }),
            waiting(),
        ])
    });
    let session = create_session(transport, 0);
    let result = session
        .send("first".into(), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    let ids: Vec<&str> = result
        .input_requests
        .iter()
        .map(|r| r.request_id.as_str())
        .collect();
    assert_eq!(ids, ["approval_1"]);
}

#[tokio::test]
async fn does_not_rewind_the_shared_cursor_when_a_historical_reader_stops_early() {
    let transport = TestTransport::new(|_, _| stream_response(&[waiting()]));
    let session = create_session(transport, 7);
    let mut events = session
        .stream(StreamOptions {
            start_index: Some(0),
            ..Default::default()
        })
        .unwrap();
    if events.next().await.is_some() {
        assert_eq!(session.state().stream_index, 7);
    }
    drop(events);
    assert_eq!(session.state().stream_index, 7);
}

#[tokio::test]
async fn opens_a_one_shot_tail_relative_stream_without_advancing_the_absolute_cursor() {
    let transport = TestTransport::new(|_, _| stream_response(&[waiting()]));
    let session = create_session(transport.clone(), 7);
    let events = session
        .stream(StreamOptions {
            start_index: Some(-1),
            ..Default::default()
        })
        .unwrap();
    let (_, error) = event_types(events).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(
        query(&transport.requests()[0].url, "startIndex").as_deref(),
        Some("-1")
    );
    assert_eq!(session.state().stream_index, 7);
}

#[tokio::test]
async fn rejects_a_bounded_stream_from_a_tail_relative_cursor() {
    let transport = TestTransport::new(|_, _| stream_response(&[]));
    let session = create_session(transport, 0);
    let error = session
        .stream(StreamOptions {
            follow: Some(false),
            start_index: Some(-1),
            ..Default::default()
        })
        .err()
        .expect("stream rejects");
    assert!(
        error.to_string().contains("nonnegative startIndex"),
        "{error}"
    );
}

#[tokio::test]
async fn does_not_reconnect_a_tail_relative_stream_after_a_disconnect() {
    let transport = TestTransport::new(|_, _| {
        disconnecting_stream(
            waiting(),
            TransportError::Disconnected("socket disconnected".into()),
        )
    });
    let session = create_session(transport.clone(), 0);
    let events = session
        .stream(StreamOptions {
            start_index: Some(-1),
            ..Default::default()
        })
        .unwrap();
    let _ = event_types(events).await;
    assert_eq!(transport.calls(), 1);
}

#[tokio::test]
async fn does_not_reconnect_a_manually_opened_stream_when_disabled() {
    let transport = TestTransport::new(|_, _| stream_response(&[turn_started()]));
    let session = create_session(transport.clone(), 0);
    let events = session
        .stream(StreamOptions {
            stream_reconnect_policy: no_reconnect(),
            ..Default::default()
        })
        .unwrap();
    let (types, error) = event_types(events).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(types, ["turn.started"]);
    assert_eq!(transport.calls(), 1);
    assert_eq!(session.state().stream_index, 1);
}

#[tokio::test]
async fn does_not_reconnect_a_sent_turn_s_response_stream_when_disabled() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            accepted()
        } else {
            stream_response(&[turn_started()])
        }
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .send(
            "first".into(),
            SendTurnOptions {
                stream_reconnect_policy: no_reconnect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (types, error) = event_types(response.events()).await;
    let error = error.expect("stream fails");
    assert!(
        error.to_string().contains("before the accepted message"),
        "{error}"
    );
    assert_eq!(types, ["turn.started"]);
    assert_eq!(transport.calls(), 2);
    assert_eq!(session.state().stream_index, 1);
}

#[tokio::test]
async fn does_not_retry_a_failed_stream_open_when_reconnection_is_disabled() {
    let transport =
        TestTransport::new(|_, _| Err(TransportError::Disconnected("fetch failed".into())));
    let session = create_session(transport.clone(), 0);
    let events = session
        .stream(StreamOptions {
            stream_reconnect_policy: no_reconnect(),
            ..Default::default()
        })
        .unwrap();
    let (_, error) = event_types(events).await;
    let error = error.expect("stream fails");
    assert!(error.to_string().contains("fetch failed"), "{error}");
    assert_eq!(transport.calls(), 1);
}

#[tokio::test]
async fn uses_a_configured_stream_open_reconnect_policy() {
    let transport =
        TestTransport::new(|_, _| Err(TransportError::Disconnected("fetch failed".into())));
    let sleeper = Arc::new(FakeSleeper::new());
    let session = create_session_with(
        transport.clone(),
        0,
        Setup {
            sleeper: sleeper.clone(),
            ..Default::default()
        },
    );
    let events = session
        .stream(StreamOptions {
            stream_reconnect_policy: open_policy(10, 2),
            ..Default::default()
        })
        .unwrap();
    let (_, error) = event_types(events).await;
    let error = error.expect("stream fails");
    assert!(error.to_string().contains("fetch failed"), "{error}");
    assert_eq!(transport.calls(), 2);
    let delays: Vec<u128> = sleeper
        .recorded()
        .await
        .iter()
        .map(|d| d.as_millis())
        .collect();
    assert_eq!(delays, [10]);
}

#[tokio::test]
async fn does_not_reconnect_after_an_invalid_stream_event_raises_a_type_error() {
    let transport = TestTransport::new(|_, _| {
        stream_response(&[json!({ "type": "message.appended", "data": { "messageDelta": 42 } })])
    });
    let session = create_session(transport.clone(), 0);
    let (_, error) = event_types(session.stream(StreamOptions::default()).unwrap()).await;
    let error = error.expect("stream fails");
    assert!(
        error
            .to_string()
            .contains("Invalid message append delta for stream version 25."),
        "{error}"
    );
    assert_eq!(transport.calls(), 1);
}

#[tokio::test]
async fn does_not_retry_an_unrecognized_type_error_while_opening_a_stream_s() {
    for message in ["Load failed", "network error"] {
        let transport = TestTransport::new(move |_, _| Err(TransportError::Other(message.into())));
        let session = create_session(transport.clone(), 0);
        let events = session
            .stream(StreamOptions {
                stream_reconnect_policy: open_policy(1, 2),
                ..Default::default()
            })
            .unwrap();
        let (_, error) = event_types(events).await;
        let error = error.expect("stream fails");
        assert!(error.to_string().contains(message), "{error}");
        assert_eq!(transport.calls(), 1, "{message}");
    }
}

#[tokio::test]
async fn reconnects_after_a_mid_stream_type_error_regardless_of_its_message_s() {
    for message in ["Load failed", "network error"] {
        let opens = Arc::new(AtomicUsize::new(0));
        let counter = opens.clone();
        let transport = TestTransport::new(move |request, _| {
            if is_post(request) {
                return accepted();
            }
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                return disconnecting_stream(
                    turn_started(),
                    TransportError::Disconnected(message.into()),
                );
            }
            stream_response(&[waiting()])
        });
        let session = create_session(transport.clone(), 0);
        let response = session
            .send("first".into(), SendTurnOptions::default())
            .await
            .unwrap();
        let (types, error) = event_types(response.events()).await;
        assert!(error.is_none(), "{error:?}");
        assert_eq!(types, ["turn.started", "session.waiting"]);
        assert_eq!(transport.calls(), 3);
        assert_eq!(
            transport.stream_start_indices(),
            [None, Some("1".to_string())]
        );
    }
}

#[tokio::test]
async fn retries_a_transient_fetch_failure_while_reopening_an_active_turn_stream() {
    let opens = Arc::new(AtomicUsize::new(0));
    let counter = opens.clone();
    let transport = TestTransport::new(move |request, _| {
        if is_post(request) {
            return accepted();
        }
        match counter.fetch_add(1, Ordering::SeqCst) {
            0 => disconnecting_stream(
                turn_started(),
                TransportError::Disconnected("socket disconnected".into()),
            ),
            1 => Err(TransportError::Disconnected("fetch failed".into())),
            _ => stream_response(&[waiting()]),
        }
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .send("first".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let (types, error) = event_types(response.events()).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(types, ["turn.started", "session.waiting"]);
    assert_eq!(transport.calls(), 4);
    assert_eq!(
        transport.stream_start_indices(),
        [None, Some("1".to_string()), Some("1".to_string())]
    );
}

#[tokio::test]
async fn keeps_following_an_active_turn_across_an_authorization_parking_boundary() {
    let opens = Arc::new(AtomicUsize::new(0));
    let counter = opens.clone();
    let transport = TestTransport::new(move |request, _| {
        if is_post(request) {
            return accepted();
        }
        let open = counter.fetch_add(1, Ordering::SeqCst) + 1;
        if open == 1 {
            return stream_response(&[
                json!({
                    "type": "authorization.required",
                    "data": {
                        "description": "Authorization required for linear",
                        "name": "linear",
                        "attemptId": "linear-attempt",
                        "sequence": 0, "stepIndex": 0, "turnId": "turn_1",
                        "webhookUrl": "https://agent.example.com/auth/linear",
                    },
                }),
                waiting(),
            ]);
        }
        if open <= 7 {
            return stream_response(&[]);
        }
        stream_response(&[
            json!({
                "type": "authorization.completed",
                "data": { "name": "linear", "attemptId": "linear-attempt", "outcome": "authorized", "sequence": 0, "stepIndex": 0, "turnId": "turn_1" },
            }),
            waiting(),
        ])
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .send("first".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let (types, error) = event_types(response.events()).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(
        types,
        [
            "authorization.required",
            "session.waiting",
            "authorization.completed",
            "session.waiting"
        ]
    );
    assert_eq!(transport.calls(), 9);
    assert_eq!(session.state().stream_index, 4);
}

#[tokio::test]
async fn stops_at_a_non_blocking_authorization_parking_boundary() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            return accepted();
        }
        stream_response(&[
            json!({
                "type": "authorization.required",
                "data": {
                    "description": "Authorization required for linear",
                    "name": "linear",
                    "sequence": 0, "stepIndex": 0, "turnId": "turn_1",
                },
            }),
            waiting(),
        ])
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .send("first".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let (types, error) = event_types(response.events()).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(types, ["authorization.required", "session.waiting"]);
    assert_eq!(transport.calls(), 2);
    assert_eq!(session.state().stream_index, 2);
}

#[tokio::test]
async fn honors_an_explicit_idle_reconnect_limit_for_an_active_turn() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            accepted()
        } else {
            stream_response(&[])
        }
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .send(
            "first".into(),
            SendTurnOptions {
                stream_reconnect_policy: Some(StreamReconnectPolicy::Configured(
                    ResolvedStreamReconnectPolicyOptions {
                        stream_idle_reconnect_policy: Some(StreamReconnectRetryPolicy {
                            base_delay_ms: Some(10),
                            max_attempts: Some(2),
                            max_delay_ms: None,
                        }),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let error = response.result::<Value>().await.expect_err("result fails");
    assert!(
        error.to_string().contains("before the accepted message"),
        "{error}"
    );
    assert_eq!(transport.calls(), 4);
}

#[tokio::test]
async fn preserves_the_session_cursor_when_a_turn_stream_is_aborted_mid_flight() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            return accepted();
        }
        let signal = request.signal.clone();
        // One event, then the body errors once the request signal aborts.
        let tail = stream::once(async move {
            if let Some(signal) = signal {
                while !signal.is_cancelled() {
                    tokio::task::yield_now().await;
                }
            }
            Err(TransportError::Aborted)
        });
        stream_body(Box::pin(
            stream::iter(vec![line(&turn_started())]).chain(tail),
        ))
    });
    let session = create_session(transport, 0);
    let signal = CancelSignal::new();
    let response = session
        .send(
            "first".into(),
            SendTurnOptions {
                signal: Some(signal.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut events = response.events();
    let mut types = Vec::new();
    while let Some(event) = events.next().await {
        let Ok(event) = event else { break };
        types.push(event.event_type().to_string());
        signal.cancel();
    }
    assert_eq!(types, ["turn.started"]);
    assert_eq!(session.state().session_id, "session_1");
    assert_eq!(session.state().stream_index, 1);
}

#[tokio::test]
async fn keeps_session_stream_boundary_blind_across_subsequent_turns() {
    let transport = TestTransport::new(|_, call| {
        if call == 1 {
            stream_response(&[waiting()])
        } else {
            stream_response(&[turn_started()])
        }
    });
    let session = create_session(transport.clone(), 0);
    let signal = CancelSignal::new();
    let mut events = session
        .stream(StreamOptions {
            signal: Some(signal.clone()),
            ..Default::default()
        })
        .unwrap();
    let mut types = Vec::new();
    while let Some(event) = events.next().await {
        let Ok(event) = event else { break };
        let kind = event.event_type().to_string();
        types.push(kind.clone());
        if kind == "turn.started" {
            signal.cancel();
        }
    }
    assert_eq!(types, ["session.waiting", "turn.started"]);
    assert_eq!(
        transport.stream_start_indices(),
        [None, Some("1".to_string())]
    );
    assert_eq!(session.state().stream_index, 2);
}

#[tokio::test]
async fn hands_the_cursor_from_an_aborted_idle_follow_to_the_next_send() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            return accepted();
        }
        stream_response(&[
            turn_started(),
            json!({ "type": "session.waiting", "data": { "continuationToken": "eve:test", "wait": "next-user-message" } }),
        ])
    });
    let session = create_session(transport.clone(), 0);
    let idle = CancelSignal::new();
    let mut events = session
        .stream(StreamOptions {
            signal: Some(idle.clone()),
            ..Default::default()
        })
        .unwrap();
    while let Some(event) = events.next().await {
        let Ok(event) = event else { break };
        if event.event_type() == "session.waiting" {
            idle.cancel();
        }
    }
    drop(events);
    assert_eq!(session.state().stream_index, 2);

    let response = session
        .send("follow up".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let (types, error) = event_types(response.events()).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(types, ["turn.started", "session.waiting"]);
    assert_eq!(
        transport.stream_start_indices(),
        [None, Some("2".to_string())]
    );
}

#[tokio::test]
async fn aborted_controls_skip_header_resolution_and_transport() {
    for reset in [false, true] {
        let transport =
            TestTransport::new(|_, _| panic!("aborted control must not reach transport"));
        let headers = Arc::new(AtomicUsize::new(0));
        let counted = headers.clone();
        let session = create_session_with(
            transport.clone(),
            7,
            Setup {
                headers: Some(HeadersValue::Resolver(Arc::new(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Vec::new() })
                }))),
                ..Default::default()
            },
        );
        let signal = CancelSignal::new();
        signal.cancel();
        let error = if reset {
            session
                .reset(Some(ResetOptions {
                    signal: Some(signal),
                    reason: None,
                }))
                .await
                .unwrap_err()
        } else {
            session
                .cancel(Some(CancelOptions {
                    signal: Some(signal),
                    tasks: None,
                    turn_id: Some("turn_1".into()),
                }))
                .await
                .unwrap_err()
        };
        assert!(matches!(
            error,
            SessionControlError::Transport(TransportError::Aborted)
        ));
        assert_eq!(headers.load(Ordering::SeqCst), 0);
        assert_eq!(transport.calls(), 0);
        assert_eq!(session.state().stream_index, 7);
    }
}

#[tokio::test]
async fn a_control_aborted_during_headers_does_not_send_after_headers_resolve() {
    for reset in [false, true] {
        let transport = TestTransport::new(|_, _| panic!("stale headers must not issue control"));
        let (release_tx, release_rx) = futures::channel::oneshot::channel::<()>();
        let release_rx = Arc::new(Mutex::new(Some(release_rx)));
        let session = create_session_with(
            transport.clone(),
            7,
            Setup {
                headers: Some(HeadersValue::Resolver(Arc::new(move || {
                    let gate = release_rx.lock().unwrap().take().unwrap();
                    Box::pin(async move {
                        gate.await.unwrap();
                        vec![("authorization".into(), "test-header".into())]
                    })
                }))),
                ..Default::default()
            },
        );
        let signal = CancelSignal::new();
        let mut control: futures::future::BoxFuture<'static, Result<(), SessionControlError>> =
            if reset {
                let signal = signal.clone();
                let session = session.clone();
                Box::pin(async move {
                    session
                        .reset(Some(ResetOptions {
                            signal: Some(signal),
                            reason: None,
                        }))
                        .await
                        .map(|_| ())
                })
            } else {
                let signal = signal.clone();
                let session = session.clone();
                Box::pin(async move {
                    session
                        .cancel(Some(CancelOptions {
                            signal: Some(signal),
                            tasks: None,
                            turn_id: Some("turn_1".into()),
                        }))
                        .await
                        .map(|_| ())
                })
            };
        assert!(futures::poll!(control.as_mut()).is_pending());
        signal.cancel();
        release_tx.send(()).unwrap();
        #[expect(
            clippy::disallowed_methods,
            reason = "native client test host bounds a blocked header callback outside workflow bodies"
        )]
        let error = tokio::time::timeout(Duration::from_secs(5), control)
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            error,
            SessionControlError::Transport(TransportError::Aborted)
        ));
        assert_eq!(transport.calls(), 0);
        assert_eq!(session.state().stream_index, 7);
    }
}

#[tokio::test]
async fn end_failure_never_falls_back_to_reset_or_creates_another_session() {
    for status in [401, 403, 404, 409, 500] {
        let transport = TestTransport::new(move |_, _| {
            json_response(status, json!({"ok":false,"error":"end unavailable"}))
        });
        let session = create_session(transport.clone(), 4);
        assert!(session.end(None).await.is_err());
        assert_eq!(session.state().session_id, "session_1");
        assert_eq!(session.state().stream_index, 4);
        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(path(&requests[0].url), "/eve/v1/session/session_1/end");
    }
}

mod delivery_commands {
    use adam_client::clock::TokioSleeper;
    use adam_client::transport::{ScriptedResponse, ScriptedTransport};
    use adam_client::types::ClientOptions;
    use adam_client::{
        Client, DeliveryAnswer, DeliveryCancelTarget, DeliveryCommandOptions,
        DeliveryDispatchError, DeliveryRespondOptions, DeliverySendOptions,
    };
    use adam_protocol::{DeliverySessionState, SessionStreamVersion27};
    use serde_json::{Value, json};
    use std::sync::Arc;

    fn client(transport: Arc<ScriptedTransport>) -> Client {
        Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport,
            Arc::new(TokioSleeper),
        )
    }
    fn state() -> DeliverySessionState {
        DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: "fixed".into(),
            next_line: 0,
        }
    }
    fn ack() -> ScriptedResponse {
        ScriptedResponse::json(
            202,
            json!({"ok":true,"status":"accepted","sessionId":"fixed","deliveryId":"delivery"}),
        )
        .header("x-eve-stream-version", "27")
    }

    #[tokio::test]
    async fn all_controls_return_receipts_and_keep_explicit_null_distinct_from_omission() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| ack()));
        let session = client(transport.clone())
            .delivery_sessions()
            .attach(state())
            .unwrap();
        session
            .cancel(
                DeliveryCancelTarget::Current,
                DeliveryCommandOptions::default(),
            )
            .await
            .unwrap();
        session
            .cancel(
                DeliveryCancelTarget::NoTurn,
                DeliveryCommandOptions::default(),
            )
            .await
            .unwrap();
        session
            .clear(DeliveryCommandOptions::default())
            .await
            .unwrap();
        session
            .compact(DeliveryCommandOptions::default())
            .await
            .unwrap();
        let end = session
            .end(Some("done".into()), DeliveryCommandOptions::default())
            .await
            .unwrap();
        assert_eq!(end.session_id(), "fixed");
        let requests = transport.requests.lock().await;
        let bodies: Vec<Value> = requests
            .iter()
            .map(|r| serde_json::from_slice(r.body.as_ref().unwrap()).unwrap())
            .collect();
        assert!(bodies[0].get("turnId").is_none());
        assert_eq!(bodies[1]["turnId"], Value::Null);
        assert_eq!(bodies[2], json!({}));
        assert_eq!(bodies[3], json!({}));
        assert_eq!(bodies[4], json!({"reason":"done"}));
        assert!(
            requests
                .iter()
                .all(|r| r.headers.iter().any(|(name, value)| name
                    .eq_ignore_ascii_case("x-eve-stream-version")
                    && value == "27"))
        );
    }

    #[tokio::test]
    async fn answers_use_answer_only_options_and_preserve_idempotency_identity() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| ack()));
        let session = client(transport.clone())
            .delivery_sessions()
            .attach(state())
            .unwrap();
        session
            .respond(
                vec![DeliveryAnswer {
                    interaction_id: "interaction".into(),
                    option_id: Some("yes".into()),
                    text: None,
                }],
                DeliveryRespondOptions {
                    command: DeliveryCommandOptions {
                        idempotency_key: Some("operation".into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let requests = transport.requests.lock().await;
        let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        assert_eq!(
            body,
            json!({"answers":[{"interactionId":"interaction","optionId":"yes"}],"idempotencyKey":"operation"})
        );
    }

    #[tokio::test]
    async fn old_peer_create_ack_is_potentially_committed_and_never_retried() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            ScriptedResponse::json(
                202,
                json!({"ok":true,"status":"accepted","sessionId":"actual","deliveryId":"accepted"}),
            )
        }));
        let result = client(transport.clone())
            .delivery_sessions()
            .create("hello".into(), DeliverySendOptions::default())
            .await;
        assert!(
            matches!(result, Err(DeliveryDispatchError::PotentiallyCommitted { session_id:Some(ref s), delivery_id:Some(ref d), .. }) if s == "actual" && d == "accepted")
        );
        assert_eq!(transport.requests.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn delivery_keys_do_not_turn_creation_into_an_unsupported_identity_request() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            panic!("an unsupported create identity must not reach the transport")
        }));
        let sessions = client(transport.clone()).delivery_sessions();
        assert!(matches!(
            sessions
                .create(
                    "hello".into(),
                    DeliverySendOptions {
                        idempotency_key: Some("delivery-key".into()),
                        ..Default::default()
                    },
                )
                .await,
            Err(DeliveryDispatchError::Invalid(_))
        ));
        assert!(matches!(
            sessions
                .prewarm(DeliveryCommandOptions {
                    idempotency_key: Some("delivery-key".into()),
                    ..Default::default()
                })
                .await,
            Err(DeliveryDispatchError::Invalid(_))
        ));
        assert!(transport.requests.lock().await.is_empty());
    }

    #[tokio::test]
    async fn a_profile_header_cannot_turn_a_missing_or_foreign_receipt_into_acceptance() {
        for value in [
            json!({"ok":true,"status":"accepted","deliveryId":"d"}),
            json!({"ok":true,"status":"accepted","sessionId":"foreign","deliveryId":"d"}),
        ] {
            let transport = Arc::new(ScriptedTransport::new(vec![
                ScriptedResponse::json(202, value).header("x-eve-stream-version", "27"),
            ]));
            let session = client(transport.clone())
                .delivery_sessions()
                .attach(state())
                .unwrap();
            assert!(matches!(
                session.clear(DeliveryCommandOptions::default()).await,
                Err(DeliveryDispatchError::PotentiallyCommitted { .. })
            ));
            assert_eq!(session.state(), state());
            assert_eq!(transport.requests.lock().await.len(), 1);
        }
    }
}

#[tokio::test]
async fn current_work_response_reads_past_runtime_parking_until_original_result() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            return accepted();
        }
        stream_response(&[
            json!({"type":"turn.started","data":{"sequence":0,"turnId":"owner"}}),
            json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"current-call","toolName":"work","input":{}}],"sequence":0,"stepIndex":0,"turnId":"owner"}}),
            json!({"type":"step.completed","data":{"finishReason":"tool-calls","sequence":0,"stepIndex":0,"turnId":"owner"}}),
            waiting(),
            json!({"type":"action.result","data":{"result":{"kind":"tool-result","callId":"current-call","toolName":"work","output":"done"},"status":"completed","sequence":0,"stepIndex":0,"turnId":"owner"}}),
            json!({"type":"turn.completed","data":{"sequence":0,"turnId":"owner"}}),
            waiting(),
        ])
    });
    let session = create_session(transport, 0);
    let response = session
        .send("Work".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let (types, error) = event_types(response.events()).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(
        types,
        [
            "turn.started",
            "actions.requested",
            "step.completed",
            "session.waiting",
            "action.result",
            "turn.completed",
            "session.waiting"
        ]
    );
}
