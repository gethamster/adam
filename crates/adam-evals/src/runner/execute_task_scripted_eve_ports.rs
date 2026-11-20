//! 1:1 ports of eve's `evals/runner/execute-task.test.ts` cases driven by scripted event streams.
//!
//! eve stubs `fetch` with `createScriptedServer`; [`ScriptedServer`] is the same server as an
//! [`HttpTransport`]: a `POST` pops the next scripted turn and queues its events (stamped with a
//! `delivery_<n>` id) behind that session's stream route, a bodiless `POST /eve/v1/session`
//! answers `202` with the next turn's session id, `…/cancel` records the cancellation, and every
//! other request reads the session's next queued stream. `expect(...)` inside an eval body
//! becomes `assert!`, which fails the test the same way a thrown expectation fails eve's.
//! Object identity (`toBe` on sessions) is compared by session id.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use adam_client::transport::{
    HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};
use adam_client::types::{
    ClientAuth, ClientOptions, CreateSessionOptions, SendTurnOptions, TokenValue,
};
use adam_protocol::StreamEventBody;
use adam_protocol::message::{
    EVE_STREAM_TAIL_INDEX_HEADER, EVE_STREAM_VERSION_HEADER, StreamEvent,
    encode_message_stream_event, stamp_test_event,
};
use adam_protocol::stream_version::MessageStreamVersion;
use bytes::Bytes;
use regex::Regex;
use serde_json::{Value, json};

use crate::assertions::scoped::{EvalAssertions, EvalOutputAssertions};
use crate::context::EvalContext;
use crate::expect::satisfies;
use crate::r#match::{EventMatch, InputRequestMatchOptions, ToolCallMatchOptions, ValueMatcher};
use crate::runner::execute_task::{ExecuteTaskOptions, ExecuteTaskResult, execute_task};
use crate::session::EvalSessionStartedEvent;
use crate::types::{
    ActionStatus, AssertionSeverity, EvalAbort, EvalDefinition, EvalInput, EvalOutcome,
    TargetCapabilities, TargetKind,
};

const TRACE_A: (&str, &str) = ("0123456789abcdef", "0123456789abcdef0123456789abcdef");
const TRACE_B: (&str, &str) = ("fedcba9876543210", "fedcba9876543210fedcba9876543210");

fn trace(trace: (&str, &str)) -> Value {
    json!({ "spanId": trace.0, "traceFlags": 1, "traceId": trace.1 })
}

struct ScriptedTurn {
    session_id: &'static str,
    events: Vec<Value>,
}

fn turn(session_id: &'static str, events: Vec<Value>) -> ScriptedTurn {
    ScriptedTurn { session_id, events }
}

#[derive(Clone, Debug)]
struct Post {
    body: Value,
    url: String,
}

#[derive(Default)]
struct ServerState {
    pending_turns: VecDeque<ScriptedTurn>,
    stream_queues: HashMap<String, VecDeque<(Vec<Value>, Option<String>)>>,
    posts: Vec<Post>,
    history: HashMap<String, Vec<StreamEvent>>,
    cancels: Vec<String>,
    /// Every request's headers, in order (eve's `fetch` spy).
    requests: Vec<TransportRequest>,
}

struct ScriptedServer {
    state: Mutex<ServerState>,
    cancel_accepted: bool,
    /// Answers each bodiless session create itself (eve's per-test `fetch` override).
    create: Option<Box<dyn Fn(usize) -> Result<TransportResponse, TransportError> + Send + Sync>>,
}

impl ScriptedServer {
    fn new(turns: Vec<ScriptedTurn>) -> Arc<Self> {
        Self::with(turns, Vec::new(), false)
    }

    fn with(
        turns: Vec<ScriptedTurn>,
        streams: Vec<ScriptedTurn>,
        cancel_accepted: bool,
    ) -> Arc<Self> {
        let mut state = ServerState {
            pending_turns: turns.into(),
            ..Default::default()
        };
        for stream in streams {
            state
                .stream_queues
                .entry(stream.session_id.to_string())
                .or_default()
                .push_back((stream.events, None));
        }
        Arc::new(Self {
            state: Mutex::new(state),
            cancel_accepted,
            create: None,
        })
    }

    fn posts(&self) -> Vec<Post> {
        self.state.lock().unwrap().posts.clone()
    }

    fn post_paths(&self) -> Vec<String> {
        self.posts().iter().map(|post| path_of(&post.url)).collect()
    }

    fn post_bodies(&self) -> Vec<Value> {
        self.posts().into_iter().map(|post| post.body).collect()
    }
}

fn path_of(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let path = rest.find('/').map_or("/", |index| &rest[index..]);
    path.split('?').next().unwrap_or(path).to_string()
}

fn json_response(status: u16, body: Value) -> TransportResponse {
    TransportResponse {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: Box::pin(futures::stream::iter([Ok::<Bytes, TransportError>(
            Bytes::from(body.to_string()),
        )])),
    }
}

fn stream_events(events: &[Value], delivery_id: Option<&str>, offset: usize) -> Vec<StreamEvent> {
    let bodies: Vec<_> = events
        .iter()
        .map(|event| serde_json::from_value::<StreamEventBody>(event.clone()).expect("eve event"))
        .collect();
    bodies
        .into_iter()
        .enumerate()
        .map(|(index, body)| stamp_test_event(body, offset + index))
        .map(|mut event| {
            if let (Some(id), Some(meta)) = (delivery_id, event.meta.as_mut()) {
                meta.delivery_ids = Some(vec![id.to_string()]);
            }
            event
        })
        .collect()
}

fn native_stream_response(events: &[StreamEvent]) -> TransportResponse {
    let chunks: Vec<Result<Bytes, TransportError>> = events
        .iter()
        .map(|event| Ok(encode_message_stream_event(event)))
        .collect();
    TransportResponse {
        status: 200,
        headers: vec![
            ("content-type".into(), "application/x-ndjson".into()),
            (
                EVE_STREAM_VERSION_HEADER.into(),
                MessageStreamVersion::CURRENT.as_str().into(),
            ),
        ],
        body: Box::pin(futures::stream::iter(chunks)),
    }
}

#[async_trait::async_trait]
impl HttpTransport for ScriptedServer {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        let path = path_of(&request.url);
        let mut state = self.state.lock().unwrap();
        state.requests.push(TransportRequest {
            method: request.method,
            url: request.url.clone(),
            headers: request.headers.clone(),
            body: request.body.clone(),
            redirect: request.redirect,
            signal: None,
        });
        if request.method == Method::Post && path.ends_with("/cancel") {
            let segments: Vec<&str> = path.split('/').collect();
            let session_id = segments[segments.len() - 2].to_string();
            state.cancels.push(session_id.clone());
            return Ok(if self.cancel_accepted {
                json_response(
                    202,
                    json!({ "ok": true, "sessionId": session_id, "status": "accepted" }),
                )
            } else {
                json_response(200, json!({ "ok": true, "status": "no_active_turn" }))
            });
        }
        if request.method == Method::Post && path == "/eve/v1/session" && request.body.is_none() {
            if let Some(create) = &self.create {
                let count = state.requests.len();
                drop(state);
                return create(count);
            }
            let session_id = state.pending_turns.front().map(|turn| turn.session_id);
            return Ok(json_response(202, json!({ "sessionId": session_id })));
        }
        if request.method == Method::Post {
            let Some(next) = state.pending_turns.pop_front() else {
                return Ok(json_response(
                    500,
                    json!({ "error": "No scripted turn.", "ok": false }),
                ));
            };
            let body: Value = serde_json::from_slice(request.body.as_deref().unwrap_or_default())
                .expect("JSON post body");
            state.posts.push(Post {
                body,
                url: request.url.clone(),
            });
            let delivery_id = format!("delivery_{}", state.posts.len());
            state
                .stream_queues
                .entry(next.session_id.to_string())
                .or_default()
                .push_back((next.events, Some(delivery_id.clone())));
            let status = if state.posts.len() == 1 { 202 } else { 200 };
            return Ok(json_response(
                status,
                json!({ "ok": true, "sessionId": next.session_id, "deliveryId": delivery_id }),
            ));
        }
        let segments: Vec<&str> = path.split('/').collect();
        let session_id = segments
            .len()
            .checked_sub(2)
            .map(|index| segments[index])
            .unwrap_or_default();
        if request.url.contains("includeTailIndex=1") {
            let history = state.history.get(session_id).cloned().unwrap_or_default();
            let mut response = native_stream_response(&history);
            response.headers.push((
                EVE_STREAM_TAIL_INDEX_HEADER.into(),
                (history.len() as i64 - 1).to_string(),
            ));
            return Ok(response);
        }
        match state
            .stream_queues
            .get_mut(session_id)
            .and_then(VecDeque::pop_front)
        {
            Some((events, delivery_id)) => {
                let history = state.history.entry(session_id.to_string()).or_default();
                let events = stream_events(&events, delivery_id.as_deref(), history.len());
                history.extend(events.iter().cloned());
                Ok(native_stream_response(&events))
            }
            None => Ok(json_response(
                404,
                json!({ "error": "No stream.", "ok": false }),
            )),
        }
    }
}

// --- eve's event builders ------------------------------------------------------------------

fn turn_started(turn_id: &str, trace: Option<Value>) -> Value {
    let mut data = json!({ "sequence": 0, "turnId": turn_id });
    if let Some(trace) = trace {
        data["trace"] = trace;
    }
    json!({ "data": data, "type": "turn.started" })
}

fn message_received(message: &str, turn_id: &str) -> Value {
    json!({
        "data": { "message": message, "parts": [{ "text": message, "type": "text" }], "sequence": 1, "turnId": turn_id },
        "type": "message.received",
    })
}

fn turn_completed(turn_id: &str) -> Value {
    json!({ "data": { "sequence": 3, "turnId": turn_id }, "type": "turn.completed" })
}

fn session_waiting() -> Value {
    json!({
        "data": { "continuationToken": "session-id", "wait": "next-user-message" },
        "type": "session.waiting",
    })
}

fn session_completed() -> Value {
    json!({ "type": "session.completed" })
}

fn message_completed(message: &str, turn_id: &str) -> Value {
    json!({
        "data": { "finishReason": "stop", "message": message, "sequence": 1, "stepIndex": 0, "turnId": turn_id },
        "type": "message.completed",
    })
}

fn input_requested(turn_id: &str, request_id: &str, tool_name: &str) -> Value {
    json!({
        "data": {
            "requests": [{
                "action": { "callId": "call_1", "input": { "command": "pwd" }, "kind": "tool-call", "toolName": tool_name },
                "allowFreeform": false,
                "display": "confirmation",
                "kind": "tool-approval",
                "options": [{ "id": "approve", "label": "Approve" }, { "id": "cancel", "label": "Cancel" }],
                "prompt": "Approve?",
                "requestId": request_id,
            }],
            "sequence": 1,
            "stepIndex": 0,
            "turnId": turn_id,
        },
        "type": "input.requested",
    })
}

fn action_result(turn_id: &str, tool_name: &str, output: &str) -> Value {
    json!({
        "data": {
            "result": { "callId": "call_1", "kind": "tool-result", "output": output, "toolName": tool_name },
            "sequence": 1,
            "status": "completed",
            "stepIndex": 0,
            "turnId": turn_id,
        },
        "type": "action.result",
    })
}

fn actions_requested(turn_id: &str, tool_name: &str, call_id: &str) -> Value {
    json!({
        "data": {
            "actions": [{ "callId": call_id, "input": { "city": "Lisbon" }, "kind": "tool-call", "toolName": tool_name }],
            "sequence": 2,
            "stepIndex": 0,
            "turnId": turn_id,
        },
        "type": "actions.requested",
    })
}

fn subagent_called(turn_id: &str, child_session_id: &str, name: &str) -> Value {
    json!({
        "data": {
            "callId": "call_subagent",
            "childSessionId": child_session_id,
            "childStreamPath": format!("/eve/v1/session/{child_session_id}/stream"),
            "sessionId": "parent-session",
            "sequence": 1,
            "name": name,
            "toolName": name,
            "turnId": turn_id,
            "workflowId": "workflow_child",
        },
        "type": "subagent.called",
    })
}

// --- runner plumbing ---------------------------------------------------------------------

type Body = futures::future::BoxFuture<'static, Result<(), EvalAbort>>;

fn eval_with(
    id: &str,
    test: impl Fn(EvalContext) -> Body + Send + Sync + 'static,
) -> crate::types::Eval {
    crate::types::Eval {
        id: id.into(),
        definition: EvalDefinition {
            input: EvalInput::new(Arc::new(test)),
        },
    }
}

fn client_over(
    transport: Arc<ScriptedServer>,
    auth: Option<ClientAuth>,
) -> Arc<adam_client::Client> {
    let mut options = ClientOptions::new("https://eve.test");
    options.auth = auth;
    Arc::new(adam_client::Client::with_transport(
        options,
        transport,
        Arc::new(adam_client::clock::TokioSleeper),
    ))
}

async fn run_with(
    server: Arc<ScriptedServer>,
    evaluation: crate::types::Eval,
    auth: Option<ClientAuth>,
    dev_routes: bool,
    on_session_start: Option<Arc<dyn Fn(EvalSessionStartedEvent) + Send + Sync>>,
) -> ExecuteTaskResult {
    let client = client_over(server, auth);
    let target = crate::target::create_eval_target_handle(
        Arc::clone(&client),
        if dev_routes {
            TargetKind::Local
        } else {
            TargetKind::Remote
        },
        "https://eve.test",
        TargetCapabilities { dev_routes },
    );
    execute_task(ExecuteTaskOptions {
        client,
        evaluation,
        on_log: None,
        on_session_start,
        target,
        timeout_ms: Some(10_000),
        shared_context: None,
    })
    .await
}

async fn run(server: Arc<ScriptedServer>, evaluation: crate::types::Eval) -> ExecuteTaskResult {
    run_with(server, evaluation, None, true, None).await
}

fn pending(count: usize) -> ToolCallMatchOptions {
    ToolCallMatchOptions::default()
        .status(ActionStatus::Pending)
        .count(count)
}

fn completed(count: usize) -> ToolCallMatchOptions {
    ToolCallMatchOptions::default()
        .status(ActionStatus::Completed)
        .count(count)
}

// --- cases --------------------------------------------------------------------------------

#[tokio::test]
async fn creates_accepted_sessions_without_consuming_events_and_reuses_them_for_sends() {
    let server = ScriptedServer::new(vec![turn(
        "session_1",
        vec![
            turn_started("turn_0", Some(trace(TRACE_A))),
            session_waiting(),
        ],
    )]);
    let starts = Arc::new(Mutex::new(0usize));
    let seen = Arc::clone(&starts);
    let on_start: Arc<dyn Fn(EvalSessionStartedEvent) + Send + Sync> =
        Arc::new(move |_| *seen.lock().unwrap() += 1);
    let body_server = Arc::clone(&server);
    let body_starts = Arc::clone(&starts);
    let outcome = run_with(
        Arc::clone(&server),
        eval_with("test-eval", move |t| {
            let server = Arc::clone(&body_server);
            let starts = Arc::clone(&body_starts);
            Box::pin(async move {
                let session = t
                    .session(CreateSessionOptions {
                        headers: Some(vec![("x-create".into(), "yes".into())]),
                        ..Default::default()
                    })
                    .await?;
                assert_eq!(session.session_id(), "session_1");
                let state = session.client_state();
                assert_eq!(
                    (state.session_id.as_str(), state.stream_index),
                    ("session_1", 0)
                );
                assert!(session.events().is_empty());
                {
                    let requests = &server.state.lock().unwrap().requests;
                    assert_eq!(requests.len(), 1);
                    let header = |name: &str| {
                        requests[0]
                            .headers
                            .iter()
                            .find(|(key, _)| key.eq_ignore_ascii_case(name))
                            .map(|(_, value)| value.clone())
                    };
                    assert!(requests[0].body.is_none());
                    assert_eq!(
                        header("authorization").as_deref(),
                        Some("Bearer eval-token")
                    );
                    assert_eq!(header("x-create").as_deref(), Some("yes"));
                }
                assert_eq!(*starts.lock().unwrap(), 0);
                let turn = session.send_text("Hello Alice").await?;
                assert_eq!(turn.session.session_id(), session.session_id());
                assert_eq!(turn.session_id, session.session_id());
                Ok(())
            })
        }),
        Some(ClientAuth::Bearer(TokenValue::static_value("eval-token"))),
        true,
        Some(on_start),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(server.post_paths(), vec!["/eve/v1/session/session_1"]);
    assert_eq!(outcome.result.sessions.len(), 1);
    assert_eq!(*starts.lock().unwrap(), 1);
}

#[tokio::test]
async fn creates_a_fresh_session_for_each_send_in_one_request_and_continues_through_the_returned_session()
 {
    let server = ScriptedServer::new(vec![
        turn(
            "alice",
            vec![
                turn_started("turn_0", None),
                message_completed("Alice", "turn_0"),
                session_waiting(),
            ],
        ),
        turn(
            "bob",
            vec![
                turn_started("turn_0", None),
                message_completed("Bob", "turn_0"),
                session_waiting(),
            ],
        ),
        turn(
            "alice",
            vec![
                turn_started("turn_1", None),
                message_completed("Welcome back Alice", "turn_1"),
                session_waiting(),
            ],
        ),
    ]);
    let outcome = run(
        Arc::clone(&server),
        eval_with("test-eval", |t| {
            Box::pin(async move {
                let alice = t.send_text("I am Alice").await?;
                let bob = t.send_text("I am Bob").await?;
                assert_ne!(alice.session.session_id(), bob.session.session_id());
                let followup = alice.session.send_text("Hello again").await?;
                assert_eq!(followup.session.session_id(), alice.session.session_id());
                assert_eq!(alice.message.as_deref(), Some("Alice"));
                assert!(!bob.session.events().iter().any(|event| {
                    let wire = serde_json::to_value(event).unwrap();
                    wire["type"] == "turn.started" && wire["data"]["turnId"] == "turn_1"
                }));
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(
        server.post_paths(),
        vec![
            "/eve/v1/session",
            "/eve/v1/session",
            "/eve/v1/session/alice"
        ]
    );
    assert_eq!(
        server.post_bodies(),
        vec![
            json!({ "message": "I am Alice" }),
            json!({ "message": "I am Bob" }),
            json!({ "message": "Hello again", "turnPolicy": "queue" }),
        ]
    );
    assert_eq!(outcome.result.sessions.len(), 2);
    assert_eq!(
        outcome.result.final_message.as_deref(),
        Some("Welcome back Alice")
    );
}

#[tokio::test]
async fn creates_independent_sessions_concurrently_and_does_not_expose_failed_creations() {
    let server = Arc::new(ScriptedServer {
        state: Mutex::new(ServerState::default()),
        cancel_accepted: false,
        create: Some(Box::new(|count| {
            if count == 1 {
                return Err(TransportError::Other("Create failed".into()));
            }
            Ok(json_response(
                202,
                json!({ "sessionId": format!("session_{count}") }),
            ))
        })),
    });
    let outcome = run(
        server,
        eval_with("test-eval", |t| {
            Box::pin(async move {
                let failed = t.session(CreateSessionOptions::default()).await;
                assert!(
                    failed
                        .as_ref()
                        .is_err_and(|error| error.to_string().contains("Create failed")),
                    "{failed:?}"
                );
                let (first, second) = futures::join!(
                    t.session(CreateSessionOptions::default()),
                    t.session(CreateSessionOptions::default())
                );
                let (first, second) = (first?, second?);
                assert_ne!(first.session_id(), second.session_id());
                assert!(first.events().is_empty());
                assert!(second.events().is_empty());
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(
        outcome
            .result
            .sessions
            .iter()
            .map(|session| session.session_id.clone().unwrap_or_default())
            .collect::<Vec<_>>(),
        vec!["session_2", "session_3"]
    );
}

#[tokio::test]
async fn runs_a_scripted_eval_with_hitl_helpers() {
    let server = ScriptedServer::new(vec![
        turn(
            "session_1",
            vec![
                turn_started("turn_1", None),
                input_requested("turn_1", "approval_1", "bash"),
                turn_completed("turn_1"),
                session_waiting(),
            ],
        ),
        turn(
            "session_1",
            vec![
                json!({ "type": "input.resolved", "data": { "turnId": "turn_1", "sequence": 1, "stepIndex": 0, "resolutions": [{ "kind": "tool-approval", "requestId": "approval_1", "outcome": "approved" }] } }),
                turn_started("turn_2", None),
                action_result("turn_2", "bash", "approved"),
                message_completed("approved", "turn_2"),
                turn_completed("turn_2"),
                session_completed(),
            ],
        ),
    ]);
    let outcome = run(
        Arc::clone(&server),
        eval_with("approve", |t| {
            Box::pin(async move {
                let parked = t.send_text("run pwd").await?;
                let session = parked.session.clone();
                parked.called_tool("bash", pending(1));
                let request = session.require_input_request(InputRequestMatchOptions {
                    display: Some("confirmation".into()),
                    input: Some(json!({ "command": "pwd" }).into()),
                    option_ids: Some(json!(["approve", "cancel"]).into()),
                    prompt: Some(ValueMatcher::Regex(Regex::new("Approve").unwrap())),
                    tool_name: Some("bash".into()),
                })?;
                assert_eq!(request.request_id, "approval_1");
                let approved = session.respond_all("approve").await?;
                approved.called_tool("bash", completed(1));
                t.called_tool("bash", completed(1));
                Ok(())
            })
        }),
    )
    .await;
    let result = &outcome.result;
    assert_eq!(result.output, json!("approved"));
    assert_eq!(result.status, EvalOutcome::Completed);
    assert_eq!(
        result
            .derived
            .input_requests
            .iter()
            .map(|request| request.request_id.as_str())
            .collect::<Vec<_>>(),
        vec!["approval_1"]
    );
    assert_eq!(result.sessions.len(), 1);
    assert_eq!(
        server.post_bodies(),
        vec![
            json!({ "message": "run pwd" }),
            json!({ "inputResponses": [{ "optionId": "approve", "requestId": "approval_1" }] }),
        ]
    );
}

#[tokio::test]
async fn collects_every_session_trace_and_reports_the_first_one_live() {
    let server = ScriptedServer::new(vec![
        turn(
            "session_1",
            vec![
                turn_started("turn_1", Some(trace(TRACE_A))),
                turn_completed("turn_1"),
                session_waiting(),
            ],
        ),
        turn(
            "session_1",
            vec![
                turn_started("turn_2", Some(trace(TRACE_B))),
                message_completed("done", "turn_2"),
                turn_completed("turn_2"),
                session_completed(),
            ],
        ),
    ]);
    let starts: Arc<Mutex<Vec<EvalSessionStartedEvent>>> = Arc::default();
    let seen = Arc::clone(&starts);
    let outcome = run_with(
        server,
        eval_with("trace-contexts", |t| {
            Box::pin(async move {
                let first = t.send_text("first").await?;
                first.session.send_text("second").await?;
                Ok(())
            })
        }),
        None,
        true,
        Some(Arc::new(move |event| seen.lock().unwrap().push(event))),
    )
    .await;
    let starts = starts.lock().unwrap().clone();
    assert_eq!(starts.len(), 1);
    assert!(starts[0].primary);
    assert_eq!(starts[0].session_id, "session_1");
    assert_eq!(starts[0].started_at, "2026-01-01T00:00:00.000Z");
    assert_eq!(
        serde_json::to_value(&starts[0].trace_context).unwrap(),
        trace(TRACE_A)
    );
    assert_eq!(
        serde_json::to_value(&outcome.result.sessions[0].trace_contexts).unwrap(),
        json!([trace(TRACE_A), trace(TRACE_B)])
    );
    let with_session = |value: Value| {
        let mut value = value;
        value["primary"] = json!(true);
        value["sessionId"] = json!("session_1");
        value
    };
    assert_eq!(
        serde_json::to_value(&outcome.result.trace_contexts).unwrap(),
        json!([with_session(trace(TRACE_A)), with_session(trace(TRACE_B))])
    );
}

#[tokio::test]
async fn exposes_the_session_transcript_after_each_turn() {
    let server = ScriptedServer::new(vec![
        turn(
            "session_1",
            vec![
                turn_started("turn_1", None),
                message_received("Remember marigold.", "turn_1"),
                message_completed("I will remember marigold.", "turn_1"),
                turn_completed("turn_1"),
                session_waiting(),
            ],
        ),
        turn(
            "session_1",
            vec![
                turn_started("turn_2", None),
                message_received("What word did I ask you to remember?", "turn_2"),
                message_completed("marigold", "turn_2"),
                turn_completed("turn_2"),
                session_completed(),
            ],
        ),
    ]);
    let outcome = run(
        server,
        eval_with("transcript", |t| {
            Box::pin(async move {
                let first = t.send_text("Remember marigold.").await?;
                let session = first.session.clone();
                assert_eq!(
                    session.transcript(),
                    "User:\nRemember marigold.\n\nAssistant:\nI will remember marigold."
                );
                session
                    .send_text("What word did I ask you to remember?")
                    .await?;
                assert_eq!(
                    session.transcript(),
                    [
                        "User:\nRemember marigold.",
                        "Assistant:\nI will remember marigold.",
                        "User:\nWhat word did I ask you to remember?",
                        "Assistant:\nmarigold",
                    ]
                    .join("\n\n")
                );
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
}

#[tokio::test]
async fn sends_a_single_turn_for_input_evals() {
    let server = ScriptedServer::new(vec![turn(
        "session_1",
        vec![
            turn_started("turn_1", None),
            message_completed("case output", "turn_1"),
            turn_completed("turn_1"),
            session_completed(),
        ],
    )]);
    let outcome = run(
        Arc::clone(&server),
        eval_with("input-eval", |t| {
            Box::pin(async move {
                t.send_text("case prompt").await?;
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.result.output, json!("case output"));
    assert_eq!(server.post_bodies()[0], json!({ "message": "case prompt" }));
}

#[tokio::test]
async fn captures_independent_sessions_created_by_send() {
    let server = ScriptedServer::new(vec![
        turn(
            "primary",
            vec![
                turn_started("turn_1", None),
                message_completed("primary done", "turn_1"),
                turn_completed("turn_1"),
                session_completed(),
            ],
        ),
        turn(
            "secondary",
            vec![
                turn_started("turn_2", None),
                message_received("secondary", "turn_2"),
                message_completed("secondary done", "turn_2"),
                actions_requested("turn_2", "get_weather", "call_weather"),
                turn_completed("turn_2"),
                session_completed(),
            ],
        ),
    ]);
    let transcript: Arc<Mutex<Option<String>>> = Arc::default();
    let captured = Arc::clone(&transcript);
    let outcome = run(
        server,
        eval_with("multi-session", move |t| {
            let captured = Arc::clone(&captured);
            Box::pin(async move {
                t.send_text("primary").await?;
                let secondary = t.send_text("secondary").await?;
                *captured.lock().unwrap() = Some(secondary.session.transcript());
                Ok(())
            })
        }),
    )
    .await;
    let result = &outcome.result;
    assert_eq!(result.session_id.as_deref(), Some("primary"));
    assert_eq!(
        result
            .sessions
            .iter()
            .map(|session| session.session_id.clone().unwrap_or_default())
            .collect::<Vec<_>>(),
        vec!["primary", "secondary"]
    );
    assert_eq!(result.events.len(), 10);
    assert_eq!(
        transcript.lock().unwrap().as_deref(),
        Some("User:\nsecondary\n\nAssistant:\nsecondary done")
    );
    assert_eq!(
        result
            .derived
            .tool_calls
            .iter()
            .map(|call| call.session_id.clone().unwrap_or_default())
            .collect::<Vec<_>>(),
        vec!["secondary"]
    );
}

#[tokio::test]
async fn records_assertions_against_individual_turns_without_leaking_other_turns() {
    let server = ScriptedServer::new(vec![
        turn(
            "session_1",
            vec![
                turn_started("turn_1", None),
                actions_requested("turn_1", "alpha", "call_weather"),
                turn_completed("turn_1"),
                session_waiting(),
            ],
        ),
        turn(
            "session_1",
            vec![
                turn_started("turn_2", None),
                message_completed("done", "turn_2"),
                turn_completed("turn_2"),
                session_completed(),
            ],
        ),
    ]);
    let outcome = run(
        server,
        eval_with("turn-scopes", |t| {
            Box::pin(async move {
                let first = t.send_text("first").await?;
                let second = first.session.send_text("second").await?;
                let call = first.require_tool_call(
                    "alpha",
                    ToolCallMatchOptions::default().status(ActionStatus::Pending),
                )?;
                assert_eq!(call.name, "alpha");
                first.called_tool("alpha", pending(1));
                second.not_called_tool("alpha");
                t.called_tool("alpha", pending(1));
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.assertions.len(), 4, "{:?}", outcome.assertions);
    assert!(outcome.assertions.iter().all(|assertion| assertion.passed));
}

#[tokio::test]
async fn snapshots_session_assertions_when_they_are_recorded() {
    let server = ScriptedServer::new(vec![
        turn(
            "session_1",
            vec![
                turn_started("turn_1", None),
                actions_requested("turn_1", "alpha", "call_1"),
                turn_completed("turn_1"),
                session_waiting(),
            ],
        ),
        turn(
            "session_1",
            vec![
                turn_started("turn_2", None),
                actions_requested("turn_2", "alpha", "call_2"),
                turn_completed("turn_2"),
                session_waiting(),
            ],
        ),
    ]);
    let outcome = run(
        server,
        eval_with("session-snapshot", |t| {
            Box::pin(async move {
                let first = t.send_text("first").await?;
                let session = first.session.clone();
                session.called_tool("alpha", pending(1));
                session.event(EventMatch::new("turn.started").count(1));
                session.send_text("second").await?;
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.assertions.len(), 2);
    assert!(
        outcome.assertions.iter().all(|assertion| assertion.passed),
        "{:?}",
        outcome.assertions
    );
}

#[tokio::test]
async fn records_a_required_assertion_and_stops_dependent_control_flow() {
    let continued = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&continued);
    let outcome = run(
        ScriptedServer::new(Vec::new()),
        eval_with("require", move |t| {
            let flag = Arc::clone(&flag);
            Box::pin(async move {
                t.require(
                    json!(1),
                    satisfies(
                        |value| value.as_f64().is_some_and(|v| v > 2.0),
                        "greater than two",
                    ),
                )
                .await?;
                *flag.lock().unwrap() = true;
                Ok(())
            })
        }),
    )
    .await;
    assert!(!*continued.lock().unwrap());
    assert_eq!(outcome.error, None);
    assert!(!outcome.assertions[0].passed);
    assert_eq!(outcome.assertions[0].severity, AssertionSeverity::Gate);
}

#[tokio::test]
async fn records_a_failed_required_tool_lookup_without_an_execution_error() {
    let server = ScriptedServer::new(vec![turn(
        "session_1",
        vec![
            turn_started("turn_1", None),
            message_completed("done", "turn_1"),
            turn_completed("turn_1"),
            session_completed(),
        ],
    )]);
    let outcome = run(
        server,
        eval_with("required-tool", |t| {
            Box::pin(async move {
                let turn = t.send_text("run").await?;
                turn.require_tool_call("missing", ToolCallMatchOptions::default())?;
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(outcome.assertions.len(), 1);
    assert_eq!(outcome.assertions[0].name, "requireToolCall");
    assert!(!outcome.assertions[0].passed);
    assert_eq!(outcome.assertions[0].severity, AssertionSeverity::Gate);
}

#[tokio::test]
async fn captures_an_explicit_skip_without_an_execution_error() {
    let outcome = run(
        ScriptedServer::new(Vec::new()),
        eval_with("skip", |t| {
            Box::pin(async move { Err(t.skip("dev routes unavailable")) })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(
        outcome.skip_reason.as_deref(),
        Some("dev routes unavailable")
    );
}

#[tokio::test]
async fn rejects_a_skip_after_an_assertion_has_already_been_recorded() {
    let outcome = run(
        ScriptedServer::new(Vec::new()),
        eval_with("late-skip", |t| {
            Box::pin(async move {
                t.check(
                    json!(1),
                    satisfies(|value| value == &json!(1), "equals one"),
                );
                Err(t.skip("too late"))
            })
        }),
    )
    .await;
    assert_eq!(outcome.skip_reason, None);
    let error = outcome.error.unwrap_or_default();
    assert!(error.contains("skip() must be called before"), "{error}");
}

#[tokio::test]
async fn coordinates_started_and_externally_watched_live_turns_through_one_stream_owner() {
    let server = ScriptedServer::with(
        vec![
            turn(
                "parent-session",
                vec![
                    turn_started("parent-turn", None),
                    subagent_called("parent-turn", "child-session", "sleeper"),
                    turn_completed("parent-turn"),
                    session_waiting(),
                ],
            ),
            turn(
                "child-session",
                vec![
                    turn_started("child-follow-up", None),
                    message_completed("child continued", "child-follow-up"),
                    turn_completed("child-follow-up"),
                    session_waiting(),
                ],
            ),
        ],
        vec![turn(
            "child-session",
            vec![
                turn_started("child-turn", None),
                actions_requested("child-turn", "wait-for-cancellation", "call_weather"),
                turn_completed("child-turn"),
                session_waiting(),
            ],
        )],
        true,
    );
    let outcome = run(
        Arc::clone(&server),
        eval_with("live-turns", |t| {
            Box::pin(async move {
                let conversation = t.session(CreateSessionOptions::default()).await?;
                let parent = conversation
                    .start("delegate", SendTurnOptions::default())
                    .await?;
                assert_eq!(parent.session_id(), "parent-session");

                let called = parent
                    .wait_for_event("subagent.called", Some(json!({ "name": "sleeper" }).into()))
                    .await?;
                let called = serde_json::to_value(&called).unwrap();
                let child_session_id = called["data"]["childSessionId"]
                    .as_str()
                    .unwrap()
                    .to_string();
                assert_eq!(child_session_id, "child-session");

                let child = t.target().watch_turn(&child_session_id, None)?;
                let wants_cancellation = ValueMatcher::Predicate(Arc::new(|actions| {
                    actions.and_then(Value::as_array).is_some_and(|actions| {
                        actions.iter().any(|action| {
                            action["kind"] == "tool-call"
                                && action["toolName"] == "wait-for-cancellation"
                        })
                    })
                }));
                let mut data = indexmap::IndexMap::new();
                data.insert("actions".to_string(), wants_cancellation);
                let requested = child
                    .wait_for_event("actions.requested", Some(ValueMatcher::Object(data)))
                    .await?;
                let requested = serde_json::to_value(&requested).unwrap();
                assert_eq!(requested["data"]["actions"].as_array().unwrap().len(), 1);
                let cancelled = parent.cancel().await?;
                assert_eq!(
                    serde_json::to_value(&cancelled).unwrap(),
                    json!({ "sessionId": "parent-session", "status": "accepted" })
                );

                let (parent_turn, child_turn) = futures::join!(parent.result(), child.result());
                let (parent_turn, child_turn) = (parent_turn?, child_turn?);
                let again = parent.result().await?;
                assert_eq!(again.session_id, parent_turn.session_id);
                assert_eq!(again.events, parent_turn.events);
                parent_turn.event(EventMatch::new("subagent.called").count(1));
                child_turn.called_tool("wait-for-cancellation", pending(1));
                let missing = parent.wait_for_event("subagent.completed", None).await;
                assert!(
                    missing
                        .as_ref()
                        .is_err_and(|error| error.to_string().contains("session.waiting")),
                    "{missing:?}"
                );

                let follow_up = child.session().send_text("continue child").await?;
                follow_up.message_includes("child continued");
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(server.state.lock().unwrap().cancels, vec!["parent-session"]);
    assert_eq!(
        server.post_bodies()[1],
        json!({ "message": "continue child", "turnPolicy": "queue" })
    );
    assert_eq!(
        outcome
            .result
            .sessions
            .iter()
            .map(|session| session.session_id.clone().unwrap_or_default())
            .collect::<Vec<_>>(),
        vec!["parent-session", "child-session"]
    );
    assert!(
        outcome.assertions.iter().all(|assertion| assertion.passed),
        "{:?}",
        outcome.assertions
    );
}

#[tokio::test]
async fn fails_unmatched_live_event_waiters_without_rejecting_the_failed_turn_result() {
    let server = ScriptedServer::new(vec![turn(
        "failed-session",
        vec![
            turn_started("failed-turn", None),
            json!({
                "data": { "code": "MODEL_FAILED", "message": "model failed", "sessionId": "failed-session" },
                "type": "session.failed",
            }),
        ],
    )]);
    let outcome = run(
        server,
        eval_with("live-turn-failure", |t| {
            Box::pin(async move {
                let session = t.session(CreateSessionOptions::default()).await?;
                let live = session.start("fail", SendTurnOptions::default()).await?;
                let waited = live.wait_for_event("actions.requested", None).await;
                assert!(
                    waited
                        .as_ref()
                        .is_err_and(|error| error.to_string().contains("session.failed")),
                    "{waited:?}"
                );
                let result = live.result().await?;
                assert_eq!(result.status, EvalOutcome::Failed);
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(outcome.result.status, EvalOutcome::Failed);
}

#[tokio::test]
async fn attaches_to_a_target_created_session_and_captures_its_stream() {
    let server = ScriptedServer::with(
        Vec::new(),
        vec![turn(
            "channel-session",
            vec![
                turn_started("turn_1", None),
                message_completed("channel done", "turn_1"),
                turn_completed("turn_1"),
                session_completed(),
            ],
        )],
        false,
    );
    let outcome = run(
        server,
        eval_with("attach", |t| {
            Box::pin(async move {
                let session = t.target().attach_session("channel-session", None).await?;
                session.succeeded();
                session.message_includes("channel done");
                Ok(())
            })
        }),
    )
    .await;
    let result = &outcome.result;
    assert_eq!(result.output, json!("channel done"));
    assert_eq!(
        result
            .sessions
            .iter()
            .map(|session| session.session_id.clone().unwrap_or_default())
            .collect::<Vec<_>>(),
        vec!["channel-session"]
    );
    assert!(
        result
            .events
            .iter()
            .any(|event| serde_json::to_value(event).unwrap()["type"] == "message.completed")
    );
    assert!(
        outcome.assertions.iter().all(|assertion| assertion.passed),
        "{:?}",
        outcome.assertions
    );
}

#[tokio::test]
async fn sends_a_follow_up_on_an_attached_fixed_session_id() {
    // The attached stream parks with a token the eval never saw from a POST response: the only
    // way the follow-up can carry it is recovery from the `session.waiting` boundary event.
    let server = ScriptedServer::with(
        vec![turn(
            "channel-session",
            vec![
                turn_started("turn_2", None),
                message_completed("follow-up done", "turn_2"),
                turn_completed("turn_2"),
                session_waiting(),
            ],
        )],
        vec![turn(
            "channel-session",
            vec![
                turn_started("turn_1", None),
                message_completed("channel done", "turn_1"),
                turn_completed("turn_1"),
                session_waiting(),
            ],
        )],
        false,
    );
    let outcome = run(
        Arc::clone(&server),
        eval_with("attach-send", |t| {
            Box::pin(async move {
                let session = t.target().attach_session("channel-session", None).await?;
                let follow_up = session.send_text("continue please").await?;
                follow_up
                    .expect_ok()
                    .map_err(|error| EvalAbort::Failed(error.to_string()))?;
                follow_up.message_includes("follow-up done");
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(outcome.error, None);
    assert_eq!(server.posts().len(), 1);
    assert_eq!(server.post_paths()[0], "/eve/v1/session/channel-session");
    assert_eq!(
        server.post_bodies()[0],
        json!({ "message": "continue please", "turnPolicy": "queue" })
    );
    assert!(
        outcome.assertions.iter().all(|assertion| assertion.passed),
        "{:?}",
        outcome.assertions
    );
}

#[tokio::test]
async fn uses_structured_turn_data_as_the_scoped_and_aggregate_output() {
    let server = ScriptedServer::new(vec![turn(
        "structured",
        vec![
            turn_started("turn_1", None),
            json!({
                "type": "result.completed",
                "data": { "result": { "count": 2, "title": "Done" }, "sequence": 1, "stepIndex": 0, "turnId": "turn_1" },
            }),
            turn_completed("turn_1"),
            session_completed(),
        ],
    )]);
    let outcome = run(
        server,
        eval_with("structured-output", |t| {
            Box::pin(async move {
                let turn = t
                    .send(
                        adam_protocol::UserContent::Text("structured".into()),
                        SendTurnOptions {
                            output_schema: json!({ "type": "object" }).as_object().cloned(),
                            ..Default::default()
                        },
                    )
                    .await?;
                // `z.object({ count: z.number(), title: z.string() })`.
                turn.output_matches(Arc::new(|value: &Value| {
                    if value["count"].is_number() && value["title"].is_string() {
                        Ok(())
                    } else {
                        Err(Vec::new())
                    }
                }));
                turn.output_equals(json!({ "count": 2, "title": "Done" }));
                Ok(())
            })
        }),
    )
    .await;
    assert_eq!(
        outcome.result.output,
        json!({ "count": 2, "title": "Done" })
    );
    assert!(
        outcome.assertions.iter().all(|assertion| assertion.passed),
        "{:?}",
        outcome.assertions
    );
}

#[tokio::test]
async fn captures_a_schedule_dispatch_capability_failure_as_the_task_error() {
    // A failing body is surfaced as `error` (execute_eval turns it into a failed verdict)
    // rather than failing the runner.
    let outcome = run_with(
        ScriptedServer::new(Vec::new()),
        eval_with("no-dev-routes-schedule", |t| {
            Box::pin(async move {
                t.target().dispatch_schedule("heartbeat").await?;
                Ok(())
            })
        }),
        None,
        false,
        None,
    )
    .await;
    let error = outcome.error.unwrap_or_default();
    assert!(
        error.contains("requires a target with dev routes enabled"),
        "{error}"
    );
}
