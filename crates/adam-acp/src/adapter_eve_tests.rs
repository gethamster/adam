//! 1:1 port of eve's `acp/adapter.test.ts`.
//!
//! eve's `FakeClientSession` records every turn it is asked to open (`{ message }` or
//! `{ inputResponses }`), answers each with the next scripted turn, and spies on `cancel` and
//! `reset`; the ACP client side is a `notify`/`request` pair. This file keeps that shape: turns are
//! scripted as eve's JSON stream events, sends are recorded as eve's payload objects, and a test
//! may replace `send` (eve's `session.send = vi.fn(...)`) to gate a POST or keep a turn open.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_client::cancel::CancelSignal;
use adam_client::client_error::ClientError;
use adam_protocol::input::InputResponse;
use adam_protocol::message::{EventMeta, StreamEvent, StreamEventBody};
use adam_protocol::user_content::UserContent;
use futures::future::BoxFuture;
use serde_json::{Value as JsonValue, json};

use super::*;
use crate::jsonrpc::{
    ACP_REQUEST_CANCELLED, InitializeRequest, NewSessionRequest, PromptRequest, RequestError,
    StopReason,
};

type SendOverride =
    Box<dyn Fn() -> BoxFuture<'static, Result<AcpEventStream, BoxError>> + Send + Sync>;

/// eve's `FakeClientSession`.
#[derive(Default)]
struct FakeClientSession {
    turns: StdMutex<VecDeque<Vec<JsonValue>>>,
    sends: StdMutex<Vec<JsonValue>>,
    cancels: StdMutex<Vec<Option<String>>>,
    resets: AtomicUsize,
    /// How many upcoming `reset` calls reject (`mockRejectedValueOnce`).
    failing_resets: AtomicUsize,
    send_override: StdMutex<Option<Arc<SendOverride>>>,
}

fn stamped(index: usize, body: JsonValue) -> Result<StreamEvent, BoxError> {
    let body: StreamEventBody = serde_json::from_value(body)?;
    Ok(StreamEvent {
        body,
        meta: Some(EventMeta {
            at: "2026-07-29T00:00:00.000Z".into(),
            id: Some(format!("event-{index}")),
            delivery_ids: None,
        }),
    })
}

fn stream_of(events: Vec<JsonValue>) -> AcpEventStream {
    Box::pin(futures::stream::iter(
        events
            .into_iter()
            .enumerate()
            .map(|(index, body)| stamped(index, body)),
    ))
}

impl FakeClientSession {
    fn new(turns: Vec<Vec<JsonValue>>) -> Arc<Self> {
        Arc::new(Self {
            turns: StdMutex::new(turns.into()),
            ..Default::default()
        })
    }

    fn replace_send(&self, send: SendOverride) {
        *self.send_override.lock().unwrap() = Some(Arc::new(send));
    }

    fn next(&self, input: JsonValue) -> AcpEventStream {
        self.sends.lock().unwrap().push(input);
        let events = self.turns.lock().unwrap().pop_front().unwrap_or_default();
        stream_of(events)
    }

    fn sends(&self) -> Vec<JsonValue> {
        self.sends.lock().unwrap().clone()
    }

    fn cancels(&self) -> Vec<Option<String>> {
        self.cancels.lock().unwrap().clone()
    }
}

impl AdapterClientSession for FakeClientSession {
    fn send(&self, message: UserContent) -> BoxFuture<'_, Result<AcpEventStream, BoxError>> {
        let replaced = self.send_override.lock().unwrap().clone();
        Box::pin(async move {
            if let Some(send) = replaced {
                return send().await;
            }
            Ok(self.next(json!({ "message": message })))
        })
    }

    fn respond(
        &self,
        input_responses: Vec<InputResponse>,
    ) -> BoxFuture<'_, Result<AcpEventStream, BoxError>> {
        Box::pin(async move { Ok(self.next(json!({ "inputResponses": input_responses }))) })
    }

    fn cancel(&self, turn_id: Option<String>) -> BoxFuture<'_, Result<(), BoxError>> {
        self.cancels.lock().unwrap().push(turn_id);
        Box::pin(async { Ok(()) })
    }

    fn reset(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.resets.fetch_add(1, Ordering::SeqCst);
        let fail = self
            .failing_resets
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok();
        Box::pin(async move {
            if fail {
                Err("server already stopped".into())
            } else {
                Ok(())
            }
        })
    }
}

/// eve's `fakeClient`: `sessions.create` sends the first message through the fake session.
struct FakeClient {
    session: Arc<FakeClientSession>,
}

impl AdapterClient for FakeClient {
    fn create_session(
        &self,
        message: UserContent,
    ) -> BoxFuture<'_, Result<CreatedAcpSession, BoxError>> {
        Box::pin(async move {
            let stream = self.session.send(message).await?;
            Ok((
                stream,
                self.session.clone() as Arc<dyn AdapterClientSession>,
            ))
        })
    }
}

fn cwd() -> String {
    std::env::current_dir()
        .unwrap()
        .to_string_lossy()
        .into_owned()
}

fn adapter_for(
    session: &Arc<FakeClientSession>,
    server_url: &str,
    workspace_root: Option<String>,
) -> Arc<EveAcpAdapter> {
    Arc::new(EveAcpAdapter::new(EveAcpAdapterOptions {
        eve_version: "1.2.3".into(),
        auth: None,
        headers: None,
        server_url: server_url.into(),
        workspace_root,
        client: Some(Arc::new(FakeClient {
            session: session.clone(),
        })),
    }))
}

/// eve's `adapterWith(turns)`: a local adapter whose workspace root is the current directory.
fn adapter_with(turns: Vec<Vec<JsonValue>>) -> (Arc<EveAcpAdapter>, Arc<FakeClientSession>) {
    let session = FakeClientSession::new(turns);
    let adapter = adapter_for(&session, "http://127.0.0.1:2000", Some(cwd()));
    (adapter, session)
}

type Notifications = Arc<StdMutex<Vec<(String, JsonValue)>>>;
type Requests = Arc<StdMutex<Vec<(String, JsonValue)>>>;
type RequestHandler =
    Arc<dyn Fn(JsonValue) -> BoxFuture<'static, Result<JsonValue, RequestError>> + Send + Sync>;

/// eve's `acpClient({ request })`.
fn acp_client(request: Option<RequestHandler>) -> (AgentContext, Notifications, Requests) {
    let notifications: Notifications = Arc::default();
    let requests: Requests = Arc::default();
    let notified = notifications.clone();
    let requested = requests.clone();
    let handler = request.unwrap_or_else(|| Arc::new(|_| Box::pin(async { Ok(json!({})) })));
    let ctx = AgentContext::new(
        Arc::new(move |method, params| {
            notified.lock().unwrap().push((method.to_string(), params));
            Box::pin(async { Ok(()) })
        }),
        Arc::new(move |method, params| {
            requested
                .lock()
                .unwrap()
                .push((method.to_string(), params.clone()));
            handler(params)
        }),
    );
    (ctx, notifications, requests)
}

async fn create_session(adapter: &EveAcpAdapter) -> String {
    adapter
        .new_session(NewSessionRequest {
            cwd: cwd(),
            mcp_servers: vec![],
            additional_directories: None,
        })
        .await
        .unwrap()
        .session_id
}

fn text_prompt(session_id: &str, text: &str) -> PromptRequest {
    serde_json::from_value(json!({
        "prompt": [{ "type": "text", "text": text }],
        "sessionId": session_id,
    }))
    .unwrap()
}

fn waiting() -> JsonValue {
    json!({
        "type": "session.waiting",
        "data": { "continuationToken": "session-id", "wait": "next-user-message" },
    })
}

fn tool_call(call_id: &str, tool_name: &str, input: JsonValue) -> JsonValue {
    json!({ "callId": call_id, "input": input, "kind": "tool-call", "toolName": tool_name })
}

fn updates(notifications: &Notifications) -> Vec<JsonValue> {
    notifications
        .lock()
        .unwrap()
        .iter()
        .map(|(_, params)| params["update"].clone())
        .collect()
}

/// The receiving half of a [`channel_turn`], taken by the one turn it opens.
type PendingTurn = Arc<StdMutex<Option<tokio::sync::mpsc::UnboundedReceiver<JsonValue>>>>;

/// A replacement `send` whose turn yields `events` as the test pushes them; the channel closes
/// when the sender drops.
fn channel_turn() -> (tokio::sync::mpsc::UnboundedSender<JsonValue>, PendingTurn) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    (tx, Arc::new(StdMutex::new(Some(rx))))
}

fn receiver_stream(rx: tokio::sync::mpsc::UnboundedReceiver<JsonValue>) -> AcpEventStream {
    Box::pin(futures::stream::unfold(
        (rx, 0usize),
        |(mut rx, index)| async move {
            let body = rx.recv().await?;
            Some((stamped(index, body), (rx, index + 1)))
        },
    ))
}

/// Waits until the session's active prompt has recorded a turn id.
async fn wait_for_active_turn(adapter: &EveAcpAdapter, session_id: &str) {
    for _ in 0..10_000 {
        let session = adapter.sessions.lock().await.get(session_id).cloned();
        if let Some(session) = session {
            let active = session.active.lock().await.clone();
            if let Some(active) = active
                && active.turn_id.lock().await.is_some()
            {
                return;
            }
        }
        tokio::task::yield_now().await;
    }
    panic!("the prompt never observed its turn");
}

#[test]
fn negotiates_stable_v1_without_advertising_workspace_capabilities() {
    let (adapter, _session) = adapter_with(vec![]);
    let response = adapter.initialize(
        serde_json::from_value::<InitializeRequest>(json!({
            "protocolVersion": 2,
            "clientCapabilities": { "fs": { "readTextFile": true }, "terminal": true },
        }))
        .unwrap(),
    );
    assert_eq!(
        serde_json::to_value(response).unwrap(),
        json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "loadSession": false,
                "promptCapabilities": {},
                "sessionCapabilities": { "close": {} },
            },
            "agentInfo": { "name": "eve", "title": "eve", "version": "1.2.3" },
            "authMethods": [],
        })
    );
}

#[tokio::test]
async fn rejects_a_different_local_cwd_and_client_provided_mcp_before_creating_a_session() {
    let (adapter, _session) = adapter_with(vec![]);
    assert!(
        adapter
            .new_session(NewSessionRequest {
                cwd: cwd(),
                mcp_servers: vec![],
                additional_directories: None,
            })
            .await
            .is_ok()
    );
    let mcp = adapter
        .new_session(NewSessionRequest {
            cwd: cwd(),
            mcp_servers: vec![json!({})],
            additional_directories: None,
        })
        .await
        .unwrap_err();
    assert!(
        mcp.message.contains("Client-provided MCP servers"),
        "{mcp:?}"
    );
    let different = adapter
        .new_session(NewSessionRequest {
            cwd: "/".into(),
            mcp_servers: vec![],
            additional_directories: None,
        })
        .await
        .unwrap_err();
    assert_eq!(different.code, crate::jsonrpc::JSONRPC_INVALID_PARAMS);
}

#[tokio::test]
async fn does_not_treat_a_remote_acp_clients_cwd_as_a_deployment_workspace() {
    let session = FakeClientSession::new(vec![]);
    let adapter = adapter_for(&session, "https://agent.example.com", None);
    assert!(
        adapter
            .new_session(NewSessionRequest {
                cwd: "/a/client/path-that-does-not-exist".into(),
                mcp_servers: vec![],
                additional_directories: None,
            })
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn streams_message_reasoning_and_tool_lifecycle_updates_in_event_order() {
    let events = vec![
        json!({ "type": "message.appended", "data": { "messageDelta": "Hi", "sequence": 1, "stepIndex": 0, "turnId": "t1" } }),
        json!({ "type": "reasoning.appended", "data": { "reasoningDelta": "Think", "sequence": 2, "stepIndex": 0, "turnId": "t1" } }),
        json!({
            "type": "actions.requested",
            "data": {
                "actions": [
                    tool_call("call-1", "weather", json!({ "city": "SF" })),
                    {
                        "callId": "workflow-1",
                        "input": { "report": "weekly" },
                        "kind": "workflow-tool-call",
                        "toolName": "publish",
                        "workflowId": "publish-workflow",
                    },
                ],
                "sequence": 3,
                "stepIndex": 0,
                "turnId": "t1",
            },
        }),
        json!({
            "type": "action.result",
            "data": {
                "result": { "callId": "call-1", "kind": "tool-result", "output": { "condition": "sunny" }, "toolName": "weather" },
                "sequence": 4,
                "status": "completed",
                "stepIndex": 0,
                "turnId": "t1",
            },
        }),
        waiting(),
    ];
    let (adapter, session) = adapter_with(vec![events]);
    let session_id = create_session(&adapter).await;
    let (client, notifications, _) = acp_client(None);

    let response = adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            client,
            CancelSignal::new(),
        )
        .await
        .unwrap();

    assert_eq!(response.stop_reason, StopReason::EndTurn);
    assert_eq!(
        session.sends(),
        vec![json!({ "message": [{ "type": "text", "text": "hello" }] })]
    );
    let updates = updates(&notifications);
    let kinds: Vec<&str> = updates
        .iter()
        .map(|update| update["sessionUpdate"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            "agent_message_chunk",
            "agent_thought_chunk",
            "tool_call",
            "tool_call",
            "tool_call_update"
        ]
    );
    assert_eq!(updates[0]["messageId"], "t1:message:0");
    assert_eq!(updates[1]["messageId"], "t1:thought:0");
    assert_eq!(updates[3]["title"], "publish");
    assert!(!serde_json::to_string(&updates).unwrap().contains("secret"));
}

#[tokio::test]
async fn round_trips_a_confirmation_response_through_the_same_logical_prompt() {
    let action = tool_call("call-1", "write", json!({ "path": "x" }));
    let (adapter, session) = adapter_with(vec![
        vec![
            json!({ "type": "actions.requested", "data": { "actions": [action], "sequence": 1, "stepIndex": 0, "turnId": "t1" } }),
            json!({
                "type": "input.requested",
                "data": {
                    "requests": [{
                        "action": action,
                        "display": "confirmation",
                        "kind": "tool-approval",
                        "options": [{ "id": "approve", "label": "Approve" }, { "id": "deny", "label": "Deny" }],
                        "prompt": "Allow write?",
                        "requestId": "request-1",
                    }],
                    "sequence": 2,
                    "stepIndex": 0,
                    "turnId": "t1",
                },
            }),
            waiting(),
        ],
        vec![waiting()],
    ]);
    let (client, _, requests) = acp_client(Some(Arc::new(|params: JsonValue| {
        Box::pin(async move {
            Ok(
                json!({ "outcome": { "outcome": "selected", "optionId": params["options"][0]["optionId"] } }),
            )
        })
    })));
    let session_id = create_session(&adapter).await;

    let response = adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            client,
            CancelSignal::new(),
        )
        .await
        .unwrap();

    assert_eq!(response.stop_reason, StopReason::EndTurn);
    assert_eq!(requests.lock().unwrap().len(), 1);
    let sends = session.sends();
    assert_eq!(sends.len(), 2);
    assert_eq!(
        sends[1],
        json!({ "inputResponses": [{ "optionId": "approve", "requestId": "request-1" }] })
    );
}

#[tokio::test]
async fn round_trips_fixed_choice_and_freeform_questions_through_form_elicitation() {
    let action = tool_call("call-1", "ask_question", json!({}));
    let (adapter, session) = adapter_with(vec![
        vec![
            json!({
                "type": "input.requested",
                "data": {
                    "requests": [
                        {
                            "action": action,
                            "allowFreeform": false,
                            "display": "select",
                            "kind": "question",
                            "options": [{ "id": "sunny", "label": "Sunny" }, { "id": "rainy", "label": "Rainy" }],
                            "prompt": "Weather?",
                            "requestId": "select-1",
                        },
                        {
                            "action": action,
                            "allowFreeform": true,
                            "display": "text",
                            "kind": "question",
                            "prompt": "Why?",
                            "requestId": "text-1",
                        },
                    ],
                    "sequence": 1,
                    "stepIndex": 0,
                    "turnId": "turn-1",
                },
            }),
            waiting(),
        ],
        vec![waiting()],
    ]);
    adapter.initialize(
        serde_json::from_value(json!({
            "clientCapabilities": { "elicitation": { "form": {} } },
            "protocolVersion": 1,
        }))
        .unwrap(),
    );
    let (client, _, requests) = acp_client(Some(Arc::new(|params: JsonValue| {
        Box::pin(async move {
            let answer = if params["requestedSchema"]["properties"]["answer"]
                .get("oneOf")
                .is_some()
            {
                "sunny"
            } else {
                "Because"
            };
            Ok(json!({ "action": "accept", "content": { "answer": answer } }))
        })
    })));
    let session_id = create_session(&adapter).await;

    adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            client,
            CancelSignal::new(),
        )
        .await
        .unwrap();

    assert_eq!(requests.lock().unwrap().len(), 2);
    assert_eq!(
        session.sends()[1],
        json!({
            "inputResponses": [
                { "optionId": "sunny", "requestId": "select-1" },
                { "requestId": "text-1", "text": "Because" },
            ],
        })
    );
}

#[tokio::test]
async fn cancels_an_outstanding_permission_request_without_parking_the_acp_prompt() {
    let action = tool_call("call-1", "write", json!({}));
    let (adapter, session) = adapter_with(vec![vec![
        json!({
            "type": "input.requested",
            "data": {
                "requests": [{
                    "action": action,
                    "display": "confirmation",
                    "kind": "tool-approval",
                    "options": [{ "id": "approve", "label": "Approve" }, { "id": "deny", "label": "Deny" }],
                    "prompt": "Allow write?",
                    "requestId": "request-1",
                }],
                "sequence": 1,
                "stepIndex": 0,
                "turnId": "turn-1",
            },
        }),
        waiting(),
    ]]);
    let started = Arc::new(tokio::sync::Notify::new());
    let request_started = started.clone();
    let (client, _, _) = acp_client(Some(Arc::new(move |_params: JsonValue| {
        let request_started = request_started.clone();
        Box::pin(async move {
            request_started.notify_one();
            futures::future::pending::<Result<JsonValue, RequestError>>().await
        })
    })));
    let session_id = create_session(&adapter).await;
    let prompt = {
        let adapter = adapter.clone();
        let session_id = session_id.clone();
        tokio::spawn(async move {
            adapter
                .prompt(
                    text_prompt(&session_id, "hello"),
                    client,
                    CancelSignal::new(),
                )
                .await
        })
    };
    started.notified().await;

    adapter.cancel(&session_id).await;

    let response = prompt.await.unwrap().unwrap();
    assert_eq!(response.stop_reason, StopReason::Cancelled);
    assert_eq!(session.cancels(), vec![Some("turn-1".to_string())]);
    assert_eq!(session.sends().len(), 1);
}

#[tokio::test]
async fn does_not_dispatch_a_prompt_whose_json_rpc_request_is_already_cancelled() {
    let (adapter, session) = adapter_with(vec![]);
    let session_id = create_session(&adapter).await;
    let signal = CancelSignal::new();
    signal.cancel();

    let error = adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            acp_client(None).0,
            signal,
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ACP_REQUEST_CANCELLED);
    assert!(session.sends().is_empty());
}

#[tokio::test]
async fn retries_cancellation_after_the_first_eve_session_post_is_accepted() {
    let session = FakeClientSession::new(vec![]);
    let send_started = Arc::new(tokio::sync::Notify::new());
    let release_send = Arc::new(tokio::sync::Notify::new());
    {
        let send_started = send_started.clone();
        let release_send = release_send.clone();
        session.replace_send(Box::new(move || {
            let send_started = send_started.clone();
            let release_send = release_send.clone();
            Box::pin(async move {
                send_started.notify_one();
                release_send.notified().await;
                Ok(stream_of(vec![
                    json!({ "type": "turn.cancelled", "data": { "sequence": 1, "turnId": "turn-1" } }),
                    waiting(),
                ]))
            })
        }));
    }
    let adapter = adapter_for(&session, "http://127.0.0.1:2000", Some(cwd()));
    let session_id = create_session(&adapter).await;
    let prompt = {
        let adapter = adapter.clone();
        let session_id = session_id.clone();
        tokio::spawn(async move {
            adapter
                .prompt(
                    text_prompt(&session_id, "hello"),
                    acp_client(None).0,
                    CancelSignal::new(),
                )
                .await
        })
    };
    send_started.notified().await;

    adapter.cancel(&session_id).await;
    assert!(session.cancels().is_empty());
    release_send.notify_one();

    let response = prompt.await.unwrap().unwrap();
    assert_eq!(response.stop_reason, StopReason::Cancelled);
    assert_eq!(session.cancels().len(), 1);
}

#[tokio::test]
async fn requests_cooperative_cancellation_and_waits_for_the_cancelled_boundary() {
    let session = FakeClientSession::new(vec![]);
    let (events, receiver) = channel_turn();
    session.replace_send(Box::new(move || {
        let receiver = receiver.lock().unwrap().take();
        Box::pin(async move { Ok(receiver_stream(receiver.expect("one turn is opened"))) })
    }));
    let adapter = adapter_for(&session, "http://127.0.0.1:2000", Some(cwd()));
    let session_id = create_session(&adapter).await;
    let prompt = {
        let adapter = adapter.clone();
        let session_id = session_id.clone();
        tokio::spawn(async move {
            adapter
                .prompt(
                    text_prompt(&session_id, "hello"),
                    acp_client(None).0,
                    CancelSignal::new(),
                )
                .await
        })
    };
    events
        .send(json!({ "type": "turn.started", "data": { "sequence": 0, "turnId": "turn-1" } }))
        .unwrap();
    // eve's `await turnObserved`: wait until the prompt has seen `turn.started`.
    wait_for_active_turn(&adapter, &session_id).await;

    adapter.cancel(&session_id).await;
    assert_eq!(session.cancels(), vec![Some("turn-1".to_string())]);
    assert!(!prompt.is_finished());
    events
        .send(json!({ "type": "turn.cancelled", "data": { "sequence": 1, "turnId": "turn-1" } }))
        .unwrap();
    events.send(waiting()).unwrap();
    drop(events);

    let response = prompt.await.unwrap().unwrap();
    assert_eq!(response.stop_reason, StopReason::Cancelled);
}

#[tokio::test]
async fn returns_structured_eve_errors_for_http_failures() {
    let session = FakeClientSession::new(vec![]);
    session.replace_send(Box::new(|| {
        Box::pin(async {
            Err(Box::new(ClientError::new(
                401,
                json!({ "error": "Unauthorized" }).to_string(),
                vec![],
            )) as BoxError)
        })
    }));
    let adapter = adapter_for(&session, "https://agent.example.com", None);
    let session_id = create_session(&adapter).await;

    let error = adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            acp_client(None).0,
            CancelSignal::new(),
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ERROR_CODE_EVE);
    assert_eq!(error.data.as_ref().unwrap()["httpStatus"], 401);
}

#[tokio::test]
async fn reports_rejected_actions_as_failed_tool_calls() {
    let (adapter, _session) = adapter_with(vec![vec![
        json!({
            "type": "action.result",
            "data": {
                "result": { "callId": "call-1", "kind": "tool-result", "output": "Denied", "toolName": "write" },
                "sequence": 1,
                "status": "rejected",
                "stepIndex": 0,
                "turnId": "turn-1",
            },
        }),
        waiting(),
    ]]);
    let session_id = create_session(&adapter).await;
    let (client, notifications, _) = acp_client(None);

    adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            client,
            CancelSignal::new(),
        )
        .await
        .unwrap();

    let updates = updates(&notifications);
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0]["status"], "failed");
}

#[tokio::test]
async fn fails_unsupported_authorization_requests_instead_of_ending_successfully() {
    let (adapter, _session) = adapter_with(vec![vec![
        json!({
            "type": "authorization.required",
            "data": { "description": "Sign in", "name": "linear", "sequence": 1, "stepIndex": 0, "turnId": "turn-1" },
        }),
        waiting(),
    ]]);
    let session_id = create_session(&adapter).await;

    let error = adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            acp_client(None).0,
            CancelSignal::new(),
        )
        .await
        .unwrap_err();

    assert!(error.message.contains("cannot be completed"), "{error:?}");
}

#[tokio::test]
async fn rejects_empty_and_unsupported_prompt_content_instead_of_dropping_it() {
    let (adapter, _session) = adapter_with(vec![]);
    let session_id = create_session(&adapter).await;

    let empty = adapter
        .prompt(
            text_prompt(&session_id, ""),
            acp_client(None).0,
            CancelSignal::new(),
        )
        .await
        .unwrap_err();
    assert!(empty.message.contains("non-empty text block"), "{empty:?}");

    let image: PromptRequest = serde_json::from_value(json!({
        "prompt": [{ "type": "image", "data": "a", "mimeType": "image/png" }],
        "sessionId": session_id,
    }))
    .unwrap();
    let unsupported = adapter
        .prompt(image, acp_client(None).0, CancelSignal::new())
        .await
        .unwrap_err();
    assert!(
        unsupported.message.contains("not supported"),
        "{unsupported:?}"
    );
}

#[tokio::test]
async fn resets_owned_eve_sessions_when_an_acp_session_or_connection_closes() {
    let (adapter, session) = adapter_with(vec![vec![waiting()], vec![waiting()]]);
    let first = create_session(&adapter).await;
    adapter
        .prompt(
            text_prompt(&first, "hello"),
            acp_client(None).0,
            CancelSignal::new(),
        )
        .await
        .unwrap();

    adapter.close_session(&first).await.unwrap();
    assert_eq!(session.resets.load(Ordering::SeqCst), 1);
    let closed = adapter
        .prompt(
            text_prompt(&first, "hello"),
            acp_client(None).0,
            CancelSignal::new(),
        )
        .await
        .unwrap_err();
    assert!(closed.message.contains("Unknown or closed"), "{closed:?}");

    let second = create_session(&adapter).await;
    adapter
        .prompt(
            text_prompt(&second, "hello"),
            acp_client(None).0,
            CancelSignal::new(),
        )
        .await
        .unwrap();
    adapter.close().await.unwrap();
    assert_eq!(session.resets.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn keeps_whole_connection_cleanup_best_effort_when_reset_fails() {
    let (adapter, session) = adapter_with(vec![vec![waiting()]]);
    let session_id = create_session(&adapter).await;
    adapter
        .prompt(
            text_prompt(&session_id, "hello"),
            acp_client(None).0,
            CancelSignal::new(),
        )
        .await
        .unwrap();
    session.failing_resets.store(1, Ordering::SeqCst);

    assert!(adapter.close().await.is_ok());
    assert_eq!(session.resets.load(Ordering::SeqCst), 1);
}
