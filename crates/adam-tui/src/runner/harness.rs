//! The fake client, session and renderer eve's `runner.test.ts` builds its runner cases on.
//!
//! eve's tests hand the runner a real `Client`/`ClientSession` whose network methods are
//! `vi.spyOn` stubs (`stubClient()`, `stubSession()`, `sessionYielding(events)`,
//! `sessionYieldingTurns(turns)`, `mockSessionCreation`), and a `fakeRenderer(overrides)` whose
//! members are `vi.fn` spies. adam's runner reaches the session through
//! [`ClientTurnSource`] over an `adam-client` [`Client`], so the fake sits one layer lower:
//! [`FakeEve`] is an in-memory [`HttpTransport`] that answers the eve routes the client calls
//! (session create/send/respond/stream/cancel/clear/compact/reset, `/eve/v1/info`, the dev
//! runtime-artifact routes) from per-session scripts ([`FakeSession`]) and records every call,
//! which is what eve's spies assert on. [`FakeRenderer`] is `fakeRenderer`: every
//! [`AgentTUIRenderer`] member records into one [`Log`], prompts are answered from a script of
//! [`PromptStep`]s, and the members eve's tests override take hooks.
//!
//! Timers: the harness wires tokio's timer into both the client and the runner, so a
//! `#[tokio::test(start_paused = true)]` test gets eve's `vi.useFakeTimers()` — time only moves
//! when every task is idle.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use adam_client::Client;
use adam_client::cancel::CancelSignal;
use adam_client::transport::{
    ByteStream, HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};
use adam_client::types::ClientOptions;
use futures::{Stream, StreamExt};
use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::client_turns::ClientTurnSource;
use crate::runner::{
    AgentTUIAgentHeader, AgentTUIInputQuestion, AgentTUIInputQuestionResponse, AgentTUIRenderer,
    AgentTUISessionOptions, AgentTUIStreamEvent, AgentTUIStreamOutcome, AgentTUIStreamResult,
    AgentTUIToolApprovalRequest, AgentTUIToolApprovalResponse, ConnectionAuthUpdate,
    RendererFuture, ResultTone, RunnerOptions, StartupPhase,
};
use crate::setup_flow::{
    ChannelSetupChoiceOptions, FlowFuture, LineTone, PlannerNavigation, SelectNotice,
    SetupEditableField, SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator,
    SetupFlowInterrupt, SetupFlowRenderer, SetupFlowStatus, SetupSelectRequest, SetupSelectResult,
};
use crate::setup_panel::SetupPanelOption;
use crate::subagent_pump::{SubagentStepUpdate, SubagentToolUpdate, SubagentView};
use crate::target::{DevelopmentTargetBase, DevelopmentTuiTarget};

/// A boxed `'static` future.
pub(crate) type BoxFut<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
/// A boxed stream of wire events.
pub(crate) type EventStream = Pin<Box<dyn Stream<Item = Value> + Send + 'static>>;

/// Boxes `value` as an already-settled future.
pub(crate) fn ready<T: Send + 'static>(value: T) -> BoxFut<T> {
    Box::pin(std::future::ready(value))
}

/// A future that never settles (eve's `new Promise(() => {})`).
pub(crate) fn never<T: Send + 'static>() -> BoxFut<T> {
    Box::pin(std::future::pending())
}

/// Yields to every other task a few times (eve's `settleAsyncWork()`).
pub(crate) async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

/// Waits (yielding) until `condition` holds (eve's `vi.waitFor`). Paused time does not move
/// while this spins, so it cannot mask a timer.
pub(crate) async fn wait_for(mut condition: impl FnMut() -> bool) {
    for _ in 0..100_000 {
        if condition() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the awaited condition never held");
}

// ---- deferreds ---------------------------------------------------------------------------------

/// eve's `createDeferred()`: a value a test resolves later, awaited by any number of readers.
pub(crate) struct Deferred<T> {
    value: Mutex<Option<T>>,
    notify: tokio::sync::Notify,
}

impl<T: Clone + Send + 'static> Deferred<T> {
    /// A pending deferred.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            value: Mutex::new(None),
            notify: tokio::sync::Notify::new(),
        })
    }

    /// Resolves it (first resolution wins, like a promise).
    pub(crate) fn resolve(&self, value: T) {
        let mut slot = self.value.lock();
        if slot.is_none() {
            *slot = Some(value);
            self.notify.notify_waiters();
        }
    }

    /// Whether it has resolved.
    pub(crate) fn is_resolved(&self) -> bool {
        self.value.lock().is_some()
    }

    /// Waits for the resolution.
    pub(crate) fn wait(self: &Arc<Self>) -> BoxFut<T> {
        let this = self.clone();
        Box::pin(async move {
            loop {
                let notified = this.notify.notified();
                if let Some(value) = this.value.lock().clone() {
                    return value;
                }
                notified.await;
            }
        })
    }
}

// ---- wire events -------------------------------------------------------------------------------

/// Completes an eve test literal into a wire event adam's strict protocol types accept: eve's
/// tests often write `{ type: "session.waiting" }` or `{ type: "turn.started", data: {} }` and
/// let TypeScript's structural typing skip the fields the runner never reads.
pub(crate) fn wire(mut event: Value) -> Value {
    let kind = event["type"].as_str().unwrap_or_default().to_string();
    let defaults = match kind.as_str() {
        "session.waiting" => {
            json!({"continuationToken": "session-id", "wait": "next-user-message"})
        }
        "session.failed" => json!({
            "code": "SESSION_FAILED",
            "message": "Session failed.",
            "sessionId": "session_test",
        }),
        "turn.started" | "turn.completed" | "turn.cancelled" => {
            json!({"sequence": 0, "turnId": "turn_0"})
        }
        "step.started" => {
            json!({"modelId": "test-model", "sequence": 0, "stepIndex": 0, "turnId": "turn_0"})
        }
        "step.completed" => {
            json!({"finishReason": "stop", "sequence": 0, "stepIndex": 0, "turnId": "turn_0"})
        }
        "actions.requested"
        | "action.result"
        | "message.appended"
        | "message.completed"
        | "input.requested"
        | "reasoning.appended"
        | "reasoning.completed" => {
            json!({"sequence": 0, "stepIndex": 0, "turnId": "turn_0"})
        }
        "subagent.called" => json!({
            "sequence": 0,
            "sessionId": "session_test",
            "toolName": event["data"]["name"].clone(),
            "turnId": "turn_0",
            "workflowId": "workflow-parent",
        }),
        _ => json!({}),
    };
    if kind == "session.completed" {
        return event;
    }
    let data = event
        .as_object_mut()
        .expect("an event object")
        .entry("data")
        .or_insert_with(|| json!({}));
    if let (Some(data), Some(defaults)) = (data.as_object_mut(), defaults.as_object()) {
        for (key, value) in defaults {
            data.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
    event
}

/// A stream that yields `events` and ends (eve's `messageResponseOf` / `messageStreamResponseOf`).
pub(crate) fn events(events: Vec<Value>) -> EventStream {
    Box::pin(futures::stream::iter(events))
}

/// A stream that yields `events` and then stays open until the request is aborted (eve's
/// `ReadableStream` that closes on the request's `abort` signal).
pub(crate) fn held(events: Vec<Value>) -> EventStream {
    Box::pin(futures::stream::iter(events).chain(futures::stream::pending()))
}

// ---- replies -----------------------------------------------------------------------------------

/// One scripted HTTP answer.
pub(crate) enum Reply {
    /// A JSON body.
    Json(u16, Value),
    /// A text body with headers (e.g. a `302` with a `location`).
    Text(u16, String, Vec<(String, String)>),
    /// An NDJSON event stream, cut off when the request aborts.
    Events(EventStream),
    /// A transport failure (eve's rejected `fetch`, e.g. `socket down`).
    Fail(String),
}

impl Reply {
    /// eve's `new ClientError(status, body)` from a route.
    pub(crate) fn status(status: u16, body: &str) -> Self {
        Self::Text(status, body.to_string(), Vec::new())
    }
}

/// A route handler: answers one request, possibly later.
pub(crate) type Handler = Box<dyn FnMut(&Recorded) -> BoxFut<Reply> + Send>;

/// One request the fake server saw.
#[derive(Clone, Debug)]
pub(crate) struct Recorded {
    /// The method.
    pub method: Method,
    /// The path, without the query.
    pub path: String,
    /// The query string, without the `?`.
    pub query: String,
    /// The JSON body, when there was one.
    pub body: Option<Value>,
    /// The request's abort signal (eve's `init.signal`).
    pub signal: Option<CancelSignal>,
}

impl Recorded {
    /// One query parameter.
    pub(crate) fn param(&self, name: &str) -> Option<String> {
        self.query.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            (key == name).then(|| value.to_string())
        })
    }
}

// ---- sessions ----------------------------------------------------------------------------------

/// What one send or respond streams back.
pub(crate) type TurnFn = Box<dyn FnOnce() -> EventStream + Send>;

enum Turns {
    /// eve's `sessionYielding(events)`: every send and respond yields the same events.
    Repeat(Vec<Value>),
    /// eve's `sessionYieldingTurns(turns)` / per-call `mockImplementationOnce`: one entry per
    /// dispatch, then empty turns.
    Queue(VecDeque<TurnFn>),
}

/// One scripted eve session (eve's spied `ClientSession`).
pub(crate) struct FakeSession {
    /// The session id.
    pub id: String,
    turns: Mutex<Turns>,
    on_post: Mutex<Option<Box<dyn FnMut(&Value) -> Option<BoxFut<Reply>> + Send>>>,
    on_stream: Mutex<Option<Box<dyn FnMut(usize) -> BoxFut<Reply> + Send>>>,
    on_cancel: Mutex<Option<Box<dyn FnMut(&Value) -> BoxFut<Reply> + Send>>>,
    on_reset: Mutex<Option<Box<dyn FnMut() -> BoxFut<Reply> + Send>>>,
    pending: Mutex<VecDeque<(String, EventStream)>>,
    /// Set when a dispatched turn's stream ended without a boundary: eve's `messageResponseOf`
    /// simply ends, so the client's reconnect finds the stream gone.
    cut: Arc<AtomicBool>,
    deliveries: AtomicUsize,
    /// Every `send` body (a message), including the create that opened the session.
    pub sends: Mutex<Vec<Value>>,
    /// Every `respond` body (input responses).
    pub responds: Mutex<Vec<Value>>,
    /// Every `cancel` body.
    pub cancels: Mutex<Vec<Value>>,
    /// `reset` calls.
    pub resets: AtomicUsize,
    /// `clear` calls.
    pub clears: AtomicUsize,
    /// `compact` calls.
    pub compacts: AtomicUsize,
    /// Stream reads that were not a dispatched turn's (eve's `session.stream()` spy).
    pub follows: AtomicUsize,
}

impl FakeSession {
    fn with_turns(id: &str, turns: Turns) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_string(),
            turns: Mutex::new(turns),
            on_post: Mutex::new(None),
            on_stream: Mutex::new(None),
            on_cancel: Mutex::new(None),
            on_reset: Mutex::new(None),
            pending: Mutex::new(VecDeque::new()),
            cut: Arc::default(),
            deliveries: AtomicUsize::new(0),
            sends: Mutex::new(Vec::new()),
            responds: Mutex::new(Vec::new()),
            cancels: Mutex::new(Vec::new()),
            resets: AtomicUsize::new(0),
            clears: AtomicUsize::new(0),
            compacts: AtomicUsize::new(0),
            follows: AtomicUsize::new(0),
        })
    }

    /// eve's `stubSession()`: no turn events of its own.
    pub(crate) fn stub(id: &str) -> Arc<Self> {
        Self::yielding(id, Vec::new())
    }

    /// eve's `sessionYielding(events)`.
    pub(crate) fn yielding(id: &str, events: Vec<Value>) -> Arc<Self> {
        Self::with_turns(id, Turns::Repeat(events.into_iter().map(wire).collect()))
    }

    /// eve's `sessionYieldingTurns(turns)`.
    pub(crate) fn yielding_turns(id: &str, turns: Vec<Vec<Value>>) -> Arc<Self> {
        let queue = turns
            .into_iter()
            .map(|turn| {
                let turn: Vec<Value> = turn.into_iter().map(wire).collect();
                Box::new(move || events(turn)) as TurnFn
            })
            .collect();
        Self::with_turns(id, Turns::Queue(queue))
    }

    /// A session whose dispatches stream the given turn functions, in order.
    pub(crate) fn scripted(id: &str, turns: Vec<TurnFn>) -> Arc<Self> {
        Self::with_turns(id, Turns::Queue(turns.into()))
    }

    /// Intercepts a send/respond POST (eve's `mockRejectedValue` / custom `send`): `Some`
    /// answers the POST itself and no turn is queued.
    pub(crate) fn on_post(
        self: &Arc<Self>,
        handler: impl FnMut(&Value) -> Option<BoxFut<Reply>> + Send + 'static,
    ) -> Arc<Self> {
        *self.on_post.lock() = Some(Box::new(handler));
        self.clone()
    }

    /// Answers reads that are not a dispatched turn's (eve's `session.stream` spy); the
    /// argument counts those reads from 1.
    pub(crate) fn on_stream(
        self: &Arc<Self>,
        handler: impl FnMut(usize) -> BoxFut<Reply> + Send + 'static,
    ) -> Arc<Self> {
        *self.on_stream.lock() = Some(Box::new(handler));
        self.clone()
    }

    /// Answers `cancel` (eve's `session.cancel` spy); default accepts.
    pub(crate) fn on_cancel(
        self: &Arc<Self>,
        handler: impl FnMut(&Value) -> BoxFut<Reply> + Send + 'static,
    ) -> Arc<Self> {
        *self.on_cancel.lock() = Some(Box::new(handler));
        self.clone()
    }

    /// Answers `reset` (eve's `session.reset` spy); default resets.
    pub(crate) fn on_reset(
        self: &Arc<Self>,
        handler: impl FnMut() -> BoxFut<Reply> + Send + 'static,
    ) -> Arc<Self> {
        *self.on_reset.lock() = Some(Box::new(handler));
        self.clone()
    }

    /// The message text of every send (eve's `session.send` first argument).
    pub(crate) fn sent_messages(&self) -> Vec<String> {
        self.sends
            .lock()
            .iter()
            .map(|body| message_text(body).unwrap_or_default())
            .collect()
    }

    fn next_turn(&self) -> EventStream {
        match &mut *self.turns.lock() {
            Turns::Repeat(turn) => events(turn.clone()),
            Turns::Queue(queue) => match queue.pop_front() {
                Some(turn) => turn(),
                None => events(Vec::new()),
            },
        }
    }

    fn dispatch(&self, body: &Value) -> BoxFut<Reply> {
        if body.get("inputResponses").is_some() {
            self.responds.lock().push(body.clone());
        } else {
            self.sends.lock().push(body.clone());
        }
        if let Some(handler) = self.on_post.lock().as_mut()
            && let Some(reply) = handler(body)
        {
            return reply;
        }
        let delivery = format!(
            "{}-delivery-{}",
            self.id,
            self.deliveries.fetch_add(1, Ordering::SeqCst)
        );
        let turn = self.next_turn();
        self.pending.lock().push_back((delivery.clone(), turn));
        ready(Reply::Json(
            202,
            json!({"sessionId": self.id, "deliveryId": delivery}),
        ))
    }

    fn stream(&self) -> BoxFut<Reply> {
        if self.cut.swap(false, Ordering::SeqCst) {
            return ready(Reply::Fail("The event stream closed.".to_string()));
        }
        if let Some((delivery, turn)) = self.pending.lock().pop_front() {
            let cut = self.cut.clone();
            let bounded = Arc::new(AtomicBool::new(false));
            let seen = bounded.clone();
            let turn = turn
                .inspect(move |event| {
                    if matches!(
                        event["type"].as_str(),
                        Some("session.waiting" | "session.completed" | "session.failed")
                    ) {
                        seen.store(true, Ordering::SeqCst);
                    }
                })
                .chain(futures::stream::once(async move {
                    if !bounded.load(Ordering::SeqCst) {
                        cut.store(true, Ordering::SeqCst);
                    }
                    Value::Null
                }))
                .filter(|event| std::future::ready(!event.is_null()));
            return ready(Reply::Events(stamp(
                Box::pin(turn),
                &self.id,
                Some(delivery),
            )));
        }
        let call = self.follows.fetch_add(1, Ordering::SeqCst) + 1;
        let id = self.id.clone();
        match self.on_stream.lock().as_mut() {
            Some(handler) => {
                let reply = handler(call);
                Box::pin(async move {
                    match reply.await {
                        Reply::Events(stream) => Reply::Events(stamp(stream, &id, None)),
                        other => other,
                    }
                })
            }
            // Nothing to follow: hold the read open until the request aborts.
            None => ready(Reply::Events(held(Vec::new()))),
        }
    }
}

/// eve's `stampTestEvent`: gives each unstamped literal a stream envelope.
fn stamp(stream: EventStream, session: &str, delivery: Option<String>) -> EventStream {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let session = session.to_string();
    Box::pin(stream.map(move |event| {
        let mut event = wire(event);
        if event.get("meta").is_none() {
            let index = NEXT.fetch_add(1, Ordering::SeqCst);
            let mut meta =
                json!({"at": "2026-01-01T00:00:00.000Z", "id": format!("{session}-evt-{index}")});
            if let Some(delivery) = &delivery {
                meta["deliveryIds"] = json!([delivery]);
            }
            event["meta"] = meta;
        }
        event
    }))
}

fn message_text(body: &Value) -> Option<String> {
    let message = body.get("message")?;
    if let Some(text) = message.as_str() {
        return Some(text.to_string());
    }
    // `UserContent` parts: join the text parts.
    message.as_array().map(|parts| {
        parts
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("")
    })
}

// ---- the server --------------------------------------------------------------------------------

/// The in-memory eve server (eve's spied `Client`).
#[derive(Default)]
pub(crate) struct FakeEve {
    sessions: Mutex<HashMap<String, Arc<FakeSession>>>,
    /// Sessions handed out by `sessions.create`, in order (eve's `mockSessionCreation`).
    created: Mutex<VecDeque<Arc<FakeSession>>>,
    /// `sessions.create` calls.
    pub creates: AtomicUsize,
    info: Mutex<VecDeque<Handler>>,
    info_default: Mutex<Option<Handler>>,
    /// `client.info` calls.
    pub info_calls: AtomicUsize,
    runtime: Mutex<Option<Handler>>,
    /// Every request, in order.
    pub requests: Mutex<Vec<Recorded>>,
}

impl FakeEve {
    /// eve's `stubClient()`.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Makes `session` addressable (eve's `client.sessions.attach`).
    pub(crate) fn attach(self: &Arc<Self>, session: &Arc<FakeSession>) -> Arc<FakeSession> {
        self.sessions
            .lock()
            .insert(session.id.clone(), session.clone());
        session.clone()
    }

    /// Queues `session` as the next `sessions.create` result (eve's `mockSessionCreation`).
    pub(crate) fn creates_session(self: &Arc<Self>, session: &Arc<FakeSession>) {
        self.attach(session);
        self.created.lock().push_back(session.clone());
    }

    /// Answers the next `client.info` call (eve's `mockResolvedValueOnce` /
    /// `mockRejectedValueOnce`).
    pub(crate) fn info_once(
        self: &Arc<Self>,
        handler: impl FnMut(&Recorded) -> BoxFut<Reply> + Send + 'static,
    ) {
        self.info.lock().push_back(Box::new(handler));
    }

    /// Answers every `client.info` call without a queued answer (eve's `mockResolvedValue`).
    pub(crate) fn info_always(
        self: &Arc<Self>,
        handler: impl FnMut(&Recorded) -> BoxFut<Reply> + Send + 'static,
    ) {
        *self.info_default.lock() = Some(Box::new(handler));
    }

    /// Answers the dev runtime-artifact routes (eve's stubbed global `fetch`).
    pub(crate) fn runtime_artifacts(
        self: &Arc<Self>,
        handler: impl FnMut(&Recorded) -> BoxFut<Reply> + Send + 'static,
    ) {
        *self.runtime.lock() = Some(Box::new(handler));
    }

    /// Every request to `path`.
    pub(crate) fn requests_to(&self, path: &str) -> Vec<Recorded> {
        self.requests
            .lock()
            .iter()
            .filter(|request| request.path == path)
            .cloned()
            .collect()
    }

    /// A client bound to `host` over this server (tokio timers).
    pub(crate) fn client(self: &Arc<Self>, host: &str) -> Client {
        Client::with_transport(
            ClientOptions::new(host),
            Arc::new(FakeTransport(self.clone())),
            Arc::new(adam_client::clock::TokioSleeper),
        )
    }

    /// The runner's session source over this server, attached to `session` when given (eve's
    /// `session` option).
    pub(crate) fn source(
        self: &Arc<Self>,
        session: Option<&Arc<FakeSession>>,
        local_hints: bool,
    ) -> Arc<ClientTurnSource> {
        let source = ClientTurnSource::new(
            self.client(HOST),
            Arc::new(crate::env::TokioSleeper),
            local_hints,
        );
        if let Some(session) = session {
            self.attach(session);
            source.resume(&session.id).expect("attach");
        }
        Arc::new(source)
    }

    fn route(&self, request: &Recorded) -> BoxFut<Reply> {
        let path = request.path.as_str();
        if path == "/eve/v1/info" {
            self.info_calls.fetch_add(1, Ordering::SeqCst);
            let queued = self.info.lock().pop_front();
            return match queued {
                Some(mut handler) => handler(request),
                None => match self.info_default.lock().as_mut() {
                    Some(handler) => handler(request),
                    None => ready(Reply::status(404, "not found")),
                },
            };
        }
        if path == "/eve/v1/health" {
            return ready(Reply::Json(
                200,
                json!({"ok": true, "status": "ready", "workflowId": "wf"}),
            ));
        }
        if path.starts_with("/eve/v1/dev/runtime-artifacts") {
            return match self.runtime.lock().as_mut() {
                Some(handler) => handler(request),
                None => ready(Reply::status(404, "not found")),
            };
        }
        let Some(rest) = path.strip_prefix("/eve/v1/session") else {
            return ready(Reply::status(404, "not found"));
        };
        let segments: Vec<&str> = rest.split('/').filter(|part| !part.is_empty()).collect();
        let body = request.body.clone().unwrap_or(Value::Null);
        match segments.as_slice() {
            [] => {
                self.creates.fetch_add(1, Ordering::SeqCst);
                let Some(session) = self.created.lock().pop_front() else {
                    return ready(Reply::status(500, "no session to create"));
                };
                session.dispatch(&body)
            }
            [id, rest @ ..] => {
                let Some(session) = self.sessions.lock().get(*id).cloned() else {
                    return ready(Reply::status(404, "unknown session"));
                };
                match rest {
                    [] => session.dispatch(&body),
                    ["stream"] => session.stream(),
                    ["cancel"] => {
                        session.cancels.lock().push(body.clone());
                        match session.on_cancel.lock().as_mut() {
                            Some(handler) => handler(&body),
                            None => ready(Reply::Json(
                                200,
                                json!({"ok": true, "status": "accepted", "sessionId": id}),
                            )),
                        }
                    }
                    ["clear"] => {
                        session.clears.fetch_add(1, Ordering::SeqCst);
                        ready(Reply::Json(
                            200,
                            json!({"ok": true, "status": "accepted", "sessionId": id}),
                        ))
                    }
                    ["compact"] => {
                        session.compacts.fetch_add(1, Ordering::SeqCst);
                        ready(Reply::Json(
                            200,
                            json!({"ok": true, "status": "accepted", "sessionId": id}),
                        ))
                    }
                    ["reset"] => {
                        session.resets.fetch_add(1, Ordering::SeqCst);
                        match session.on_reset.lock().as_mut() {
                            Some(handler) => handler(),
                            None => ready(Reply::Json(
                                200,
                                json!({"ok": true, "status": "reset", "previousSessionId": id}),
                            )),
                        }
                    }
                    _ => ready(Reply::status(404, "not found")),
                }
            }
        }
    }
}

/// The host every harness client talks to (eve's `stubClient()` host).
pub(crate) const HOST: &str = "http://localhost:3000";

struct FakeTransport(Arc<FakeEve>);

#[async_trait::async_trait]
impl HttpTransport for FakeTransport {
    async fn send(&self, request: TransportRequest) -> Result<TransportResponse, TransportError> {
        let (path, query) = {
            let without_host = request
                .url
                .split_once("://")
                .and_then(|(_, rest)| rest.find('/').map(|index| rest[index..].to_string()))
                .unwrap_or_else(|| request.url.clone());
            match without_host.split_once('?') {
                Some((path, query)) => (path.to_string(), query.to_string()),
                None => (without_host, String::new()),
            }
        };
        let recorded = Recorded {
            method: request.method,
            path,
            query,
            body: request
                .body
                .as_ref()
                .and_then(|body| serde_json::from_slice(body).ok()),
            signal: request.signal.clone(),
        };
        self.0.requests.lock().push(recorded.clone());
        let signal = request.signal.clone().unwrap_or_default();
        if signal.is_cancelled() {
            return Err(TransportError::Aborted);
        }
        let reply = self.0.route(&recorded);
        let reply = tokio::select! {
            reply = reply => reply,
            () = signal.cancelled() => return Err(TransportError::Aborted),
        };
        let (status, headers, body): (u16, Vec<(String, String)>, ByteStream) = match reply {
            Reply::Json(status, value) => (
                status,
                vec![("content-type".into(), "application/json".into())],
                Box::pin(futures::stream::once(async move {
                    Ok(bytes::Bytes::from(value.to_string()))
                })),
            ),
            Reply::Text(status, text, headers) => (
                status,
                headers,
                Box::pin(futures::stream::once(async move {
                    Ok(bytes::Bytes::from(text))
                })),
            ),
            Reply::Events(stream) => (
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                Box::pin(
                    stream
                        .map(|event| Ok(bytes::Bytes::from(format!("{event}\n"))))
                        .take_until(async move { signal.cancelled().await }),
                ),
            ),
            Reply::Fail(message) => return Err(TransportError::Other(message)),
        };
        Ok(TransportResponse {
            status,
            headers,
            body,
        })
    }
}

// ---- agent info ------------------------------------------------------------------------------

/// eve's `createTestAgentInfoResult({ name, modelId, appRoot, agentRoot })`, as wire JSON.
pub(crate) fn agent_info(name: &str, model: Value) -> Value {
    let owner = json!({"kind": "application"});
    json!({
        "agent": {
            "agentRoot": "/tmp/weather-agent/agent",
            "appRoot": "/tmp/weather-agent",
            "config": {
                "binding": {
                    "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/weather-agent/agent/agent.ts"},
                    "logicalPath": "agent.ts",
                    "owner": owner,
                },
                "logicalPath": "agent.ts",
                "owner": owner,
                "sourceId": "agent.ts",
                "sourceKind": "module",
            },
            "model": model,
            "name": name,
            "nodeId": "__root__",
        },
        "capabilities": {"devRoutes": true},
        "channels": {"routes": [], "shadowed": []},
        "composition": {"disabled": [], "shadowed": []},
        "connections": [],
        "diagnostics": {"discoveryErrors": 0, "discoveryWarnings": 0},
        "hooks": [],
        "instructions": {"dynamic": [], "static": []},
        "kernelEffects": [],
        "kind": "eve-agent-info",
        "memories": [],
        "mode": "development",
        "remoteAgents": {"entries": [], "total": 0},
        "sandbox": {
            "binding": {
                "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/weather-agent/agent/sandbox.ts"},
                "logicalPath": "sandbox.ts",
                "owner": owner,
            },
            "hasBootstrap": false,
            "hasOnSession": false,
            "logicalPath": "sandbox.ts",
            "owner": owner,
            "sourceId": "sandbox.ts",
            "sourceKind": "module",
        },
        "schedules": [],
        "skills": {"dynamic": [], "static": []},
        "subagents": {"local": [], "total": 0},
        "tools": {"dynamic": [], "static": []},
        "version": 4,
        "workspace": {"resourceRoot": null, "rootEntries": []},
    })
}

/// eve's `AGENT_INFO`: `Weather Agent` on `gpt-5` through the gateway.
pub(crate) fn weather_info() -> Value {
    agent_info(
        "Weather Agent",
        json!({"id": "gpt-5", "routing": {"kind": "gateway", "target": "openai"}}),
    )
}

/// The same inspection with its model replaced.
pub(crate) fn weather_info_with_model(model: Value) -> Value {
    agent_info("Weather Agent", model)
}

/// A `client.info` answer.
pub(crate) fn info_reply(info: Value) -> BoxFut<Reply> {
    ready(Reply::Json(200, info))
}

// ---- the renderer ----------------------------------------------------------------------------

/// What every [`FakeRenderer`] member recorded.
#[derive(Default)]
pub(crate) struct Log {
    /// Every call, in order (`name` or `name(arg)`), for order-sensitive assertions.
    pub calls: Vec<String>,
    /// The options of every `read_prompt` call.
    pub prompt_reads: Vec<AgentTUISessionOptions>,
    /// Events every `render_stream` consumed, across turns.
    pub stream_events: Vec<AgentTUIStreamEvent>,
    /// The options of every `render_stream` call.
    pub streams: Vec<AgentTUISessionOptions>,
    /// Events every `render_idle_stream` consumed.
    pub idle_events: Vec<AgentTUIStreamEvent>,
    /// `render_idle_stream` calls.
    pub idle_streams: usize,
    /// `render_notice`.
    pub notices: Vec<String>,
    /// `render_command_result`.
    pub results: Vec<(String, ResultTone)>,
    /// `render_command_invocation`.
    pub invocations: Vec<String>,
    /// `render_agent_header`.
    pub headers: Vec<AgentTUIAgentHeader>,
    /// `render_setup_warning`.
    pub warnings: Vec<String>,
    /// `clear_setup_warning`.
    pub warning_clears: usize,
    /// `set_startup_phase`.
    pub phases: Vec<Option<StartupPhase>>,
    /// `set_vercel_status`.
    pub vercel: Vec<crate::vercel_status::VercelStatusSnapshot>,
    /// `set_remote_connection_status`, by state name.
    pub remote: Vec<String>,
    /// `set_session_id`.
    pub session_ids: Vec<String>,
    /// `read_tool_approval` requests.
    pub approvals: Vec<AgentTUIToolApprovalRequest>,
    /// `read_input_question` questions.
    pub questions: Vec<AgentTUIInputQuestion>,
    /// `upsert_connection_auth`, as `(name, state)`.
    pub auth_updates: Vec<(String, String)>,
    /// `set_connection_auth_pending_count`.
    pub pending_counts: Vec<usize>,
    /// `set_log_display_mode`.
    pub log_modes: Vec<crate::log_display_mode::LogDisplayMode>,
    /// `suspend_prompt_for_input`.
    pub suspends: usize,
    /// `request_interrupt`.
    pub interrupts: usize,
    /// `flush_delayed_dev_build_errors`.
    pub flushes: usize,
    /// `render_session_boundary`.
    pub boundaries: usize,
    /// `reset`.
    pub resets: usize,
    /// `shutdown`.
    pub shutdowns: usize,
    /// Subagent view calls.
    pub subagent: Vec<String>,
}

/// One scripted `read_prompt` answer.
pub(crate) enum PromptStep {
    /// Resolves with the text.
    Submit(String),
    /// Resolves `undefined`.
    Close,
    /// Resolves when the future does (eve's `prompt.promise`); an interrupt resolves it
    /// `undefined` first when the renderer interrupts prompts.
    Await(BoxFut<Option<String>>),
}

/// eve's `fakeRenderer(overrides)`.
pub(crate) struct FakeRenderer {
    /// The shared record.
    pub log: Arc<Mutex<Log>>,
    prompts: Mutex<VecDeque<PromptStep>>,
    interrupt: tokio::sync::Notify,
    interrupted: AtomicBool,
    /// `suspend_prompt_for_input` / `request_interrupt` reject the open prompt (eve's
    /// `prompt.reject(interruptedError())`).
    pub interrupt_prompts: AtomicBool,
    queued: Mutex<VecDeque<String>>,
    /// Whether `take_queued_prompt` is implemented; eve's fake omits it by default.
    pub takes_queued: AtomicBool,
    idle: AtomicBool,
    log_mode: Mutex<Option<crate::log_display_mode::LogDisplayMode>>,
    approval: Mutex<Box<dyn FnMut(&AgentTUIToolApprovalRequest) -> bool + Send>>,
    question: Mutex<
        Box<dyn FnMut(&AgentTUIInputQuestion) -> Option<AgentTUIInputQuestionResponse> + Send>,
    >,
    #[allow(clippy::type_complexity)]
    stream_hook:
        Mutex<Option<Box<dyn FnMut(AgentTUIStreamResult) -> BoxFut<AgentTUIStreamOutcome> + Send>>>,
    #[allow(clippy::type_complexity)]
    idle_hook: Mutex<Option<Box<dyn FnMut(&[AgentTUIStreamEvent]) + Send>>>,
    setup: std::sync::OnceLock<Arc<FakeSetupFlow>>,
    view: std::sync::OnceLock<Arc<RecordingView>>,
    traces: std::sync::OnceLock<Arc<FakeTraceViewer>>,
}

impl FakeRenderer {
    /// A renderer whose prompts answer `steps` in order, then close.
    pub(crate) fn new(steps: Vec<PromptStep>) -> Arc<Self> {
        Arc::new(Self {
            log: Arc::default(),
            prompts: Mutex::new(steps.into()),
            interrupt: tokio::sync::Notify::new(),
            interrupted: AtomicBool::new(false),
            interrupt_prompts: AtomicBool::new(false),
            queued: Mutex::new(VecDeque::new()),
            takes_queued: AtomicBool::new(false),
            idle: AtomicBool::new(false),
            log_mode: Mutex::new(None),
            approval: Mutex::new(Box::new(|_| true)),
            question: Mutex::new(Box::new(|_| None)),
            stream_hook: Mutex::new(None),
            idle_hook: Mutex::new(None),
            setup: std::sync::OnceLock::new(),
            view: std::sync::OnceLock::new(),
            traces: std::sync::OnceLock::new(),
        })
    }

    /// Prompts submitting `texts` in order, then closing.
    pub(crate) fn submitting(texts: &[&str]) -> Arc<Self> {
        Self::new(
            texts
                .iter()
                .map(|text| PromptStep::Submit((*text).to_string()))
                .collect(),
        )
    }

    /// Makes suspensions and interrupts reject the open prompt.
    pub(crate) fn interrupting(self: Arc<Self>) -> Arc<Self> {
        self.interrupt_prompts.store(true, Ordering::SeqCst);
        self
    }

    /// Implements `render_idle_stream` (eve's optional member).
    pub(crate) fn with_idle(self: Arc<Self>) -> Arc<Self> {
        self.idle.store(true, Ordering::SeqCst);
        self
    }

    /// Runs `hook` with each idle turn's events once rendered.
    pub(crate) fn on_idle(
        self: Arc<Self>,
        hook: impl FnMut(&[AgentTUIStreamEvent]) + Send + 'static,
    ) -> Arc<Self> {
        *self.idle_hook.lock() = Some(Box::new(hook));
        self.with_idle()
    }

    /// Replaces `render_stream`.
    pub(crate) fn on_stream(
        self: Arc<Self>,
        hook: impl FnMut(AgentTUIStreamResult) -> BoxFut<AgentTUIStreamOutcome> + Send + 'static,
    ) -> Arc<Self> {
        *self.stream_hook.lock() = Some(Box::new(hook));
        self
    }

    /// Answers tool approvals.
    pub(crate) fn approving(
        self: Arc<Self>,
        answer: impl FnMut(&AgentTUIToolApprovalRequest) -> bool + Send + 'static,
    ) -> Arc<Self> {
        *self.approval.lock() = Box::new(answer);
        self
    }

    /// Answers questions.
    pub(crate) fn answering(
        self: Arc<Self>,
        answer: impl FnMut(&AgentTUIInputQuestion) -> Option<AgentTUIInputQuestionResponse>
        + Send
        + 'static,
    ) -> Arc<Self> {
        *self.question.lock() = Box::new(answer);
        self
    }

    /// Queues mid-turn prompts for `take_queued_prompt`.
    pub(crate) fn queueing(self: Arc<Self>, prompts: &[&str]) -> Arc<Self> {
        self.takes_queued.store(true, Ordering::SeqCst);
        self.queued
            .lock()
            .extend(prompts.iter().map(|prompt| (*prompt).to_string()));
        self
    }

    /// Supports `/loglevel` in `mode`.
    pub(crate) fn with_log_mode(
        self: Arc<Self>,
        mode: crate::log_display_mode::LogDisplayMode,
    ) -> Arc<Self> {
        *self.log_mode.lock() = Some(mode);
        self
    }

    /// Adds a setup-flow panel.
    pub(crate) fn with_setup(self: Arc<Self>, setup: Arc<FakeSetupFlow>) -> Arc<Self> {
        assert!(self.setup.set(setup).is_ok(), "one setup panel");
        self
    }

    /// Adds a subagent view.
    pub(crate) fn with_view(self: Arc<Self>, view: Arc<RecordingView>) -> Arc<Self> {
        assert!(self.view.set(view).is_ok(), "one subagent view");
        self
    }

    /// Adds a trace viewer.
    pub(crate) fn with_traces(self: Arc<Self>, viewer: Arc<FakeTraceViewer>) -> Arc<Self> {
        assert!(self.traces.set(viewer).is_ok(), "one trace viewer");
        self
    }

    fn record(&self, call: impl Into<String>) {
        self.log.lock().calls.push(call.into());
    }

    fn interrupt_prompt(&self) {
        if self.interrupt_prompts.load(Ordering::SeqCst) {
            self.interrupted.store(true, Ordering::SeqCst);
            self.interrupt.notify_waiters();
        }
    }
}

impl AgentTUIRenderer for FakeRenderer {
    fn render_agent_header(&self, header: AgentTUIAgentHeader) {
        self.record("render_agent_header");
        self.log.lock().headers.push(header);
    }

    fn set_startup_phase(&self, phase: Option<StartupPhase>) {
        self.log.lock().phases.push(phase);
    }

    fn render_notice(&self, text: &str) {
        self.record(format!("notice({text})"));
        self.log.lock().notices.push(text.to_string());
    }

    fn render_session_boundary(&self) {
        self.record("boundary");
        self.log.lock().boundaries += 1;
    }

    fn render_setup_warning(&self, text: &str) {
        self.log.lock().warnings.push(text.to_string());
    }

    fn clear_setup_warning(&self) {
        self.log.lock().warning_clears += 1;
    }

    fn render_command_invocation(&self, text: &str, _failed: bool) {
        self.log.lock().invocations.push(text.to_string());
    }

    fn render_command_result(&self, text: &str, tone: ResultTone) {
        self.record(format!("result({text})"));
        self.log.lock().results.push((text.to_string(), tone));
    }

    fn setup_flow(&self) -> Option<&dyn SetupFlowRenderer> {
        self.setup
            .get()
            .map(|setup| setup.as_ref() as &dyn SetupFlowRenderer)
    }

    fn setup_flow_handle(&self) -> Option<Arc<dyn SetupFlowRenderer>> {
        self.setup
            .get()
            .map(|setup| setup.clone() as Arc<dyn SetupFlowRenderer>)
    }

    fn subagents(&self) -> Option<&dyn SubagentView> {
        self.view
            .get()
            .map(|view| view.as_ref() as &dyn SubagentView)
    }

    fn subagent_view(&self) -> Option<Arc<dyn SubagentView>> {
        self.view
            .get()
            .map(|view| view.clone() as Arc<dyn SubagentView>)
    }

    fn trace_viewer(
        &self,
    ) -> Option<&dyn crate::traces::trace_viewer_session::TraceViewerRenderer> {
        self.traces.get().map(|viewer| {
            viewer.as_ref() as &dyn crate::traces::trace_viewer_session::TraceViewerRenderer
        })
    }

    fn read_prompt<'a>(
        &'a self,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<String>> {
        self.record("read_prompt");
        self.log.lock().prompt_reads.push(options);
        let step = self.prompts.lock().pop_front();
        Box::pin(async move {
            match step {
                None | Some(PromptStep::Close) => None,
                Some(PromptStep::Submit(text)) => Some(text),
                Some(PromptStep::Await(future)) => {
                    self.interrupted.store(false, Ordering::SeqCst);
                    let interrupted = async {
                        loop {
                            let notified = self.interrupt.notified();
                            if self.interrupted.swap(false, Ordering::SeqCst) {
                                return;
                            }
                            notified.await;
                        }
                    };
                    tokio::select! {
                        result = future => result,
                        () = interrupted => None,
                    }
                }
            }
        })
    }

    fn take_queued_prompt(&self) -> Option<String> {
        if !self.takes_queued.load(Ordering::SeqCst) {
            return None;
        }
        self.record("take_queued_prompt");
        self.queued.lock().pop_front()
    }

    fn set_session_id(&self, session_id: &str) {
        self.log.lock().session_ids.push(session_id.to_string());
    }

    fn read_tool_approval<'a>(
        &'a self,
        request: AgentTUIToolApprovalRequest,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIToolApprovalResponse> {
        self.record(format!("approval({})", request.approval_id));
        let approved = (self.approval.lock())(&request);
        self.log.lock().approvals.push(request);
        Box::pin(std::future::ready(AgentTUIToolApprovalResponse {
            approved,
            reason: None,
        }))
    }

    fn read_input_question<'a>(
        &'a self,
        question: AgentTUIInputQuestion,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, Option<AgentTUIInputQuestionResponse>> {
        let answer = (self.question.lock())(&question);
        self.log.lock().questions.push(question);
        Box::pin(std::future::ready(answer))
    }

    fn render_stream<'a>(
        &'a self,
        events: Vec<AgentTUIStreamEvent>,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        self.log.lock().stream_events.extend(events);
        Box::pin(std::future::ready(()))
    }

    fn render_stream_result<'a>(
        &'a self,
        result: AgentTUIStreamResult,
        options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, AgentTUIStreamOutcome> {
        self.record("render_stream");
        self.log.lock().streams.push(options);
        if let Some(hook) = self.stream_hook.lock().as_mut() {
            return hook(result);
        }
        let log = self.log.clone();
        let mut events = result.events;
        Box::pin(async move {
            while let Some(event) = events.next().await {
                log.lock().stream_events.push(event);
            }
            AgentTUIStreamOutcome::Completed
        })
    }

    fn renders_idle_streams(&self) -> bool {
        self.idle.load(Ordering::SeqCst)
    }

    fn render_idle_stream<'a>(
        &'a self,
        result: AgentTUIStreamResult,
        _options: AgentTUISessionOptions,
    ) -> RendererFuture<'a, ()> {
        self.log.lock().idle_streams += 1;
        Box::pin(async move {
            let mut events = result.events;
            let mut turn = Vec::new();
            while let Some(event) = events.next().await {
                self.log.lock().idle_events.push(event.clone());
                turn.push(event);
            }
            if let Some(hook) = self.idle_hook.lock().as_mut() {
                hook(&turn);
            }
        })
    }

    fn upsert_connection_auth(&self, update: ConnectionAuthUpdate) {
        self.log
            .lock()
            .auth_updates
            .push((update.name, update.state.to_string()));
    }

    fn set_connection_auth_pending_count(&self, count: usize) {
        self.log.lock().pending_counts.push(count);
    }

    fn log_display_mode(&self) -> Option<crate::log_display_mode::LogDisplayMode> {
        *self.log_mode.lock()
    }

    fn set_log_display_mode(&self, mode: crate::log_display_mode::LogDisplayMode) {
        self.log.lock().log_modes.push(mode);
    }

    fn flush_delayed_dev_build_errors(&self) {
        self.record("flush");
        self.log.lock().flushes += 1;
    }

    fn set_vercel_status(&self, status: crate::vercel_status::VercelStatusSnapshot) {
        self.log.lock().vercel.push(status);
    }

    fn set_remote_connection_status(
        &self,
        status: crate::remote_connection_types::RemoteConnectionSnapshot,
    ) {
        let state = remote_state_name(&status.connection);
        self.log.lock().remote.push(state.to_string());
    }

    fn reset(&self) {
        self.record("reset");
        self.log.lock().resets += 1;
    }

    fn shutdown(&self) {
        self.record("shutdown");
        self.log.lock().shutdowns += 1;
    }

    fn suspend_prompt_for_input(&self) {
        self.record("suspend");
        self.log.lock().suspends += 1;
        self.interrupt_prompt();
    }

    fn request_interrupt(&self) {
        self.log.lock().interrupts += 1;
        self.interrupt_prompt();
    }
}

/// eve's `RemoteConnectionState["state"]` spelling.
pub(crate) fn remote_state_name(
    state: &crate::remote_connection_types::RemoteConnectionState,
) -> &'static str {
    use crate::remote_connection_types::RemoteConnectionState as State;
    match state {
        State::Checking => "checking",
        State::Ready { .. } => "ready",
        State::AuthRequired { .. } => "auth-required",
        State::Authenticating { .. } => "authenticating",
        State::AuthFailed { .. } => "auth-failed",
        State::Unavailable { .. } => "unavailable",
    }
}

/// eve's `subagents: { begin: vi.fn(), ... }` view.
#[derive(Default)]
pub(crate) struct RecordingView {
    /// The shared record, when the view writes into a renderer's log.
    pub calls: Mutex<Vec<String>>,
}

impl SubagentView for RecordingView {
    fn begin(&self, call_id: &str, name: &str) {
        self.calls.lock().push(format!("begin {call_id} {name}"));
    }
    fn background(&self, call_id: &str) {
        self.calls.lock().push(format!("background {call_id}"));
    }
    fn upsert_step(&self, update: SubagentStepUpdate) {
        self.calls.lock().push(format!("step {}", update.call_id));
    }
    fn upsert_tool(&self, update: SubagentToolUpdate) {
        self.calls.lock().push(format!("tool {}", update.call_id));
    }
    fn remove_tool(&self, call_id: &str, child_call_id: &str) {
        self.calls
            .lock()
            .push(format!("remove {call_id} {child_call_id}"));
    }
    fn complete(&self, call_id: &str, authoritative: bool) {
        self.calls
            .lock()
            .push(format!("complete {call_id} authoritative={authoritative}"));
    }
    fn mark_child_tool_call_id(&self, call_id: &str) {
        self.calls.lock().push(format!("mark {call_id}"));
    }
}

/// eve's `traceViewer: { open }`.
#[derive(Default)]
pub(crate) struct FakeTraceViewer {
    /// Every `open`, as `(session id, reference)`.
    pub opens: Mutex<Vec<(Option<String>, Option<String>)>>,
}

impl crate::traces::trace_viewer_session::TraceViewerRenderer for FakeTraceViewer {
    fn open(
        &self,
        _store: crate::trace_store::SharedTraceStore,
        options: crate::traces::trace_viewer_session::TraceViewerOpenOptions,
    ) -> crate::trace_store::TraceFuture<'_, ()> {
        self.opens
            .lock()
            .push((options.session_id, options.reference));
        Box::pin(std::future::ready(()))
    }
}

/// eve's `createFakeSetupFlowRenderer()` / `idleSetupFlow()`: every question dismisses, and the
/// idle interrupt trap never fires unless a test arms it.
#[derive(Default)]
pub(crate) struct FakeSetupFlow {
    /// Calls, in order.
    pub calls: Mutex<Vec<String>>,
    /// `begin` calls.
    pub begins: AtomicUsize,
    /// `end` calls, with their `preserve_diagnostics`.
    pub ends: Mutex<Vec<bool>>,
    /// Checked when `end` runs (eve's `end: () => expect(...)`).
    #[allow(clippy::type_complexity)]
    pub on_end: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    /// Answers `wait_for_interrupt`; `None` never fires.
    #[allow(clippy::type_complexity)]
    pub interrupt: Mutex<Option<Box<dyn FnMut() -> BoxFut<SetupFlowInterrupt> + Send>>>,
    /// Trap disposals (the interrupt future dropped).
    pub disposals: Arc<AtomicUsize>,
}

impl FakeSetupFlow {
    /// A panel whose questions all dismiss.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

/// Counts a dropped interrupt trap (eve's `dispose`).
struct DisposeOnDrop(Arc<AtomicUsize>);

impl Drop for DisposeOnDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl SetupFlowRenderer for FakeSetupFlow {
    fn begin(&self, title: &str, _indicator: SetupFlowIndicator) {
        self.begins.fetch_add(1, Ordering::SeqCst);
        self.calls.lock().push(format!("begin({title})"));
    }
    fn set_navigation(&self, _navigation: Option<PlannerNavigation>) {}
    fn end(&self, preserve_diagnostics: bool) {
        if let Some(check) = self.on_end.lock().as_ref() {
            check();
        }
        self.ends.lock().push(preserve_diagnostics);
        self.calls.lock().push("end".to_string());
    }
    fn read_select<'a>(
        &'a self,
        _request: SetupSelectRequest,
    ) -> FlowFuture<'a, SetupSelectResult> {
        self.calls.lock().push("read_select".to_string());
        Box::pin(std::future::ready(SetupSelectResult::Cancelled))
    }
    fn read_editable_select<'a>(
        &'a self,
        _message: String,
        _options: Vec<SetupPanelOption>,
        _initial_value: Option<String>,
        _editable: SetupEditableField,
    ) -> FlowFuture<'a, Option<SetupEditableSelectResult>> {
        Box::pin(std::future::ready(None))
    }
    fn read_provider_picker<'a>(
        &'a self,
        _request: crate::provider_picker::ProviderPickerRequest,
    ) -> FlowFuture<'a, Option<crate::provider_picker::ProviderPickerChoice>> {
        Box::pin(std::future::ready(None))
    }
    fn read_model_picker<'a>(
        &'a self,
        _request: crate::model_picker::ModelSettingsRequest,
    ) -> FlowFuture<'a, Option<crate::model_picker::ModelSettingsResult>> {
        Box::pin(std::future::ready(None))
    }
    fn read_text<'a>(
        &'a self,
        _message: String,
        _placeholder: Option<String>,
        _default_value: Option<String>,
        _mask: bool,
        _notices: Vec<SelectNotice>,
    ) -> FlowFuture<'a, Option<String>> {
        Box::pin(std::future::ready(None))
    }
    fn read_acknowledge<'a>(&'a self, _message: String, _lines: Vec<String>) -> FlowFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
    fn read_choice<'a>(
        &'a self,
        _options: ChannelSetupChoiceOptions,
    ) -> FlowFuture<'a, Option<String>> {
        Box::pin(std::future::ready(None))
    }
    fn set_status(&self, status: Option<SetupFlowStatus>) {
        self.calls.lock().push(format!("status({status:?})"));
    }
    fn render_line(&self, _text: &str, _tone: LineTone) {}
    fn replace_content(&self, _content: Option<SetupFlowContent>) {}
    fn render_output(&self, _text: &str) {}
    fn wait_for_interrupt(&self, _interruptible: bool) -> FlowFuture<'_, SetupFlowInterrupt> {
        let fires = self.interrupt.lock().as_mut().map(|fire| fire());
        let guard = DisposeOnDrop(self.disposals.clone());
        Box::pin(async move {
            let _guard = guard;
            match fires {
                Some(fire) => fire.await,
                None => std::future::pending().await,
            }
        })
    }
}

// ---- runner options --------------------------------------------------------------------------

/// A mutable environment (eve's `vi.stubEnv`).
#[derive(Default)]
pub(crate) struct StubEnv(Mutex<HashMap<String, String>>);

impl StubEnv {
    /// Sets `key`.
    pub(crate) fn set(&self, key: &str, value: &str) {
        self.0.lock().insert(key.to_string(), value.to_string());
    }
}

impl crate::env::EnvReader for StubEnv {
    fn var(&self, key: &str) -> Option<String> {
        self.0.lock().get(key).cloned()
    }
}

/// The ambient bundle every harness run uses: tokio's timer (so paused time is eve's fake
/// timers), a fixed clock and a stubbed environment.
pub(crate) fn ambient(env: Arc<StubEnv>) -> crate::env::Ambient {
    crate::env::Ambient {
        clock: Arc::new(crate::env::FixedClock::new(0)),
        sleeper: Arc::new(crate::env::TokioSleeper),
        env,
    }
}

/// eve's `new EveTUIRunner({ session, renderer, name: "Weather Agent" })`: no `serverUrl`, no
/// `appRoot`, no boot detections.
pub(crate) fn options(
    renderer: &Arc<FakeRenderer>,
    source: Arc<dyn crate::runner::TurnSource>,
    name: &str,
) -> RunnerOptions {
    let mut options = RunnerOptions::new(DevelopmentTuiTarget::Local(DevelopmentTargetBase {
        server_url: HOST.into(),
        workspace_root: "/tmp/weather-agent".into(),
        agent_root: None,
    }));
    options.display.name = Some(name.to_string());
    options.renderer = Some(renderer.clone());
    options.turns = Some(source);
    options.app_root = None;
    options.server_url = None;
    options.boot_detections = Vec::new();
    options.ambient = ambient(Arc::default());
    options
}

/// The runner's deadline in a harness test; with paused time a hang fails immediately.
pub(crate) const DEADLINE: Duration = Duration::from_secs(600);

/// Runs the runner to completion, failing on a hang.
pub(crate) async fn run(options: RunnerOptions) -> crate::errors::TuiResult<()> {
    #[allow(clippy::disallowed_methods)]
    tokio::time::timeout(DEADLINE, crate::runner::Runner::new(options).run())
        .await
        .expect("the runner finishes")
}

/// A `/model` handler outcome (eve's `{ message, tone, effect, cancelled }`).
pub(crate) fn outcome(message: &str) -> crate::prompt_command_handler::PromptCommandOutcome {
    crate::prompt_command_handler::PromptCommandOutcome {
        message: Some(message.to_string()),
        tone: None,
        effect: None,
        cancelled: false,
    }
}

/// eve's `promptCommandHandler: { handle }` spy: records every command and answers from
/// `answer`.
pub(crate) struct FakeHandler {
    /// Every handled command, with its `initial_model_step` and title.
    pub handled: Mutex<
        Vec<(
            crate::prompt_command_handler::ExtensionCommand,
            bool,
            String,
        )>,
    >,
    #[allow(clippy::type_complexity)]
    answer: Mutex<
        Box<
            dyn FnMut(
                    &crate::prompt_command_handler::ExtensionCommand,
                )
                    -> BoxFut<crate::prompt_command_handler::PromptCommandOutcome>
                + Send,
        >,
    >,
}

impl FakeHandler {
    /// A handler answering with `answer`.
    pub(crate) fn new(
        answer: impl FnMut(
            &crate::prompt_command_handler::ExtensionCommand,
        ) -> BoxFut<crate::prompt_command_handler::PromptCommandOutcome>
        + Send
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            handled: Mutex::new(Vec::new()),
            answer: Mutex::new(Box::new(answer)),
        })
    }

    /// The handled command names, in order.
    pub(crate) fn names(&self) -> Vec<String> {
        self.handled
            .lock()
            .iter()
            .map(|(command, _, _)| command.name.to_string())
            .collect()
    }
}

impl crate::prompt_command_handler::PromptCommandHandler for FakeHandler {
    fn handle<'a>(
        &'a self,
        command: crate::prompt_command_handler::ExtensionCommand,
        context: crate::prompt_command_handler::PromptCommandHandlerContext<'a>,
    ) -> crate::prompt_command_handler::HandlerFuture<
        'a,
        crate::prompt_command_handler::PromptCommandOutcome,
    > {
        let answer = (self.answer.lock())(&command);
        self.handled
            .lock()
            .push((command, context.initial_model_step, context.title.clone()));
        answer
    }
}

/// The cancel signal a harness lifecycle aborts.
pub(crate) fn lifecycle() -> (
    crate::runner::RunnerLifecycle,
    CancelSignal,
    Arc<AtomicUsize>,
) {
    let signal = CancelSignal::new();
    let stops = Arc::new(AtomicUsize::new(0));
    let requested = stops.clone();
    let aborted = signal.clone();
    (
        crate::runner::RunnerLifecycle {
            signal: signal.clone(),
            request_stop: Arc::new(move || {
                requested.fetch_add(1, Ordering::SeqCst);
                aborted.cancel();
            }),
        },
        signal,
        stops,
    )
}

// ---- boot detections and startup ---------------------------------------------------------------

/// A detection answer.
pub(crate) type DetectionAnswer = Box<
    dyn Fn(
            Option<&crate::setup_issues::AgentModelSnapshot>,
        ) -> BoxFut<Vec<crate::setup_issues::SetupIssue>>
        + Send
        + Sync,
>;

/// eve's `{ id: "test", detect }` boot detection spy: records the inspection each call saw and
/// answers from `answer`, possibly later.
pub(crate) struct FakeDetection {
    /// The model snapshot every call saw (`None` without inspection).
    pub calls: Mutex<Vec<Option<crate::setup_issues::AgentModelSnapshot>>>,
    answer: DetectionAnswer,
}

impl FakeDetection {
    /// A detection answering with `answer`.
    pub(crate) fn new(
        answer: impl Fn(
            Option<&crate::setup_issues::AgentModelSnapshot>,
        ) -> BoxFut<Vec<crate::setup_issues::SetupIssue>>
        + Send
        + Sync
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            answer: Box::new(answer),
        })
    }

    /// A detection always reporting `issues`.
    pub(crate) fn reporting(issues: Vec<crate::setup_issues::SetupIssue>) -> Arc<Self> {
        Self::new(move |_| ready(issues.clone()))
    }

    /// The boxed detection the runner options take.
    pub(crate) fn boxed(self: &Arc<Self>) -> Box<dyn crate::setup_issues::BootDetection> {
        Box::new(DetectionHandle(self.clone()))
    }
}

struct DetectionHandle(Arc<FakeDetection>);

impl crate::setup_issues::BootDetection for DetectionHandle {
    fn id(&self) -> &'static str {
        "test"
    }

    fn detect<'a>(
        &'a self,
        context: &'a crate::setup_issues::BootDetectionContext<'a>,
    ) -> crate::setup_issues::DetectFuture<'a> {
        self.0.calls.lock().push(context.info.cloned());
        (self.0.answer)(context.info)
    }
}

/// eve's `startup: { finish: vi.fn(() => ...) }`.
pub(crate) struct FakeStartup {
    /// `finish` calls.
    pub finishes: AtomicUsize,
    draft: crate::runner::StartupDraft,
}

impl FakeStartup {
    /// A startup composer holding `draft` and `queued_prompt`.
    pub(crate) fn new(draft: &str, queued_prompt: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            finishes: AtomicUsize::new(0),
            draft: crate::runner::StartupDraft {
                draft: draft.to_string(),
                queued_prompt: queued_prompt.map(str::to_string),
            },
        })
    }
}

impl crate::runner::TuiStartup for FakeStartup {
    fn finish(&self) -> crate::runner::StartupDraft {
        self.finishes.fetch_add(1, Ordering::SeqCst);
        self.draft.clone()
    }
}

/// A `{ revision }` answer from the dev runtime-artifact routes.
pub(crate) fn revision(revision: &str) -> BoxFut<Reply> {
    ready(Reply::Json(200, json!({"revision": revision})))
}
