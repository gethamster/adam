//! Route harness for the `public/channels/eve.test.ts` port.
//!
//! eve's test builds each route's `RouteHandlerArgs` around `vi.fn()` session mocks. adam's
//! session handles only come from a [`Runtime`], so [`MockRuntime`] stands in for it: it records
//! every fixed-session command (the eve `send` / `respond` / `cancel` / `reset` / `compact` /
//! `clear` mock calls), answers from a queue of scripted results, and serves a scripted durable
//! event stream. The create route's `RouteSessionCreator` records every run input (eve's
//! `createSession` + `send` mock pair).

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_channel::BoxError;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::compiled_channel::Channel;
use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::route_context::{
    RemoteAgentStreamHeadersResolver, RouteSessionCreator, RouteSessionInput, TypeMap,
};
use adam_channel::routes::{RouteDefinition, RouteHandlerArgs};
use adam_channel::runtime::{EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::AuthFn;
use adam_channel_eve::{EveChannelInput, eve_channel};
use adam_protocol::{
    CancelTurnResult, GetEventStreamOptions, ResetSessionResult, SendCommand, SessionAuthContext,
    SessionCommand, SessionCommandResult, SessionMaintenanceResult, SessionSendCommandResult,
    StreamEvent,
};
use async_trait::async_trait;
use futures::StreamExt;
use http::Method;
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};

pub const SESSION_ID: &str = "test-session-id";

/// Builds a `SessionAuthContext` from its wire JSON.
pub fn auth_context(value: JsonValue) -> SessionAuthContext {
    serde_json::from_value(value).expect("valid SessionAuthContext")
}

/// eve's `ACCEPTED_AUTH`.
pub fn accepted_auth() -> SessionAuthContext {
    auth_context(json!({
        "attributes": { "plan": "pro" },
        "authenticator": "test-fixture",
        "principalId": "user-1",
        "principalType": "user",
    }))
}

/// eve's `OVERRIDE_AUTH`.
pub fn override_auth() -> SessionAuthContext {
    auth_context(json!({
        "attributes": { "role": "admin" },
        "authenticator": "eve-on-message",
        "principalId": "user-2",
        "principalType": "user",
    }))
}

/// An auth callback that always authenticates `auth` (eve's `auth: () => ACCEPTED_AUTH`).
pub fn returning(auth: SessionAuthContext) -> AuthFn {
    AuthFn::new(move |_| {
        let auth = auth.clone();
        async move { Ok(Some(auth)) }
    })
}

/// An auth callback that skips (eve's `() => null` / `() => undefined`).
pub fn skipping() -> AuthFn {
    AuthFn::new(|_| async { Ok(None) })
}

pub fn none_input() -> EveChannelInput {
    EveChannelInput::new(vec![adam_channel_auth::none()])
}

/// A scripted answer for the next fixed-session command.
pub enum Scripted {
    Result(SessionCommandResult),
    Fail(&'static str),
}

/// Records what the eve routes dispatch and answers from scripted results.
#[derive(Default)]
pub struct MockRuntime {
    pub history_support: AtomicBool,
    pub history_wait: AtomicBool,
    pub history_expired: AtomicBool,
    pub history_cancelled: Arc<AtomicBool>,
    pub history_records: Mutex<BTreeMap<(String, u64), JsonValue>>,
    pub history_reads: Mutex<Vec<(String, u64)>>,
    pub history_snapshots: Mutex<BTreeMap<String, Vec<JsonValue>>>,
    pub history_snapshot_reads: Mutex<Vec<String>>,
    /// `(session id, command)` for every fixed-session command.
    pub commands: Mutex<Vec<(String, SessionCommand)>>,
    /// Scripted answers, consumed in order before falling back to "accepted".
    pub scripted: Mutex<VecDeque<Scripted>>,
    /// Tokens passed to `resolve_continuation` (eve's `resolveSession` mock).
    pub resolved: Mutex<Vec<String>>,
    /// Session id that owns every continuation (eve's `activeSessionId`).
    pub active_session: Mutex<Option<String>>,
    /// When present, only this persisted token suffix resolves to the active session.
    pub active_token_suffix: Mutex<Option<String>>,
    /// Every `get_event_stream` options argument.
    pub stream_calls: Mutex<Vec<GetEventStreamOptions>>,
    /// The session id of every `get_event_stream` call.
    pub stream_sessions: Mutex<Vec<String>>,
    /// Number of `get_stream_tail_index` calls.
    pub tail_calls: Mutex<usize>,
    /// The tail index `get_stream_tail_index` reports.
    pub tail_index: Mutex<i64>,
    /// Events the durable stream yields before staying open (`None` ends it immediately).
    pub stream_events: Mutex<Vec<StreamEvent>>,
    /// Whether the durable stream stays open after its scripted events.
    pub stream_stays_open: Mutex<bool>,
    /// Set when the durable stream is dropped (eve's `ReadableStream.cancel`).
    pub stream_cancelled: Arc<AtomicBool>,
    /// Taken by `get_event_stream` and forwarded into the served stream after the fixed
    /// `stream_events` batch, so a test can push an event after the response has started
    /// (`request.stream.test.ts`: "resets heartbeats after events without extending the lease").
    pub live_events: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>>,
}

impl MockRuntime {
    pub fn script(&self, answer: Scripted) {
        self.scripted.lock().push_back(answer);
    }

    /// The recorded fixed-session commands.
    pub fn commands(&self) -> Vec<(String, SessionCommand)> {
        self.commands.lock().clone()
    }

    /// Recorded `SendCommand`s (eve's `send` and `respond` mocks).
    pub fn sends(&self) -> Vec<SendCommand> {
        self.commands()
            .into_iter()
            .filter_map(|(_, command)| match command {
                SessionCommand::Send(send) => Some(send),
                _ => None,
            })
            .collect()
    }

    /// Recorded sends as wire JSON.
    pub fn send_json(&self) -> Vec<JsonValue> {
        self.sends()
            .iter()
            .map(|send| serde_json::to_value(send).unwrap())
            .collect()
    }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Runtime for MockRuntime {
    fn supports_delivery_publication(&self) -> bool {
        self.history_support.load(Ordering::SeqCst)
    }
    async fn get_session_history_record(
        &self,
        id: &str,
        position: u64,
    ) -> Result<Option<JsonValue>, BoxError> {
        self.history_reads.lock().push((id.into(), position));
        if self.history_expired.load(Ordering::SeqCst) {
            return Err(adam_workflow::WorldError::RunExpired(id.into()).into());
        }
        if self.history_wait.load(Ordering::SeqCst) {
            let _guard = DropFlag(self.history_cancelled.clone());
            return std::future::pending().await;
        }
        Ok(self
            .history_records
            .lock()
            .get(&(id.into(), position))
            .cloned())
    }
    async fn get_current_history_snapshot(
        &self,
        id: &str,
        start: Option<i64>,
    ) -> Result<adam_channel::runtime::CurrentHistorySnapshot, BoxError> {
        self.history_snapshot_reads.lock().push(id.into());
        let lines = self
            .history_snapshots
            .lock()
            .get(id)
            .cloned()
            .ok_or("missing snapshot")?;
        let tail_index = lines.len() as i64 - 1;
        Ok(adam_channel::runtime::CurrentHistorySnapshot {
            tail_index,
            lines: Box::pin(futures::stream::iter(
                lines
                    .into_iter()
                    .skip(start.unwrap_or(0).max(0) as usize)
                    .map(|v| Ok(adam_protocol::ndjson::encode_ndjson_line(&v))),
            )),
        })
    }
    async fn create_session(&self, _input: RunInput) -> Result<RunHandle, BoxError> {
        Err("the eve routes create sessions through RouteSessionCreator".into())
    }

    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("the eve routes never dispatch by continuation".into())
    }

    async fn dispatch_session(
        &self,
        session_id: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.commands
            .lock()
            .push((session_id.to_string(), command.clone()));
        match self.scripted.lock().pop_front() {
            Some(Scripted::Result(result)) => return Ok(result),
            Some(Scripted::Fail(message)) => return Err(message.into()),
            None => {}
        }
        let session_id = session_id.to_string();
        Ok(match command {
            SessionCommand::Send(_) => {
                SessionCommandResult::Send(SessionSendCommandResult::Accepted {
                    session_id,
                    delivery_id: None,
                    receipt: None,
                })
            }
            SessionCommand::Cancel(_) => {
                SessionCommandResult::Cancel(CancelTurnResult::Accepted { session_id })
            }
            SessionCommand::Compact => {
                SessionCommandResult::Compact(SessionMaintenanceResult::Accepted { session_id })
            }
            SessionCommand::Clear => {
                SessionCommandResult::Clear(SessionMaintenanceResult::Accepted { session_id })
            }
            SessionCommand::Reset(_) => SessionCommandResult::Reset(ResetSessionResult::Reset {
                previous_session_id: session_id,
            }),
        })
    }

    async fn resolve_continuation(
        &self,
        continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        self.resolved.lock().push(continuation_token.to_string());
        if self
            .active_token_suffix
            .lock()
            .as_ref()
            .is_some_and(|suffix| !continuation_token.ends_with(suffix))
        {
            return Ok(None);
        }
        Ok(self
            .active_session
            .lock()
            .clone()
            .map(|session_id| ResolvedContinuation { session_id }))
    }

    async fn get_event_stream(
        &self,
        session_id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.stream_calls.lock().push(options);
        self.stream_sessions.lock().push(session_id.to_string());
        let events = self.stream_events.lock().clone();
        let stays_open = *self.stream_stays_open.lock();
        let live = self.live_events.lock().take();
        let flag = DropFlag(self.stream_cancelled.clone());
        let head = futures::stream::iter(events.into_iter().map(Ok::<_, BoxError>));
        let stream = async_stream::stream! {
            let _flag = flag;
            futures::pin_mut!(head);
            while let Some(event) = head.next().await {
                yield event;
            }
            if let Some(mut live) = live {
                while let Some(event) = live.recv().await {
                    yield Ok(event);
                }
            } else if stays_open {
                futures::future::pending::<()>().await;
            }
        };
        Ok(stream.boxed())
    }

    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        *self.tail_calls.lock() += 1;
        Ok(*self.tail_index.lock())
    }
}

/// One `eve_channel(input)` wired to a [`MockRuntime`] and a recording session creator.
pub struct Harness {
    pub ownership_runs: Option<Arc<dyn adam_channel::invocation::InvocationRuns>>,
    pub channel: Channel,
    pub runtime: Arc<MockRuntime>,
    /// Every create-route run input (eve's `createSession` mock).
    pub created: Arc<Mutex<Vec<RouteSessionInput>>>,
    /// When set, session creation fails with this message.
    pub create_error: Arc<Mutex<Option<&'static str>>>,
    /// When set, installed as the `RemoteAgentStreamHeadersResolver` extension (eve's
    /// `attachRemoteAgentStreamHeadersResolver`).
    pub resolve_headers: Mutex<Option<RemoteAgentStreamHeadersResolver>>,
}

impl Harness {
    pub fn new(input: EveChannelInput) -> Self {
        Self {
            channel: eve_channel(input),
            ownership_runs: None,
            runtime: Arc::new(MockRuntime {
                stream_stays_open: Mutex::new(true),
                tail_index: Mutex::new(-1),
                ..MockRuntime::default()
            }),
            created: Arc::default(),
            create_error: Arc::default(),
            resolve_headers: Mutex::new(None),
        }
    }

    pub fn with_active_session(self, session_id: &str) -> Self {
        *self.runtime.active_session.lock() = Some(session_id.to_string());
        self
    }

    pub fn with_resolve_headers(self, resolver: RemoteAgentStreamHeadersResolver) -> Self {
        *self.resolve_headers.lock() = Some(resolver);
        self
    }

    /// Registers a channel for pushing events into the durable stream after it has started,
    /// returning the sender side.
    pub fn live_event_sender(&self) -> tokio::sync::mpsc::UnboundedSender<StreamEvent> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        *self.runtime.live_events.lock() = Some(receiver);
        sender
    }

    pub(super) fn args(&self, params: BTreeMap<String, String>) -> RouteHandlerArgs {
        let runtime: Arc<dyn Runtime> = self.runtime.clone();
        let operations = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter: self.channel.adapter.clone(),
            channel_name: "eve".to_string(),
            metadata: None,
            runtime: runtime.clone(),
            turn_policy: self.channel.turn_policy,
        });
        let mut extensions = TypeMap::default();
        if let Some(runs) = &self.ownership_runs {
            extensions.insert(adam_channel::route_context::RouteInvocationRuns(
                runs.clone(),
            ));
        }
        let created = self.created.clone();
        let create_error = self.create_error.clone();
        extensions.insert(RouteSessionCreator::new(move |input: RouteSessionInput| {
            let created = created.clone();
            let create_error = *create_error.lock();
            async move {
                if let Some(message) = create_error {
                    return Err::<RunHandle, BoxError>(message.into());
                }
                created.lock().push(input);
                Ok(RunHandle {
                    session_id: SESSION_ID.to_string(),
                    events: futures::stream::empty().boxed(),
                })
            }
        }));
        if let Some(resolver) = self.resolve_headers.lock().clone() {
            extensions.insert(resolver);
        }
        RouteHandlerArgs {
            from: operations.from,
            resolve_session: operations.resolve_session,
            attach_session: create_attach_session_fn(
                runtime.clone(),
                SessionHandleMetadata::default(),
            ),
            to: create_cross_channel_to_fn(runtime, Vec::new()),
            params,
            wait_until: Arc::new(|_| {}),
            request_ip: Some("127.0.0.1".to_string()),
            extensions,
        }
    }

    /// Runs the route registered for `method pattern`.
    pub async fn fire(
        &self,
        method: Method,
        pattern: &str,
        request: ChannelRequest,
    ) -> ChannelResponse {
        let mut params = BTreeMap::new();
        if pattern.contains(":sessionId") {
            params.insert("sessionId".to_string(), SESSION_ID.to_string());
        }
        self.fire_with_params(method, pattern, request, params)
            .await
    }

    /// Runs the route registered for `method pattern` with explicit path parameters.
    pub async fn fire_with_params(
        &self,
        method: Method,
        pattern: &str,
        request: ChannelRequest,
        params: BTreeMap<String, String>,
    ) -> ChannelResponse {
        let route = self
            .channel
            .routes
            .iter()
            .find_map(|route| match route {
                RouteDefinition::Http(http)
                    if route.method().as_str() == method.as_str() && http.path == pattern =>
                {
                    Some(http)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("no {method} {pattern} route"));
        (route.handler)(request, self.args(params))
            .await
            .expect("route handler returns a response")
    }

    /// `POST /eve/v1/session` with a JSON body.
    pub async fn create(&self, body: JsonValue) -> ChannelResponse {
        self.fire(
            Method::POST,
            "/eve/v1/session",
            json_request("https://example.com/eve/v1/session", &body.to_string()),
        )
        .await
    }

    /// `POST /eve/v1/session/:sessionId` with a JSON body.
    pub async fn continue_session(&self, body: JsonValue) -> ChannelResponse {
        self.fire(
            Method::POST,
            "/eve/v1/session/:sessionId",
            json_request(
                "https://example.com/eve/v1/session/test-session-id",
                &body.to_string(),
            ),
        )
        .await
    }

    /// `POST /eve/v1/session/:sessionId/<control>` with an optional raw body.
    pub async fn control(&self, control: &str, body: Option<&str>) -> ChannelResponse {
        let url = format!("https://example.com/eve/v1/session/test-session-id/{control}");
        let request = match body {
            Some(body) => json_request(&url, body),
            None => ChannelRequest::new(Method::POST, url.parse().unwrap()),
        };
        self.fire(
            Method::POST,
            &format!("/eve/v1/session/:sessionId/{control}"),
            request,
        )
        .await
    }

    /// `GET /eve/v1/session/:sessionId/stream<query>`.
    pub async fn stream(&self, query: &str) -> ChannelResponse {
        self.stream_request(ChannelRequest::new(
            Method::GET,
            format!("https://eve.test/eve/v1/session/test-session-id/stream{query}")
                .parse()
                .unwrap(),
        ))
        .await
    }

    pub async fn stream_request(&self, request: ChannelRequest) -> ChannelResponse {
        self.fire(Method::GET, "/eve/v1/session/:sessionId/stream", request)
            .await
    }

    /// The single recorded create-route run input.
    pub fn created(&self) -> Vec<RouteSessionInput> {
        self.created.lock().clone()
    }
}

pub fn json_request(url: &str, body: &str) -> ChannelRequest {
    ChannelRequest::new(Method::POST, url.parse().unwrap())
        .with_header("content-type", "application/json")
        .with_body(body.to_string())
}

pub fn body_json(response: &ChannelResponse) -> JsonValue {
    response.body_json::<JsonValue>().expect("JSON body")
}

/// Asserts `actual` contains every field of `expected` (vitest `toMatchObject`, one level deep
/// for objects and recursive for nested objects).
#[track_caller]
pub fn assert_matches(actual: &JsonValue, expected: &JsonValue) {
    match (actual, expected) {
        (JsonValue::Object(actual_object), JsonValue::Object(expected_object)) => {
            for (key, value) in expected_object {
                let Some(actual_value) = actual_object.get(key) else {
                    panic!("missing key {key} in {actual}");
                };
                assert_matches(actual_value, value);
            }
        }
        _ => assert_eq!(actual, expected),
    }
}

/// The error message of a JSON error response.
pub fn error_of(response: &ChannelResponse) -> String {
    body_json(response)["error"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}
