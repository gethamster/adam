//! The session driver, the live turn, and the recorded immutable turn (`evals/session.ts`).

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex};

use adam_client::message_response::EventStream;
use adam_client::session::ClientSession;
use adam_client::types::{CancelSessionResult, ClientSessionState, SendTurnOptions, StreamOptions};
use adam_protocol::JsonValue;
use adam_protocol::input::{InputRequest, InputResponse};
use adam_protocol::message::{RuntimeTraceContext, StreamEvent, StreamEventBody};
use adam_protocol::user_content::UserContent;
use futures::StreamExt;
use tokio::sync::watch;

use crate::abort::{EvalSignal, run_until_aborted};
use crate::assertions::collector::AssertionCollector;
use crate::assertions::run::AssertionSubject;
use crate::assertions::{EvalAssertions, EvalOutputAssertions, ScopedRecorder};
use crate::control_flow::eval_requirement_failed;
use crate::r#match::{
    InputRequestMatchOptions, ToolCallMatchOptions, ValueMatcher, event_data,
    input_request_matches, matches_value, tool_call_matches,
};
use crate::runner::derive_run_facts::{DeriveRunFactsOptions, derive_run_facts};
use crate::session_content::{format_eval_transcript, infer_media_type};
use crate::types::{
    AssertionEvaluation, DerivedFacts, EvalAbort, EvalOutcome, EvalSessionResult, ToolCall,
};

/// Error produced by [`EvalTurn::expect_ok`] when a turn failed (`EveEvalTurnFailedError`).
///
/// The failure event is boxed because a `StreamEvent` is large and this type is the `Err` of a
/// `Result` on the eval-authoring hot path.
#[derive(Debug)]
pub struct EvalTurnFailedError {
    pub event: Option<Box<StreamEvent>>,
    pub status: EvalOutcome,
    message: String,
}

impl EvalTurnFailedError {
    fn new(turn: &EvalTurn) -> Self {
        let event = turn
            .events
            .iter()
            .find(|event| event.is_turn_failure_event())
            .cloned()
            .map(Box::new);
        let detail = match &event {
            None => format!("turn ended with status \"{}\"", turn.status),
            Some(event) => format!("{}: {}", event.event_type(), failure_detail(event))
                .trim()
                .to_string(),
        };
        Self {
            event,
            status: turn.status,
            message: format!("Eval turn failed: {detail}"),
        }
    }
}

impl fmt::Display for EvalTurnFailedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for EvalTurnFailedError {}

fn failure_detail(event: &StreamEvent) -> String {
    match &event.body {
        StreamEventBody::SessionFailed(data) => format!("{} {}", data.code, data.message),
        StreamEventBody::StepFailed(data) => format!("{} {}", data.code, data.message),
        StreamEventBody::TurnFailed(data) => format!("{} {}", data.code, data.message),
        _ => String::new(),
    }
}

/// The first trace context observed for one session, reported to the runner's reporters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvalSessionStartedEvent {
    pub primary: bool,
    pub session_id: String,
    pub started_at: String,
    pub trace_context: RuntimeTraceContext,
}

/// The fields of the last recorded turn that the session and judge read back.
///
/// eve keeps the whole `#lastTurn` object; adam keeps only what is read (`data`, `message`,
/// `status`) so the session and the turn it produced do not form a reference cycle.
#[derive(Clone, Debug, Default, PartialEq)]
struct LastTurn {
    data: Option<JsonValue>,
    message: Option<String>,
    status: Option<EvalOutcome>,
}

impl LastTurn {
    /// eve's `outputOf(turn)`: structured data if present, else the message, else null.
    fn output(&self) -> JsonValue {
        match &self.data {
            Some(data) => data.clone(),
            None => match &self.message {
                Some(message) => JsonValue::String(message.clone()),
                None => JsonValue::Null,
            },
        }
    }
}

#[derive(Default)]
struct SessionState {
    events: Vec<StreamEvent>,
    last_input: String,
    last_turn: Option<LastTurn>,
    pending_input_requests: Vec<InputRequest>,
    trace_contexts: Vec<RuntimeTraceContext>,
    trace_keys: BTreeSet<String>,
    session_start_reported: bool,
}

type OnTurn = Arc<dyn Fn() + Send + Sync>;
type OnSessionStart = Arc<dyn Fn(EvalSessionStartedEvent) + Send + Sync>;

struct SessionInner {
    session: ClientSession,
    collector: Arc<AssertionCollector>,
    signal: EvalSignal,
    primary: bool,
    on_turn: OnTurn,
    on_session_start: Option<OnSessionStart>,
    state: Mutex<SessionState>,
}

/// One accepted session, exposed by `t.session()`, turns, and target attachment helpers
/// (`EveEvalSession` / `EvalSessionDriver`).
#[derive(Clone)]
pub struct EvalSession {
    inner: Arc<SessionInner>,
}

impl fmt::Debug for EvalSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvalSession")
            .field("session_id", &self.session_id())
            .field("primary", &self.inner.primary)
            .finish_non_exhaustive()
    }
}

/// How a session is constructed by [`crate::session_manager::EvalSessionManager`].
pub struct EvalSessionInput {
    pub collector: Arc<AssertionCollector>,
    pub on_session_start: Option<OnSessionStart>,
    pub primary: bool,
    pub session: ClientSession,
    pub on_turn: OnTurn,
    pub signal: EvalSignal,
}

impl EvalSession {
    pub fn new(input: EvalSessionInput) -> Self {
        Self {
            inner: Arc::new(SessionInner {
                session: input.session,
                collector: input.collector,
                signal: input.signal,
                primary: input.primary,
                on_turn: input.on_turn,
                on_session_start: input.on_session_start,
                state: Mutex::new(SessionState::default()),
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// All events observed on this session so far.
    pub fn events(&self) -> Vec<StreamEvent> {
        self.state().events.clone()
    }

    /// User and assistant messages observed on this session in turn order. Pass this to a
    /// judge's `on` option to grade the complete conversation.
    pub fn transcript(&self) -> String {
        format_eval_transcript(&self.state().events)
    }

    /// The text of the last message sent through this session.
    pub fn last_input(&self) -> String {
        self.state().last_input.clone()
    }

    /// The assistant message of the last settled turn, if any.
    pub fn last_turn_message(&self) -> Option<String> {
        self.state()
            .last_turn
            .as_ref()
            .and_then(|t| t.message.clone())
    }

    pub(crate) fn last_turn_output(&self) -> Option<JsonValue> {
        self.state().last_turn.as_ref().map(LastTurn::output)
    }

    pub(crate) fn last_turn_status(&self) -> Option<EvalOutcome> {
        self.state().last_turn.as_ref().and_then(|t| t.status)
    }

    /// Native input requests still pending across the observed turn segments.
    pub fn pending_input_requests(&self) -> Vec<InputRequest> {
        self.state().pending_input_requests.clone()
    }

    /// Durable session id.
    pub fn session_id(&self) -> String {
        self.inner.session.session_id().to_string()
    }

    /// Serializable cursor for resuming this session.
    pub fn client_state(&self) -> ClientSessionState {
        self.inner.session.state()
    }

    pub fn primary(&self) -> bool {
        self.inner.primary
    }

    /// Request cooperative cancellation of this session's active turn.
    pub async fn cancel(&self) -> Result<CancelSessionResult, EvalAbort> {
        Ok(self.inner.session.cancel(None).await?)
    }

    /// Ends this exact session, used by the timeout cleanup path.
    pub async fn cleanup(&self, signal: &EvalSignal) -> Result<(), String> {
        let options = adam_client::session_controls::EndOptions {
            reason: Some("Eval timed out".to_string()),
            signal: signal.cancel_signal(),
        };
        self.inner
            .session
            .end(Some(options))
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    /// Require exactly one pending input request matching `filter`, or abort dependent control
    /// flow.
    pub fn require_input_request(
        &self,
        filter: InputRequestMatchOptions,
    ) -> Result<InputRequest, EvalAbort> {
        let pending = self.pending_input_requests();
        if pending.is_empty() {
            return Err(self.fail_requirement(
                "requireInputRequest",
                "expected one pending input request, but the last turn did not park",
            ));
        }
        let matching: Vec<InputRequest> = pending
            .iter()
            .filter(|request| input_request_matches(request, &filter))
            .cloned()
            .collect();
        if pending.len() != 1 || matching.len() != 1 {
            return Err(self.fail_requirement(
                "requireInputRequest",
                format!(
                    "expected exactly one pending input request matching {}, found {} match(es) across {} pending request(s)",
                    format_input_request_filter(&filter),
                    matching.len(),
                    pending.len()
                ),
            ));
        }
        self.inner
            .collector
            .record_outcome("requireInputRequest", AssertionEvaluation::pass());
        Ok(matching.into_iter().next().expect("checked length"))
    }

    /// Resolve specific pending requests and run the resumed turn.
    pub async fn respond(
        &self,
        responses: Vec<InputResponse>,
        options: SendTurnOptions,
    ) -> Result<EvalTurn, EvalAbort> {
        self.start_respond(responses, options).await?.result().await
    }

    /// Start a response turn without waiting for its boundary.
    pub async fn start_respond(
        &self,
        responses: Vec<InputResponse>,
        options: SendTurnOptions,
    ) -> Result<EvalLiveTurn, EvalAbort> {
        if responses.is_empty() {
            return Err(EvalAbort::failed(
                "respond() requires at least one input response.",
            ));
        }
        let response = self
            .inner
            .session
            .respond(responses, self.attach_signal(options))
            .await?;
        Ok(self.consume(response.events(), None))
    }

    /// Resolve every pending request with the same option id.
    pub async fn respond_all(&self, option_id: &str) -> Result<EvalTurn, EvalAbort> {
        let requests = self.pending_input_requests();
        if requests.is_empty() {
            return Err(EvalAbort::failed(
                "respondAll() requires at least one pending input request.",
            ));
        }
        for request in &requests {
            assert_request_has_option(request, option_id)?;
        }
        self.respond(
            requests
                .iter()
                .map(|request| InputResponse {
                    option_id: Some(option_id.to_string()),
                    request_id: request.request_id.clone(),
                    text: None,
                })
                .collect(),
            SendTurnOptions::default(),
        )
        .await
    }

    /// Send one turn through this session.
    pub async fn send(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<EvalTurn, EvalAbort> {
        self.start_with(message, options).await?.result().await
    }

    /// Send one text turn through this session.
    pub async fn send_text(&self, message: &str) -> Result<EvalTurn, EvalAbort> {
        self.send(
            UserContent::Text(message.to_string()),
            SendTurnOptions::default(),
        )
        .await
    }

    /// Start one text turn and return as soon as its session is accepted.
    pub async fn start(
        &self,
        message: &str,
        options: SendTurnOptions,
    ) -> Result<EvalLiveTurn, EvalAbort> {
        self.start_with(UserContent::Text(message.to_string()), options)
            .await
    }

    async fn start_with(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<EvalLiveTurn, EvalAbort> {
        let options = queue_by_default(self.attach_signal(options));
        let response = self.inner.session.send(message.clone(), options).await?;
        Ok(self.consume(response.events(), Some(message)))
    }

    /// Send one text turn with a local file attached.
    pub async fn send_file(
        &self,
        text: &str,
        file_path: &str,
        media_type: Option<&str>,
    ) -> Result<EvalTurn, EvalAbort> {
        let bytes = tokio::fs::read(file_path).await?;
        let filename = std::path::Path::new(file_path)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned());
        let media_type = media_type
            .map(str::to_string)
            .unwrap_or_else(|| infer_media_type(file_path));
        let message = adam_client::file_parts::create_text_with_file_content(
            text, bytes, media_type, filename,
        );
        self.send(message, SendTurnOptions::default()).await
    }

    /// Consume one turn boundary from this session's durable stream and record it.
    pub async fn read_turn(&self, start_index: Option<i64>) -> Result<EvalTurn, EvalAbort> {
        self.watch_turn(start_index)?.result().await
    }

    /// Observe one in-progress turn from this session's durable stream.
    pub fn watch_turn(&self, start_index: Option<i64>) -> Result<EvalLiveTurn, EvalAbort> {
        let stream = self.inner.session.stream(StreamOptions {
            start_index,
            signal: self.inner.signal.cancel_signal(),
            ..Default::default()
        })?;
        Ok(self.consume(stream, None))
    }

    /// Captures this session's events and facts for the task result.
    pub fn snapshot(&self) -> EvalSessionResult {
        let session_id = self.session_id();
        let state = self.state();
        EvalSessionResult {
            derived: derive_run_facts(
                &state.events,
                &DeriveRunFactsOptions::for_session(session_id.clone()),
            ),
            events: state.events.clone(),
            primary: self.inner.primary,
            session_id: Some(session_id),
            state: Some(self.inner.session.state()),
            trace_contexts: state.trace_contexts.clone(),
        }
    }

    /// Starts consuming `events` as one turn (eve's internal `consume`).
    pub(crate) fn consume(
        &self,
        events: EventStream,
        message: Option<UserContent>,
    ) -> EvalLiveTurn {
        EvalLiveTurn::start(self.clone(), events, message)
    }

    fn attach_signal(&self, mut options: SendTurnOptions) -> SendTurnOptions {
        if options.signal.is_none() {
            options.signal = self.inner.signal.cancel_signal();
        }
        options
    }

    fn observe_event(&self, session_id: &str, event: &StreamEvent) {
        let trace = match &event.body {
            StreamEventBody::SessionStarted(data) => data.trace.clone(),
            StreamEventBody::TurnStarted(data) => data.trace.clone(),
            _ => return,
        };
        let Some(trace) = trace else { return };

        let report = {
            let mut state = self.state();
            let key = format!("{}:{}", trace.trace_id, trace.span_id);
            if !state.trace_keys.insert(key) {
                return;
            }
            state.trace_contexts.push(trace.clone());
            if state.session_start_reported {
                None
            } else {
                state.session_start_reported = true;
                Some(EvalSessionStartedEvent {
                    primary: self.inner.primary,
                    session_id: session_id.to_string(),
                    started_at: event.at().unwrap_or_default().to_string(),
                    trace_context: trace,
                })
            }
        };
        if let (Some(report), Some(callback)) = (report, &self.inner.on_session_start) {
            callback(report);
        }
    }

    fn record_observed_turn(&self, session_id: &str, events: Vec<StreamEvent>) -> EvalTurn {
        let summary = adam_client::session_utils::summarize_turn_events(&events);
        let status = match summary.status {
            Some(adam_client::session_utils::TurnStatus::Failed) => EvalOutcome::Failed,
            Some(adam_client::session_utils::TurnStatus::Waiting) => EvalOutcome::Waiting,
            _ => EvalOutcome::Completed,
        };
        let data: Option<JsonValue> = adam_client::output_schema::extract_completed_result(&events);

        let mut derived =
            derive_run_facts(&events, &DeriveRunFactsOptions::for_session(session_id));
        let pending = {
            let mut state = self.state();
            state.events.extend(events.iter().cloned());
            let pending = crate::pending_inputs::project_pending_inputs(&state.events);
            state.pending_input_requests = pending.clone();
            state.last_turn = Some(LastTurn {
                data: data.clone(),
                message: summary.message.clone(),
                status: Some(status),
            });
            pending
        };
        // Tool calls/events remain this segment's public summary. Parking is session-wide:
        // a partial response need not reannounce an older unanswered request.
        derived.parked = !pending.is_empty();
        let turn = EvalTurn {
            data,
            events,
            input_requests: pending,
            message: summary.message,
            session: self.clone(),
            session_id: session_id.to_string(),
            status,
            tool_calls: derived.tool_calls.clone(),
            collector: Arc::clone(&self.inner.collector),
            derived,
        };
        (self.inner.on_turn)();
        turn
    }

    fn record_last_input(&self, message: &UserContent) {
        let text = match message {
            UserContent::Text(text) => text.clone(),
            UserContent::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    adam_protocol::user_content::UserContentPart::Text { text, .. } => {
                        Some(text.clone())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n"),
        };
        self.state().last_input = text;
    }

    fn fail_requirement(&self, name: &str, message: impl Into<String>) -> EvalAbort {
        self.inner
            .collector
            .record_outcome(name, AssertionEvaluation::fail(message));
        eval_requirement_failed()
    }

    fn assertion_subject(&self) -> AssertionSubject {
        let session_id = self.session_id();
        let state = self.state();
        AssertionSubject {
            derived: derive_run_facts(
                &state.events,
                &DeriveRunFactsOptions::for_session(session_id),
            ),
            events: state.events.clone(),
            output: state
                .last_turn
                .as_ref()
                .map(LastTurn::output)
                .unwrap_or(JsonValue::Null),
            status: state
                .last_turn
                .as_ref()
                .and_then(|turn| turn.status)
                .unwrap_or(EvalOutcome::Completed),
        }
    }
}

impl EvalAssertions for EvalSession {
    fn assertion_recorder(&self) -> ScopedRecorder {
        ScopedRecorder::snapshot(Arc::clone(&self.inner.collector), self.assertion_subject())
    }
}

impl EvalOutputAssertions for EvalSession {}

fn queue_by_default(mut options: SendTurnOptions) -> SendTurnOptions {
    if options.turn_policy.is_none() {
        options.turn_policy = Some(adam_client::types::TurnPolicy::Queue);
    }
    options
}

fn format_input_request_filter(filter: &InputRequestMatchOptions) -> String {
    let mut parts = Vec::new();
    if let Some(display) = &filter.display {
        parts.push(format!("display: {display}"));
    }
    if let Some(input) = &filter.input {
        parts.push(format!("input: {input}"));
    }
    if let Some(option_ids) = &filter.option_ids {
        parts.push(format!("optionIds: {option_ids}"));
    }
    if let Some(prompt) = &filter.prompt {
        parts.push(format!("prompt: {prompt}"));
    }
    if let Some(tool_name) = &filter.tool_name {
        parts.push(format!("toolName: {tool_name:?}"));
    }
    format!("{{{}}}", parts.join(", "))
}

fn assert_request_has_option(request: &InputRequest, option_id: &str) -> Result<(), EvalAbort> {
    let options = request.options.as_deref().unwrap_or(&[]);
    if options.is_empty() {
        return Err(EvalAbort::failed(format!(
            "Input request \"{}\" has no selectable options.",
            request.request_id
        )));
    }
    if !options.iter().any(|option| option.id == option_id) {
        return Err(EvalAbort::failed(format!(
            "Input request \"{}\" does not offer option \"{option_id}\".",
            request.request_id
        )));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Live turn
// ---------------------------------------------------------------------------

#[derive(Default)]
struct LiveTurnState {
    events: Vec<StreamEvent>,
    wait_error: Option<String>,
    completion: Option<Result<EvalTurn, String>>,
}

struct LiveTurnShared {
    state: Mutex<LiveTurnState>,
    /// Bumped on every observed event and on completion.
    ///
    /// A `watch` channel rather than a `Notify`: a waiter takes its receiver before it reads the
    /// buffer, so a change published between the read and the await is still observed. A
    /// `Notify` registers only when its future is first polled, which loses exactly that wakeup
    /// and hangs the waiter.
    version: watch::Sender<u64>,
}

impl LiveTurnShared {
    fn bump(&self) {
        self.version.send_modify(|version| *version += 1);
    }
}

/// One accepted turn whose event stream is still in progress (`EveEvalLiveTurn`).
///
/// The handle owns the stream consumer: event waiters observe its buffer and [`result`] settles
/// and records that same stream exactly once.
///
/// [`result`]: EvalLiveTurn::result
#[derive(Clone)]
pub struct EvalLiveTurn {
    session: EvalSession,
    session_id: String,
    shared: Arc<LiveTurnShared>,
}

impl fmt::Debug for EvalLiveTurn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvalLiveTurn")
            .field("session_id", &self.session_id)
            .finish_non_exhaustive()
    }
}

impl EvalLiveTurn {
    fn start(session: EvalSession, mut events: EventStream, message: Option<UserContent>) -> Self {
        let session_id = session.session_id();
        let shared = Arc::new(LiveTurnShared {
            state: Mutex::new(LiveTurnState::default()),
            version: watch::channel(0).0,
        });
        let live = Self {
            session: session.clone(),
            session_id: session_id.clone(),
            shared: Arc::clone(&shared),
        };

        // eve's constructor starts consuming immediately; a Rust future would not run until
        // polled, so the consumer is a spawned task and `result()` awaits its outcome.
        tokio::spawn(async move {
            let mut saw_boundary = false;
            let mut error: Option<String> = None;
            // The stream request already carries the eval signal, but a transport that ignores
            // it would keep this follow loop (and its request) alive after the eval timed out;
            // racing each read against the signal drops the stream at the deadline.
            let signal = session.inner.signal.clone();
            loop {
                let Some(next) = run_until_aborted(events.next(), &signal).await else {
                    error = Some("The eval timed out before the turn boundary.".to_string());
                    break;
                };
                let Some(item) = next else {
                    // The client ends an accepted turn's stream at its boundary, which is also a
                    // held input or approval inside the owning turn: no session.waiting follows.
                    let events = lock(&shared.state).events.clone();
                    saw_boundary = saw_boundary
                        || adam_client::session_utils::summarize_turn_events(&events).status
                            == Some(adam_client::session_utils::TurnStatus::Waiting);
                    break;
                };
                match item {
                    Err(stream_error) => {
                        error = Some(stream_error.to_string());
                        break;
                    }
                    Ok(event) => {
                        {
                            let mut state = lock(&shared.state);
                            state.events.push(event.clone());
                        }
                        session.observe_event(&session_id, &event);
                        shared.bump();

                        if event.is_turn_failure_event() {
                            close_waiters(
                                &shared,
                                format!(
                                    "Session {session_id} failed before the expected event ({}).",
                                    event.event_type()
                                ),
                            );
                        }
                        if event.is_current_turn_boundary_event() {
                            saw_boundary = true;
                            close_waiters(
                                &shared,
                                format!(
                                    "Session {session_id} reached {} before the expected event.",
                                    event.event_type()
                                ),
                            );
                            break;
                        }
                    }
                }
            }

            let outcome = if let Some(error) = error {
                close_waiters(&shared, error.clone());
                Err(error)
            } else if !saw_boundary {
                let error =
                    format!("Stream for session \"{session_id}\" closed before a turn boundary.");
                close_waiters(&shared, error.clone());
                Err(error)
            } else {
                if let Some(message) = &message {
                    session.record_last_input(message);
                }
                let events = lock(&shared.state).events.clone();
                Ok(session.record_observed_turn(&session_id, events))
            };
            lock(&shared.state).completion = Some(outcome);
            shared.bump();
        });

        live
    }

    /// Events observed on this turn so far.
    pub fn events(&self) -> Vec<StreamEvent> {
        lock(&self.shared.state).events.clone()
    }

    /// Session driver that started or owns this turn.
    pub fn session(&self) -> &EvalSession {
        &self.session
    }

    /// Durable session id available as soon as the turn is accepted or attached.
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// Request cooperative cancellation of this turn's session.
    pub async fn cancel(&self) -> Result<CancelSessionResult, EvalAbort> {
        self.session.cancel().await
    }

    /// Wait for the turn boundary and return the recorded immutable result.
    pub async fn result(&self) -> Result<EvalTurn, EvalAbort> {
        let mut version = self.shared.version.subscribe();
        loop {
            if let Some(outcome) = lock(&self.shared.state).completion.clone() {
                return outcome.map_err(EvalAbort::Failed);
            }
            if version.changed().await.is_err() {
                // The consumer task is gone without settling the turn.
                return Err(EvalAbort::failed(format!(
                    "Stream for session \"{}\" ended without recording a turn.",
                    self.session_id
                )));
            }
        }
    }

    /// Wait until the live stream emits one typed event matching `data`.
    pub async fn wait_for_event(
        &self,
        r#type: &str,
        data: Option<ValueMatcher>,
    ) -> Result<StreamEvent, EvalAbort> {
        let mut version = self.shared.version.subscribe();
        loop {
            {
                let state = lock(&self.shared.state);
                if let Some(event) = state
                    .events
                    .iter()
                    .find(|event| matches_event(event, r#type, data.as_ref()))
                {
                    return Ok(event.clone());
                }
                if let Some(error) = &state.wait_error {
                    return Err(EvalAbort::failed(error.clone()));
                }
                if let Some(Err(error)) = &state.completion {
                    return Err(EvalAbort::failed(error.clone()));
                }
            }
            if version.changed().await.is_err() {
                return Err(EvalAbort::failed(format!(
                    "Stream for session \"{}\" ended before the expected {type} event.",
                    self.session_id,
                    r#type = r#type
                )));
            }
        }
    }
}

fn matches_event(event: &StreamEvent, r#type: &str, data: Option<&ValueMatcher>) -> bool {
    event.event_type() == r#type
        && match data {
            None => true,
            Some(matcher) => matches_value(matcher, event_data(event).as_ref()),
        }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn close_waiters(shared: &LiveTurnShared, error: String) {
    let mut state = lock(&shared.state);
    if state.wait_error.is_none() {
        state.wait_error = Some(error);
    }
    drop(state);
    shared.bump();
}

// ---------------------------------------------------------------------------
// Immutable turn
// ---------------------------------------------------------------------------

/// One completed eval-driver turn (`EveEvalTurn`).
#[derive(Clone)]
pub struct EvalTurn {
    pub data: Option<JsonValue>,
    pub events: Vec<StreamEvent>,
    /// Requests still pending when this response segment ended, including older requests.
    pub input_requests: Vec<InputRequest>,
    pub message: Option<String>,
    /// Session that owns this turn; use it for follow-up messages.
    pub session: EvalSession,
    pub session_id: String,
    pub status: EvalOutcome,
    pub tool_calls: Vec<ToolCall>,
    collector: Arc<AssertionCollector>,
    derived: DerivedFacts,
}

impl fmt::Debug for EvalTurn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvalTurn")
            .field("session_id", &self.session_id)
            .field("status", &self.status)
            .field("message", &self.message)
            .field("tool_calls", &self.tool_calls.len())
            .finish_non_exhaustive()
    }
}

impl EvalTurn {
    /// Returns the turn unless it failed.
    pub fn expect_ok(&self) -> Result<&Self, EvalTurnFailedError> {
        if self.status != EvalOutcome::Failed {
            return Ok(self);
        }
        Err(EvalTurnFailedError::new(self))
    }

    /// Require exactly one matching tool call, record a gate, and return it for dependent
    /// checks.
    pub fn require_tool_call(
        &self,
        name: &str,
        options: ToolCallMatchOptions,
    ) -> Result<ToolCall, EvalAbort> {
        let matching: Vec<ToolCall> = self
            .tool_calls
            .iter()
            .filter(|call| call.name == name && tool_call_matches(call, &options))
            .cloned()
            .collect();
        if matching.len() != 1 {
            self.collector.record_outcome(
                "requireToolCall",
                AssertionEvaluation::fail(format!(
                    "expected exactly one matching \"{name}\" tool call in this turn, found {}; observed [{}]",
                    matching.len(),
                    self.tool_calls
                        .iter()
                        .map(|call| call.name.clone())
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
            );
            return Err(eval_requirement_failed());
        }
        self.collector
            .record_outcome("requireToolCall", AssertionEvaluation::pass());
        Ok(matching.into_iter().next().expect("checked length"))
    }

    fn assertion_subject(&self) -> AssertionSubject {
        AssertionSubject {
            derived: self.derived.clone(),
            events: self.events.clone(),
            output: match &self.data {
                Some(data) => data.clone(),
                None => match &self.message {
                    Some(message) => JsonValue::String(message.clone()),
                    None => JsonValue::Null,
                },
            },
            status: self.status,
        }
    }
}

/// Builds an [`EvalTurn`] directly from `events`, without a live stream, for tests.
///
/// Used by [`crate::testing::turn_for_tests`]; the turn's assertion scope and derived facts are
/// computed exactly as a recorded turn's are.
pub fn build_turn_for_tests(
    session: EvalSession,
    events: Vec<StreamEvent>,
    status: EvalOutcome,
) -> EvalTurn {
    let session_id = session.session_id();
    let derived = derive_run_facts(&events, &DeriveRunFactsOptions::for_session(&session_id));
    let summary = adam_client::session_utils::summarize_turn_events(&events);
    EvalTurn {
        data: adam_client::output_schema::extract_completed_result(&events),
        input_requests: crate::pending_inputs::project_pending_inputs(&events),
        message: summary.message,
        collector: Arc::clone(&session.inner.collector),
        tool_calls: derived.tool_calls.clone(),
        derived,
        session,
        session_id,
        status,
        events,
    }
}

impl EvalAssertions for EvalTurn {
    fn assertion_recorder(&self) -> ScopedRecorder {
        ScopedRecorder::snapshot(Arc::clone(&self.collector), self.assertion_subject())
    }
}

impl EvalOutputAssertions for EvalTurn {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::testing::*;

    #[test]
    fn turn_failed_error_names_the_failure_event() {
        let turn = crate::testing::turn_for_tests(
            vec![turn_started(0), turn_failed("model_error", "boom")],
            EvalOutcome::Failed,
        );
        let error = turn.expect_ok().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Eval turn failed: turn.failed: model_error boom"
        );
        assert!(error.event.is_some());
    }

    #[test]
    fn turn_failed_error_falls_back_to_the_status() {
        let turn = crate::testing::turn_for_tests(vec![turn_started(0)], EvalOutcome::Failed);
        assert_eq!(
            turn.expect_ok().unwrap_err().to_string(),
            "Eval turn failed: turn ended with status \"failed\""
        );
    }

    #[test]
    fn expect_ok_passes_through_a_completed_turn() {
        let turn = crate::testing::turn_for_tests(vec![turn_completed(0)], EvalOutcome::Completed);
        assert!(turn.expect_ok().is_ok());
    }

    #[test]
    fn require_tool_call_returns_the_single_match() {
        let turn = crate::testing::turn_for_tests(
            vec![
                turn_started(0),
                actions_requested_tool("c1", "get_weather", serde_json::json!({ "city": "Paris" })),
                action_result_tool("c1", "get_weather", serde_json::json!({ "c": 21 })),
                turn_completed(0),
            ],
            EvalOutcome::Completed,
        );
        let call = turn
            .require_tool_call("get_weather", ToolCallMatchOptions::default())
            .expect("one match");
        assert_eq!(call.output, Some(serde_json::json!({ "c": 21 })));
    }

    #[test]
    fn require_tool_call_aborts_when_the_match_is_not_unique() {
        let turn = crate::testing::turn_for_tests(
            vec![
                turn_started(0),
                actions_requested_tool("c1", "get_weather", serde_json::json!({})),
                action_result_tool("c1", "get_weather", serde_json::json!({})),
                actions_requested_tool("c2", "get_weather", serde_json::json!({})),
                action_result_tool("c2", "get_weather", serde_json::json!({})),
                turn_completed(0),
            ],
            EvalOutcome::Completed,
        );
        let error = turn
            .require_tool_call("get_weather", ToolCallMatchOptions::default())
            .unwrap_err();
        assert!(matches!(error, EvalAbort::RequirementFailed));
    }

    #[test]
    fn formats_an_input_request_filter_for_the_diagnostic() {
        let filter = InputRequestMatchOptions {
            tool_name: Some("delete_file".to_string()),
            ..InputRequestMatchOptions::default()
        };
        assert_eq!(
            format_input_request_filter(&filter),
            "{toolName: \"delete_file\"}"
        );
    }
}
