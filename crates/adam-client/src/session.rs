//! One fixed, ID-addressed conversation with an eve agent (`client/session.ts`).

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use adam_protocol::input::InputResponse;
use adam_protocol::json::JsonObject;
use adam_protocol::message::{EVE_SESSION_ID_HEADER, StreamEvent, StreamEventBody};
use adam_protocol::routes::{
    EVE_SESSION_ROUTE_PATH, create_eve_session_route_path, create_eve_session_stream_route_path,
};
use adam_protocol::user_content::UserContent;
use bytes::Bytes;
use futures::StreamExt;

use crate::cancel::CancelSignal;
use crate::client::SessionContext;
use crate::client_error::ClientError;
use crate::message_response::{EventStream, MessageResponse, ResumedTurn};
use crate::open_stream::{
    CaughtUpCallback, FollowStreamInput, HeaderResolver, OpenStreamError, ReconnectPolicyResolver,
    StreamReconnectPolicy, follow_stream_iterable,
};
use crate::session_controls::{
    CancelOptions, EndOptions, ResetOptions, SessionControlError, cancel_client_session,
    clear_client_session, compact_client_session, end_client_session, reset_client_session,
};
use crate::transport::TransportRequest;
use crate::types::{
    ClientSessionState, CreateSessionOptions, FollowSessionOptions, RespondTurnOptions,
    SendTurnOptions, SendTurnPayload, SessionSnapshot, StreamOptions,
};

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error(transparent)]
    Control(#[from] SessionControlError),
    #[error("{0}")]
    Invalid(String),
}

/// Parameters for opening one connection of this session's durable event stream.
#[derive(Default)]
struct ReadStreamParams {
    start_index: i64,
    follow: Option<bool>,
    headers: Vec<(String, String)>,
    stream_reconnect_policy: Option<StreamReconnectPolicy>,
    signal: Option<CancelSignal>,
    on_caught_up: Option<CaughtUpCallback>,
    resolve_reconnect_policy: Option<ReconnectPolicyResolver>,
    resolve_headers: Option<crate::types::PerRequestHeadersResolver>,
    keep_alive: bool,
}

/// One fixed, ID-addressed conversation with an eve agent.
#[derive(Clone)]
pub struct ClientSession {
    context: SessionContext,
    session_id: String,
    stream_index: Arc<AtomicI64>,
}

impl ClientSession {
    pub(crate) fn from_state(context: SessionContext, state: ClientSessionState) -> Self {
        Self {
            context,
            session_id: state.session_id,
            stream_index: Arc::new(AtomicI64::new(state.stream_index)),
        }
    }

    /// Creates a session and starts its first turn with a message.
    pub async fn create(
        context: SessionContext,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<(MessageResponse, ClientSession), SessionError> {
        let payload = SendTurnPayload::Message { message, options };
        let response = post_turn(&context, EVE_SESSION_ROUTE_PATH, &payload, true).await?;
        let accepted = read_accepted_message(response, None).await?;
        let session = Self::from_state(
            context,
            ClientSessionState {
                session_id: accepted.session_id,
                stream_index: 0,
            },
        );
        let message_response = session.message_response(0, &payload, accepted.delivery_id);
        Ok((message_response, session))
    }

    /// Creates a conversation session before its first turn.
    pub async fn prewarm(
        context: SessionContext,
        options: CreateSessionOptions,
    ) -> Result<ClientSession, SessionError> {
        let headers = context.resolve_headers(options.headers).await;
        let mut request = TransportRequest::post(crate::url::create_client_url(
            &context.host,
            EVE_SESSION_ROUTE_PATH,
            None,
        ))
        .headers(headers)
        .redirect(context.redirect);
        if let Some(signal) = options.signal {
            request = request.signal(signal);
        }
        let response = context.transport.send(request).await?;
        if !(200..300).contains(&response.status) {
            let status = response.status;
            let response_headers = response.headers.clone();
            let text = response.text().await?;
            return Err(ClientError::new(status, text, response_headers).into());
        }
        let accepted = read_accepted_message(response, None).await?;
        Ok(Self::from_state(
            context,
            ClientSessionState {
                session_id: accepted.session_id,
                stream_index: 0,
            },
        ))
    }

    /// Current fixed session identity and durable stream cursor.
    pub fn state(&self) -> ClientSessionState {
        ClientSessionState {
            session_id: self.session_id.clone(),
            stream_index: self.stream_index.load(Ordering::SeqCst),
        }
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// Reads a finite prefix through the durable tail without advancing this handle.
    pub async fn snapshot(
        &self,
        signal: Option<CancelSignal>,
    ) -> Result<SessionSnapshot, OpenStreamError> {
        // eve's `signal.throwIfAborted()` before and after the read: the follower itself ends
        // quietly on abort, so an aborted snapshot must not pass for a complete one.
        let aborted =
            |signal: &Option<CancelSignal>| signal.as_ref().is_some_and(CancelSignal::is_cancelled);
        if aborted(&signal) {
            return Err(OpenStreamError::Aborted);
        }
        let mut events = Vec::new();
        let stream = self.read_stream(ReadStreamParams {
            start_index: 0,
            follow: Some(false),
            signal: signal.clone(),
            ..Default::default()
        });
        futures::pin_mut!(stream);
        while let Some(event) = stream.next().await {
            events.push(event?);
        }
        if aborted(&signal) {
            return Err(OpenStreamError::Aborted);
        }
        let count = events.len() as i64;
        Ok(SessionSnapshot {
            events,
            session: ClientSessionState {
                session_id: self.session_id.clone(),
                stream_index: count,
            },
        })
    }

    /// Sends a message to this exact session ID.
    pub async fn send(
        &self,
        message: UserContent,
        options: SendTurnOptions,
    ) -> Result<MessageResponse, SessionError> {
        self.send_internal(SendTurnPayload::Message { message, options }, true)
            .await
    }

    /// Answers pending input requests on this exact session ID.
    pub async fn respond(
        &self,
        input_responses: Vec<InputResponse>,
        options: RespondTurnOptions,
    ) -> Result<MessageResponse, SessionError> {
        if input_responses.is_empty() {
            return Err(SessionError::Invalid(
                "ClientSession.respond() requires at least one input response.".into(),
            ));
        }
        self.send_internal(
            SendTurnPayload::InputResponses {
                input_responses,
                options,
            },
            false,
        )
        .await
    }

    async fn send_internal(
        &self,
        payload: SendTurnPayload,
        retry_session_not_ready: bool,
    ) -> Result<MessageResponse, SessionError> {
        let initial_stream_index = self.stream_index.load(Ordering::SeqCst);
        let path = create_eve_session_route_path(&self.session_id);
        let response = if retry_session_not_ready {
            post_session_send(&self.context, &path, &payload).await?
        } else {
            post_turn(&self.context, &path, &payload, false).await?
        };
        let accepted = read_accepted_message(response, Some(&self.session_id)).await?;
        if accepted.session_id != self.session_id {
            return Err(SessionError::Invalid(
                "Message route returned a different session id.".into(),
            ));
        }
        let has_message = matches!(&payload, SendTurnPayload::Message { .. });
        if has_message && accepted.delivery_id.is_none() {
            return Err(SessionError::Invalid(
                "Message route did not return a delivery id. Update the server before sending with this client.".into(),
            ));
        }
        Ok(self.message_response(initial_stream_index, &payload, accepted.delivery_id))
    }

    /// Requests cooperative cancellation of this session's active turn and optionally its tasks.
    pub async fn cancel(
        &self,
        options: Option<CancelOptions>,
    ) -> Result<adam_protocol::command_results::CancelTurnResult, SessionControlError> {
        cancel_client_session(&self.context, &self.session_id, options).await
    }

    /// Queues removal of this session's durable model-message history.
    pub async fn clear(
        &self,
    ) -> Result<adam_protocol::command_results::SessionMaintenanceResult, SessionControlError> {
        clear_client_session(&self.context, &self.session_id).await
    }

    pub(crate) async fn clear_with_signal(
        &self,
        signal: Option<CancelSignal>,
    ) -> Result<adam_protocol::command_results::SessionMaintenanceResult, SessionControlError> {
        crate::session_controls::clear_client_session_with_signal(
            &self.context,
            &self.session_id,
            signal,
        )
        .await
    }

    /// Queues context compaction without sending model input.
    pub async fn compact(
        &self,
    ) -> Result<adam_protocol::command_results::SessionMaintenanceResult, SessionControlError> {
        compact_client_session(&self.context, &self.session_id).await
    }

    pub(crate) async fn compact_with_signal(
        &self,
        signal: Option<CancelSignal>,
    ) -> Result<adam_protocol::command_results::SessionMaintenanceResult, SessionControlError> {
        crate::session_controls::compact_client_session_with_signal(
            &self.context,
            &self.session_id,
            signal,
        )
        .await
    }

    /// Terminally retires this exact session ID. The handle and cursor stay pinned to it.
    pub async fn end(
        &self,
        options: Option<EndOptions>,
    ) -> Result<adam_protocol::EndSessionResult, SessionControlError> {
        end_client_session(&self.context, &self.session_id, options).await
    }

    /// Compatibility retirement operation for the reset route; keeps this exact ID.
    pub async fn reset(
        &self,
        options: Option<ResetOptions>,
    ) -> Result<adam_protocol::command_results::ResetSessionResult, SessionControlError> {
        reset_client_session(&self.context, &self.session_id, options).await
    }

    /// Opens this session's durable event stream from its stored cursor.
    pub fn stream(&self, options: StreamOptions) -> Result<EventStream, OpenStreamError> {
        let start_index = options
            .start_index
            .unwrap_or_else(|| self.stream_index.load(Ordering::SeqCst));
        if options.follow == Some(false) && start_index < 0 {
            return Err(OpenStreamError::NegativeStartIndexWithoutFollow);
        }
        Ok(self.stream_and_advance(ReadStreamParams {
            start_index,
            follow: options.follow,
            stream_reconnect_policy: options.stream_reconnect_policy,
            signal: options.signal,
            ..Default::default()
        }))
    }

    /// Follows continuously while a frontend store owns the session (`client/session.ts::followClientSession`).
    pub(crate) fn follow(&self, options: FollowSessionOptions) -> EventStream {
        let start_index = options
            .start_index
            .unwrap_or_else(|| self.stream_index.load(Ordering::SeqCst));
        self.stream_and_advance(ReadStreamParams {
            start_index,
            follow: options.follow,
            headers: options.headers.unwrap_or_default(),
            stream_reconnect_policy: options.stream_reconnect_policy,
            signal: options.signal,
            on_caught_up: options.on_caught_up,
            resolve_reconnect_policy: options.resolve_reconnect_policy,
            resolve_headers: options.resolve_headers,
            keep_alive: true,
        })
    }

    fn stream_and_advance(&self, params: ReadStreamParams) -> EventStream {
        let start_index = params.start_index;
        let stream_index = self.stream_index.clone();
        let inner = self.read_stream(params);
        Box::pin(async_stream::try_stream! {
            futures::pin_mut!(inner);
            let mut count: i64 = 0;
            while let Some(event) = inner.next().await {
                let event = event?;
                count += 1;
                if start_index >= 0 {
                    stream_index.fetch_max(start_index + count, Ordering::SeqCst);
                }
                yield event;
            }
        })
    }

    fn read_stream(
        &self,
        params: ReadStreamParams,
    ) -> impl futures::Stream<Item = Result<StreamEvent, OpenStreamError>> + Send + 'static {
        let context = self.context.clone();
        let route_path = create_eve_session_stream_route_path(&self.session_id);
        let headers = params.headers;
        let per_request = params.resolve_headers;
        let resolve_headers: HeaderResolver = Arc::new(move || {
            let context = context.clone();
            let headers = per_request
                .as_ref()
                .and_then(|resolve| resolve())
                .unwrap_or_else(|| headers.clone());
            Box::pin(async move { context.resolve_headers(Some(headers)).await })
        });
        follow_stream_iterable(
            FollowStreamInput {
                host: self.context.host.clone(),
                route_path,
                start_index: params.start_index,
                follow: params.follow,
                keep_alive: params.keep_alive,
                resolve_headers,
                redirect: self.context.redirect,
                signal: params.signal,
                stream_reconnect_policy: params.stream_reconnect_policy,
                resolve_reconnect_policy: params.resolve_reconnect_policy,
                on_caught_up: params.on_caught_up,
                stream_read_idle_timeout_ms: None,
            },
            self.context.transport.clone(),
            self.context.sleeper.clone(),
        )
    }

    fn message_response(
        &self,
        initial_stream_index: i64,
        payload: &SendTurnPayload,
        delivery_id: Option<String>,
    ) -> MessageResponse {
        let options = payload.options().clone();
        let resumed_turn = (matches!(payload, SendTurnPayload::InputResponses { .. })
            && delivery_id.is_some())
        .then(|| Arc::new(ResumedTurn::default()));
        let resumed_for_stream = resumed_turn.clone();
        let session_for_stream = self.clone();
        let delivery_id_for_stream = delivery_id.clone();
        let create_stream = Arc::new(move |source: Option<EventStream>| -> EventStream {
            session_for_stream.create_event_stream(
                initial_stream_index,
                options.clone(),
                delivery_id_for_stream.clone(),
                source,
                resumed_for_stream.clone(),
            )
        });
        let session_for_cancel = self.clone();
        let cancel_turn = Arc::new(move |turn_id: String| {
            let session = session_for_cancel.clone();
            Box::pin(async move {
                session
                    .cancel(Some(CancelOptions {
                        signal: None,
                        tasks: None,
                        turn_id: Some(turn_id),
                    }))
                    .await
            })
                as futures::future::BoxFuture<
                    'static,
                    Result<adam_protocol::command_results::CancelTurnResult, SessionControlError>,
                >
        });
        MessageResponse::new_with_turn_resume(
            self.session_id.clone(),
            delivery_id,
            cancel_turn,
            create_stream,
            resumed_turn,
        )
    }

    /// Builds the turn-boundary-gated event stream backing one [`MessageResponse`]
    /// (`client/session.ts`'s private `#createEventStream`).
    ///
    /// `source`, when given, is read instead of opening a new connection — the
    /// `consumeMessageResponse(response, source)` path eve's `EveAgentStore` uses so a turn's
    /// response and the store's live session stream share one connection (see
    /// [`crate::message_response::MessageResponse::consume`]).
    fn create_event_stream(
        &self,
        initial_stream_index: i64,
        options: SendTurnOptions,
        delivery_id: Option<String>,
        source: Option<EventStream>,
        resumed_turn: Option<Arc<ResumedTurn>>,
    ) -> EventStream {
        let stream_index = self.stream_index.clone();
        let prefix: Option<EventStream> = resumed_turn.as_ref().map(|_| {
            Box::pin(self.read_stream(ReadStreamParams {
                start_index: 0,
                follow: Some(false),
                headers: options.headers.clone().unwrap_or_default(),
                signal: options.signal.clone(),
                stream_reconnect_policy: options.stream_reconnect_policy.clone(),
                ..Default::default()
            })) as EventStream
        });
        let inner: EventStream = match source {
            Some(source) => source,
            None => Box::pin(self.read_stream(ReadStreamParams {
                start_index: initial_stream_index,
                keep_alive: true,
                headers: options.headers.clone().unwrap_or_default(),
                stream_reconnect_policy: options.stream_reconnect_policy.clone(),
                signal: options.signal.clone(),
                ..Default::default()
            })),
        };
        Box::pin(async_stream::try_stream! {
            if let Some(prefix) = prefix {
                resumed_turn.as_ref().expect("answer prefix has its turn verifier")
                    .initialize(prefix).await?;
            }
            futures::pin_mut!(inner);
            let mut event_count: i64 = 0;
            let mut started = delivery_id.is_none();
            let mut reached_boundary = false;
            let mut pending_authorizations = std::collections::BTreeSet::new();
            while let Some(event) = inner.next().await {
                let event = event?;
                event_count += 1;
                if let Some(resumed) = &resumed_turn {
                    resumed.retire(&event)?;
                }
                // eve advances the cursor in a `finally`; a dropped Rust generator never resumes
                // past its `yield`, so advance per event before handing it out.
                stream_index.fetch_max(initial_stream_index + event_count, Ordering::SeqCst);
                if let Some(delivery_id) = &delivery_id {
                    let matches = event.meta.as_ref().and_then(|m| m.delivery_ids.as_ref()).is_some_and(|ids| ids.contains(delivery_id));
                    let terminal = matches!(event.body, StreamEventBody::SessionFailed(_) | StreamEventBody::SessionCompleted);
                    if !matches && terminal && (!started || matches!(event.body, StreamEventBody::SessionCompleted)) {
                        Err(OpenStreamError::Other("The session ended before the accepted message reached its turn boundary.".into()))?;
                    }
                    if !started && !matches {
                        continue;
                    }
                    if !terminal && event.meta.as_ref().and_then(|m| m.delivery_ids.as_ref()).is_some() && !matches {
                        continue;
                    }
                    started = true;
                }
                crate::session_utils::update_pending_authorizations(&mut pending_authorizations, &event);
                reached_boundary = event.is_current_turn_boundary_event()
                    && (!matches!(event.body, StreamEventBody::SessionWaiting(_)) || pending_authorizations.is_empty());
                yield event;
                if reached_boundary {
                    break;
                }
            }
            if delivery_id.is_some() && !reached_boundary {
                Err(OpenStreamError::Other("The response stream ended before the accepted message reached its turn boundary.".into()))?;
            }
        })
    }
}

struct Accepted {
    session_id: String,
    delivery_id: Option<String>,
}

async fn read_accepted_message(
    response: crate::transport::TransportResponse,
    expected: Option<&str>,
) -> Result<Accepted, SessionError> {
    let header_session_id = response.header(EVE_SESSION_ID_HEADER).map(str::to_string);
    let text = response.text().await?;
    let value: serde_json::Value = serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
    let session_id = value
        .get("sessionId")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| {
            header_session_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .or_else(|| expected.map(str::to_string));
    let Some(session_id) = session_id else {
        return Err(SessionError::Invalid(
            "Message route did not return a session id.".into(),
        ));
    };
    let delivery_id = value
        .get("deliveryId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok(Accepted {
        session_id,
        delivery_id,
    })
}

async fn post_session_send(
    context: &SessionContext,
    path: &str,
    input: &SendTurnPayload,
) -> Result<crate::transport::TransportResponse, SessionError> {
    const BASE_DELAY_MS: u64 = 250;
    const MAX_DELAY_MS: u64 = 2_000;
    const READY_TIMEOUT_MS: u64 = 20_000;

    // Wall-clock deadline (`Date.now() + timeout` in eve's client), read through the injected
    // clock so this retry loop is deterministic under `FakeSleeper` in tests.
    let deadline = context.sleeper.now_millis() + READY_TIMEOUT_MS;
    let mut delay_ms = BASE_DELAY_MS;
    loop {
        match post_turn(context, path, input, false).await {
            Ok(response) => return Ok(response),
            Err(SessionError::Client(error))
                if error.status == 409 && error.code.as_deref() == Some("session_not_ready") =>
            {
                let now = context.sleeper.now_millis();
                if now >= deadline {
                    return Err(SessionError::Client(error));
                }
                let wait_ms = delay_ms.min(deadline - now).max(1);
                // eve's `sleep(ms, signal)`: aborting the send ends the backoff at once.
                let sleep = context.sleeper.sleep(Duration::from_millis(wait_ms));
                match &input.options().signal {
                    Some(signal) => {
                        futures::pin_mut!(sleep);
                        let cancelled = signal.cancelled();
                        futures::pin_mut!(cancelled);
                        futures::future::select(sleep, cancelled).await;
                    }
                    None => sleep.await,
                }
            }
            Err(other) => return Err(other),
        }
        if input
            .options()
            .signal
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
        {
            return Err(crate::transport::TransportError::Aborted.into());
        }
        delay_ms = (delay_ms * 2).min(MAX_DELAY_MS);
    }
}

async fn post_turn(
    context: &SessionContext,
    path: &str,
    input: &SendTurnPayload,
    require_message: bool,
) -> Result<crate::transport::TransportResponse, SessionError> {
    let Some(body) = create_message_body(input, require_message) else {
        return Err(SessionError::Invalid(if require_message {
            "Creating a session requires a non-empty message.".into()
        } else {
            "A session turn requires a non-empty message or inputResponses.".into()
        }));
    };
    let mut headers = context
        .resolve_headers(input.options().headers.clone())
        .await;
    headers.push(("content-type".to_string(), "application/json".to_string()));
    let mut request =
        TransportRequest::post(crate::url::create_client_url(&context.host, path, None))
            .headers(headers)
            .redirect(context.redirect)
            .body(Bytes::from(
                serde_json::to_vec(&serde_json::Value::Object(body)).unwrap(),
            ));
    if let Some(signal) = input.options().signal.clone() {
        request = request.signal(signal);
    }
    let response = context.transport.send(request).await?;
    if !(200..300).contains(&response.status) {
        let status = response.status;
        let response_headers = response.headers.clone();
        let text = response.text().await?;
        return Err(ClientError::new(status, text, response_headers).into());
    }
    Ok(response)
}

fn create_message_body(input: &SendTurnPayload, require_message: bool) -> Option<JsonObject> {
    let mut body = JsonObject::new();
    match input {
        SendTurnPayload::Message { message, options } => {
            body.insert(
                "message".to_string(),
                serde_json::to_value(message).unwrap(),
            );
            if !require_message && let Some(policy) = options.turn_policy {
                body.insert(
                    "turnPolicy".to_string(),
                    serde_json::Value::String(policy.as_str().to_string()),
                );
            }
            if let Some(policy) = options.task_delivery_policy {
                body.insert(
                    "taskDeliveryPolicy".to_string(),
                    serde_json::to_value(policy).unwrap(),
                );
            }
            insert_shared(&mut body, options);
        }
        SendTurnPayload::InputResponses {
            input_responses,
            options,
        } => {
            if input_responses.is_empty() {
                return None;
            }
            body.insert(
                "inputResponses".to_string(),
                serde_json::to_value(input_responses).unwrap(),
            );
            insert_shared(&mut body, options);
        }
    }
    if require_message && !body.contains_key("message") {
        return None;
    }
    if !body.contains_key("message") && !body.contains_key("inputResponses") {
        return None;
    }
    Some(body)
}

fn insert_shared(body: &mut JsonObject, options: &SendTurnOptions) {
    if let Some(context) = &options.client_context {
        body.insert(
            "clientContext".to_string(),
            serde_json::to_value(context).unwrap(),
        );
    }
    if let Some(schema) = &options.output_schema {
        body.insert(
            "outputSchema".to_string(),
            serde_json::Value::Object(schema.clone()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::SessionContext;
    use crate::clock::TokioSleeper;
    use crate::transport::{ScriptedResponse, ScriptedTransport};

    fn context(transport: ScriptedTransport) -> SessionContext {
        let transport: Arc<dyn crate::transport::HttpTransport> = Arc::new(transport);
        crate::client::build_session_context(
            "https://agent.example.com".to_string(),
            crate::transport::RedirectPolicy::default(),
            transport,
            Arc::new(TokioSleeper),
            None,
            None,
        )
    }

    #[tokio::test]
    async fn create_sends_a_message_and_streams_the_turn_to_its_boundary() {
        let transport = ScriptedTransport::with_handler(|request| {
            if request.url.contains("/eve/v1/session") && !request.url.contains("/stream") {
                ScriptedResponse::json(
                    200,
                    serde_json::json!({"sessionId": "sess_1", "deliveryId": "delivery_1"}),
                )
            } else {
                ScriptedResponse::ndjson(
                    200,
                    vec![("x-eve-stream-version".into(), "25".into())],
                    vec![
                        r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a","deliveryIds":["delivery_1"]}}"#,
                        r#"{"type":"message.completed","data":{"finishReason":"stop","message":"hi","sequence":2,"stepIndex":0,"turnId":"t1"},"meta":{"at":"b","deliveryIds":["delivery_1"]}}"#,
                        r#"{"type":"session.completed","meta":{"at":"c","deliveryIds":["delivery_1"]}}"#,
                    ],
                )
            }
        });
        let ctx = context(transport);
        let (response, session) = ClientSession::create(
            ctx,
            UserContent::Text("hi".into()),
            SendTurnOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(response.session_id, "sess_1");
        assert_eq!(session.session_id(), "sess_1");
        let mut events = response.events();
        let mut count = 0;
        while let Some(event) = events.next().await {
            event.unwrap();
            count += 1;
        }
        assert_eq!(count, 3);
        assert_eq!(session.state().stream_index, 3);
    }

    #[tokio::test]
    async fn a_consumer_that_stops_at_the_boundary_still_advances_the_stream_index() {
        let transport = ScriptedTransport::with_handler(|request| {
            if request.url.contains("/eve/v1/session") && !request.url.contains("/stream") {
                ScriptedResponse::json(
                    200,
                    serde_json::json!({"sessionId": "sess_1", "deliveryId": "delivery_1"}),
                )
            } else {
                ScriptedResponse::ndjson(
                    200,
                    vec![("x-eve-stream-version".into(), "25".into())],
                    vec![
                        r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a","deliveryIds":["delivery_1"]}}"#,
                        r#"{"type":"message.completed","data":{"finishReason":"stop","message":"hi","sequence":2,"stepIndex":0,"turnId":"t1"},"meta":{"at":"b","deliveryIds":["delivery_1"]}}"#,
                        r#"{"type":"session.completed","meta":{"at":"c","deliveryIds":["delivery_1"]}}"#,
                    ],
                )
            }
        });
        let (response, session) = ClientSession::create(
            context(transport),
            UserContent::Text("hi".into()),
            SendTurnOptions::default(),
        )
        .await
        .unwrap();
        let mut events = response.events();
        // Like eve's `for await ... break`, stop at the boundary and drop the iterator without
        // polling it to completion: the cursor must still cover every consumed event.
        while let Some(event) = events.next().await {
            if event.unwrap().is_current_turn_boundary_event() {
                break;
            }
        }
        drop(events);
        assert_eq!(session.state().stream_index, 3);
    }

    mod response_delivery;
}
