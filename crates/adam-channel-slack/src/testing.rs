//! Shared test harness for the Slack channel's unit tests.
//!
//! eve's `slackChannel.test.ts` stubs the global `fetch` and hand-rolls a `from` /
//! `resolveSession` / `waitUntil` triple around the compiled channel's POST route. adam has no
//! ambient `fetch`, so the equivalents here point the channel's own transport at a
//! [`wiremock::MockServer`] and drive the route through a [`FakeRuntime`] that records every
//! `create_session` / `dispatch_continuation` the channel performs.

// Harness helpers are shared by several modules' `mod tests`; not every one is used by all of
// them, and an unused helper here is not a defect.
#![allow(dead_code)]

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use adam_channel::activity_renderer::ChannelActivityRenderer;
use adam_channel::adapter::ChannelAdapter;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::compiled_channel::CompiledChannel;
use adam_channel::cross_channel_receive::CrossChannelToFn;
use adam_channel::define_channel::ChannelContext;
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::route_context::TypeMap;
use adam_channel::routes::{RouteDefinition, RouteHandlerArgs, WaitUntilFn};
use adam_channel::runtime::{
    EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_context::keys::{
    AUTH_KEY, CONTINUATION_TOKEN_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession,
};
use adam_context::{ContextContainer, share};
use adam_definitions::channel::ChannelMethod;
use adam_definitions::context::SessionContext;
use adam_protocol::{
    GetEventStreamOptions, JsonObject, JsonValue, SendCommand, SessionAuth, SessionCommand,
    SessionCommandResult, SessionSendCommandResult, SessionTurn,
};
use futures::StreamExt;
use http::Method;
use parking_lot::Mutex;
use url::Url;
use wiremock::MockServer;

use crate::api::SlackTransport;
use crate::chat_adapter_slack::webhook::sign_slack_request;
use crate::clock::{FixedClock, SharedClock};
use crate::env::{MapEnv, map_env};
use crate::slack_channel::{SlackChannel, SlackChannelContext, SlackChannelState};
use crate::{BoxError, BoxFuture};

/// The signing secret every harness-built request is signed with.
pub const SIGNING_SECRET: &str = "test-signing-secret";
/// The fixed wall-clock instant the harness pins, so signature skew is deterministic.
pub const FIXED_NOW_SECONDS: i64 = 1_700_000_000;

/// A clock frozen at [`FIXED_NOW_SECONDS`].
pub fn fixed_clock() -> SharedClock {
    Arc::new(FixedClock(
        chrono::DateTime::from_timestamp(FIXED_NOW_SECONDS, 0).expect("valid timestamp"),
    ))
}

/// A transport pointed at `server`, with an empty environment so no ambient `SLACK_*` variable
/// leaks into a test.
pub fn test_transport(server: &MockServer) -> SlackTransport {
    SlackTransport::default()
        .with_base_url(format!("{}/api", server.uri()))
        .with_env(map_env(MapEnv::new()))
        .with_sleeper(Arc::new(crate::clock::RecordingSleeper::new()))
}

/// Signs `body` the way Slack does and builds the inbound request.
pub fn signed_request(body: &str, content_type: &str) -> ChannelRequest {
    signed_request_with(body, content_type, FIXED_NOW_SECONDS, SIGNING_SECRET)
}

/// [`signed_request`] with an explicit timestamp and secret.
pub fn signed_request_with(
    body: &str,
    content_type: &str,
    timestamp: i64,
    signing_secret: &str,
) -> ChannelRequest {
    let timestamp = timestamp.to_string();
    let signature = sign_slack_request(signing_secret, &timestamp, body);
    ChannelRequest::new(
        Method::POST,
        Url::parse("https://example.com/eve/v1/slack").expect("valid url"),
    )
    .with_header("content-type", content_type)
    .with_header("x-slack-request-timestamp", &timestamp)
    .with_header("x-slack-signature", &signature)
    .with_body(body.as_bytes().to_vec())
}

/// A signed Slack Events API request.
pub fn signed_event_request(body: &str) -> ChannelRequest {
    signed_request(body, "application/json")
}

/// A signed Slack interactivity request carrying `payload=<json>`.
pub fn signed_interaction_request(payload: &JsonValue) -> ChannelRequest {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("payload", &payload.to_string())
        .finish();
    signed_request(&body, "application/x-www-form-urlencoded")
}

/// A signed Slack slash-command request.
pub fn signed_slash_command_request(fields: &[(&str, &str)]) -> ChannelRequest {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in fields {
        serializer.append_pair(key, value);
    }
    signed_request(&serializer.finish(), "application/x-www-form-urlencoded")
}

/// One delivery the channel routed through `from(address)`.
#[derive(Clone, Debug)]
pub struct ObservedDelivery {
    /// Continuation address the delivery targeted.
    pub address: String,
    /// The `SendCommand` the channel produced.
    pub command: SendCommand,
}

type SendOutcome = fn() -> Result<SessionSendCommandResult, BoxError>;
type CancelOutcome = fn() -> Result<adam_protocol::CancelTurnResult, BoxError>;

/// A [`Runtime`] that records every session creation and continuation dispatch.
#[derive(Default)]
pub struct FakeRuntime {
    /// Continuation tokens treated as owned by a live session.
    pub known: Mutex<HashSet<String>>,
    /// Every `create_session` call.
    pub create_calls: Mutex<Vec<RunInput>>,
    /// Every `dispatch_continuation` call.
    pub dispatch_calls: Mutex<Vec<(String, SessionCommand)>>,
    /// Continuations that resolve to an existing session.
    pub resolved: Mutex<HashSet<String>>,
    /// Overrides the native send admission after recording the exact caller and payload.
    pub send_outcome: Option<SendOutcome>,
    /// Overrides cancellation admission for signed sign-in controls.
    pub cancel_outcome: Option<CancelOutcome>,
    next_id: AtomicU64,
}

#[async_trait::async_trait]
impl Runtime for FakeRuntime {
    fn supports_delivery_publication(&self) -> bool {
        true
    }

    async fn create_delivery(
        &self,
        input: RunInput,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        self.create_calls.lock().push(input);
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let session_id = format!("sess_{id}");
        Ok(adam_channel::delivery::AcceptedCommand {
            receipt: adam_protocol::DeliveryReceipt {
                session_id,
                delivery_id: "fixture-delivery".into(),
            },
            acknowledgement: None,
        })
    }

    /// Proactive sends to a known thread are receipt-bound deliveries to the pinned session;
    /// record them with the continuation dispatches so tests see every send the same way.
    async fn dispatch_delivery_session(
        &self,
        session_id: &str,
        command: adam_channel::delivery::DeliveryCommand,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        if let adam_channel::delivery::DeliveryCommand::Send(send)
        | adam_channel::delivery::DeliveryCommand::Respond(send) = &command
        {
            self.dispatch_calls
                .lock()
                .push((session_id.to_string(), SessionCommand::Send(send.clone())));
        }
        Ok(adam_channel::delivery::AcceptedCommand {
            receipt: adam_protocol::DeliveryReceipt {
                session_id: session_id.to_string(),
                delivery_id: "fixture-delivery".into(),
            },
            acknowledgement: None,
        })
    }

    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        self.create_calls.lock().push(input);
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        Ok(RunHandle {
            session_id: format!("sess_{id}"),
            events: futures::stream::empty().boxed() as EventStream,
        })
    }

    async fn dispatch_continuation(
        &self,
        continuation_token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.dispatch_calls
            .lock()
            .push((continuation_token.to_string(), command.clone()));
        if matches!(command, SessionCommand::Cancel(_))
            && let Some(outcome) = self.cancel_outcome
        {
            return outcome().map(SessionCommandResult::Cancel);
        }
        if let Some(outcome) = self.send_outcome {
            return outcome().map(SessionCommandResult::Send);
        }
        if self.known.lock().contains(continuation_token) {
            return Ok(match command {
                SessionCommand::Send(_) => {
                    SessionCommandResult::Send(SessionSendCommandResult::Accepted {
                        receipt: None,
                        session_id: "existing-session".to_string(),
                        delivery_id: None,
                    })
                }
                _ => SessionCommandResult::Send(SessionSendCommandResult::Accepted {
                    receipt: None,
                    session_id: "existing-session".to_string(),
                    delivery_id: None,
                }),
            });
        }
        Ok(SessionCommandResult::Send(
            SessionSendCommandResult::SessionNotActive {
                retryable: Some(false),
            },
        ))
    }

    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("FakeRuntime does not support dispatch_session".into())
    }

    async fn resolve_continuation(
        &self,
        continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        if self.resolved.lock().contains(continuation_token) {
            return Ok(Some(ResolvedContinuation {
                session_id: "existing-session".to_string(),
            }));
        }
        Ok(None)
    }

    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        Err("FakeRuntime does not support get_event_stream".into())
    }

    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        Err("FakeRuntime does not support get_stream_tail_index".into())
    }
}

impl FakeRuntime {
    /// Supplies a native cancellation result without creating a session.
    pub fn with_cancel_outcome(outcome: CancelOutcome) -> Self {
        Self {
            cancel_outcome: Some(outcome),
            ..Self::default()
        }
    }

    /// A native admission outcome for signed interaction tests.
    pub fn with_send_outcome(outcome: SendOutcome) -> Self {
        Self {
            send_outcome: Some(outcome),
            ..Self::default()
        }
    }

    /// Every `create_session` whose input carried a Slack adapter state, in call order.
    pub fn created_states(&self) -> Vec<JsonObject> {
        self.create_calls
            .lock()
            .iter()
            .map(|input| input.adapter.state.clone().unwrap_or_default())
            .collect()
    }

    /// Typed view of [`Self::created_states`].
    pub fn created_slack_states(&self) -> Vec<SlackChannelState> {
        self.created_states()
            .iter()
            .map(SlackChannelState::from_json_object)
            .collect()
    }
}

/// The outcome of one route invocation, with every detached task already drained.
pub struct FiredPost {
    /// The route's response.
    pub response: ChannelResponse,
    /// The runtime the route talked to.
    pub runtime: Arc<FakeRuntime>,
}

/// Invokes the channel's POST route and drains every `wait_until` task it scheduled.
pub async fn fire_post(channel: &SlackChannel, request: ChannelRequest) -> FiredPost {
    fire_post_with(channel, request, &[]).await
}

/// [`fire_post`] with a set of continuation tokens treated as owned by a live session.
pub async fn fire_post_with(
    channel: &SlackChannel,
    request: ChannelRequest,
    known_tokens: &[&str],
) -> FiredPost {
    let runtime = Arc::new(FakeRuntime::default());
    for token in known_tokens {
        runtime.known.lock().insert(format!("slack:{token}"));
        runtime.resolved.lock().insert(format!("slack:{token}"));
    }
    fire_post_with_runtime(channel, request, runtime).await
}

/// Signed route with an explicit native admission fixture.
pub async fn fire_post_with_runtime(
    channel: &SlackChannel,
    request: ChannelRequest,
    runtime: Arc<FakeRuntime>,
) -> FiredPost {
    let receive_ctx = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: channel.adapter.clone(),
        channel_name: "slack".to_string(),
        metadata: None,
        runtime: runtime.clone() as SharedRuntime,
        turn_policy: channel.turn_policy,
    });
    let attach_session = create_attach_session_fn(
        runtime.clone() as SharedRuntime,
        SessionHandleMetadata::default(),
    );
    let to: CrossChannelToFn = Arc::new(|_, _| Err("not supported in test".into()));
    let pending: Arc<Mutex<Vec<BoxFuture<'static, ()>>>> = Arc::new(Mutex::new(Vec::new()));
    let wait_until: WaitUntilFn = {
        let pending = pending.clone();
        Arc::new(move |task| pending.lock().push(task))
    };

    let handler = channel
        .routes
        .iter()
        .find_map(|route| match route {
            RouteDefinition::Http(http) if http.method == ChannelMethod::Post => {
                Some(http.handler.clone())
            }
            _ => None,
        })
        .expect("slack channel should define a POST route");

    let args = RouteHandlerArgs {
        from: receive_ctx.from.clone(),
        resolve_session: receive_ctx.resolve_session.clone(),
        attach_session,
        to,
        params: Default::default(),
        wait_until,
        request_ip: None,
        extensions: TypeMap::default(),
    };
    let response = handler(request, args)
        .await
        .expect("route handler should not error");

    loop {
        let tasks: Vec<BoxFuture<'static, ()>> = pending.lock().drain(..).collect();
        if tasks.is_empty() {
            break;
        }
        for task in tasks {
            task.await;
        }
    }

    FiredPost { response, runtime }
}

/// The compiled channel's adapter with `patch` merged into its state (`withState`).
pub fn with_state(channel: &SlackChannel, patch: JsonValue) -> ChannelAdapter {
    let patch = patch.as_object().cloned().unwrap_or_default();
    channel.adapter.merge_state(&patch)
}

/// Builds the `(channel context, session context)` pair the event handlers receive, with `state`
/// as the live adapter state.
pub fn test_channel_context(
    state: JsonValue,
    transport: SlackTransport,
    continuation_token: &str,
) -> (ChannelContext<SlackChannelContext>, Arc<dyn SessionContext>) {
    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, "sess_1".to_string());
    container.set(&AUTH_KEY, None);
    container.set(&CONTINUATION_TOKEN_KEY, continuation_token.to_string());
    container.set(
        &SESSION_KEY,
        ContextSession {
            auth: SessionAuth::default(),
            parent: None,
            session_id: "sess_1".to_string(),
            turn: SessionTurn {
                id: "test-turn".to_string(),
                sequence: 0,
            },
        },
    );
    let ctx = share(container);
    let session = adam_channel::session::build_session_handle(ctx.clone());
    let shared_state: adam_channel::adapter_context::SharedAdapterState =
        Arc::new(Mutex::new(state.as_object().cloned().unwrap_or_default()));
    let channel = crate::slack_channel::rebuild_slack_context(
        shared_state.clone(),
        session.clone(),
        &crate::slack_channel::SlackChannelCredentials {
            bot_token: Some(crate::api::SlackBotToken::from("xoxb-test")),
            signing_secret: Some(SIGNING_SECRET.into()),
            webhook_verifier: None,
        },
        &transport,
    );
    let channel_context = ChannelContext {
        channel: Arc::new(channel),
        state: shared_state,
        ctx: ctx.clone(),
        session,
    };
    let session_context = Arc::new(
        adam_context::callback_context::build_callback_context_from(&*ctx.lock())
            .expect("callback context"),
    ) as Arc<dyn SessionContext>;
    (channel_context, session_context)
}

/// Every activity renderer stamped on the channel's adapter.
pub fn activity_renderers(channel: &CompiledChannel) -> Vec<Arc<dyn ChannelActivityRenderer>> {
    adam_channel::activity_renderer::get_channel_activity_presentation(&channel.adapter)
        .map(|presentation| presentation.renderers.clone())
        .unwrap_or_default()
}
