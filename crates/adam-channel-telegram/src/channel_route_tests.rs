//! Route and deliver-hook cases ported 1:1 from eve `telegram/telegramChannel.test.ts`.
//!
//! eve's `firePost` hands the route a mocked `send`; here a recording runtime captures every
//! command the route dispatches to a continuation token, answering as if a session owns it.

use std::sync::Arc;

use adam_channel::ChannelMethod;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::compiled_channel::Channel;
use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
use adam_channel::http::ChannelRequest;
use adam_channel::routes::{HttpRouteDefinition, RouteDefinition, RouteHandlerArgs, WaitUntilFn};
use adam_channel::runtime::{EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_protocol::{
    ChannelAudience, GetEventStreamOptions, SessionCommand, SessionCommandResult,
    SessionSendCommandResult, StreamEvent,
};
use async_trait::async_trait;
use futures::StreamExt;
use http::{Method, StatusCode};
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::defaults::default_telegram_auth;
use crate::inbound::{TelegramUpdate, parse_telegram_update};

const SECRET: &str = "telegram-secret";

type SendOutcome = fn() -> Result<SessionSendCommandResult, BoxError>;

#[derive(Default)]
struct RecordingRuntime {
    sends: Mutex<Vec<(String, JsonValue)>>,
    /// When set, no session owns any address, so sends fall through to `create_session`.
    unowned: bool,
    send_outcome: Option<SendOutcome>,
    created: Mutex<Vec<RunInput>>,
    /// When set, every continuation resolves to a live session whose durable stream holds these
    /// events (eve's `resolveSession` stub returning a `session` with `getEventStream`).
    session_events: Option<Vec<StreamEvent>>,
}

#[async_trait]
impl Runtime for RecordingRuntime {
    fn supports_delivery_publication(&self) -> bool {
        true
    }

    async fn create_delivery(
        &self,
        input: RunInput,
    ) -> Result<adam_channel::delivery::AcceptedCommand, BoxError> {
        self.created.lock().push(input);
        let session_id = "s1".to_string();
        Ok(adam_channel::delivery::AcceptedCommand {
            receipt: adam_protocol::DeliveryReceipt {
                session_id,
                delivery_id: "fixture-delivery".into(),
            },
            acknowledgement: None,
        })
    }

    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        self.created.lock().push(input);
        Ok(RunHandle {
            session_id: "s1".to_string(),
            events: futures::stream::empty().boxed(),
        })
    }
    async fn dispatch_continuation(
        &self,
        continuation_token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        let SessionCommand::Send(send) = command else {
            return Err("the recording runtime only records sends".into());
        };
        self.sends.lock().push((
            continuation_token.to_string(),
            serde_json::to_value(send).unwrap(),
        ));
        if let Some(outcome) = self.send_outcome {
            return outcome().map(SessionCommandResult::Send);
        }
        if self.unowned {
            return Ok(SessionCommandResult::Send(
                SessionSendCommandResult::SessionNotActive { retryable: None },
            ));
        }
        Ok(SessionCommandResult::Send(
            SessionSendCommandResult::Accepted {
                receipt: None,
                session_id: "s1".to_string(),
                delivery_id: None,
            },
        ))
    }
    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("not exercised".into())
    }
    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(self.session_events.as_ref().map(|_| ResolvedContinuation {
            session_id: "s1".to_string(),
        }))
    }
    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        let events = self.session_events.clone().unwrap_or_default();
        Ok(futures::stream::iter(events.into_iter().map(Ok::<_, BoxError>)).boxed())
    }
    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        Ok(self
            .session_events
            .as_ref()
            .map_or(-1, |events| events.len() as i64 - 1))
    }
    async fn get_event_snapshot(
        &self,
        _: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        let events = self.session_events.clone().unwrap_or_default();
        let start = options.start_index.unwrap_or(0);
        let start = if start < 0 {
            events.len().saturating_sub(start.unsigned_abs() as usize)
        } else {
            start as usize
        };
        Ok(futures::stream::iter(events.into_iter().skip(start).map(Ok::<_, BoxError>)).boxed())
    }
}

#[derive(Clone, Default)]
struct WaitUntilCollector(Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>);

impl WaitUntilCollector {
    fn wait_until_fn(&self) -> WaitUntilFn {
        let handles = self.0.clone();
        Arc::new(move |task| {
            handles.lock().push(tokio::spawn(task));
        })
    }
    async fn drain(&self) {
        loop {
            let handles: Vec<_> = std::mem::take(&mut *self.0.lock());
            if handles.is_empty() {
                return;
            }
            for handle in handles {
                let _ = handle.await;
            }
        }
    }
}

fn post_route(channel: &Channel) -> &HttpRouteDefinition {
    channel
        .routes
        .iter()
        .find_map(|route| match route {
            RouteDefinition::Http(http) if http.method == ChannelMethod::Post => Some(http),
            _ => None,
        })
        .expect("Expected telegram channel to define a POST route.")
}

/// A Telegram Bot API stand-in that answers every call with `{ ok: true, result: true }`.
async fn fake_telegram() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "result": true })),
        )
        .mount(&server)
        .await;
    server
}

fn config(server: &MockServer) -> TelegramChannelConfig {
    TelegramChannelConfig {
        api: TelegramApiOptions {
            api_base_url: Some(server.uri()),
            file_base_url: None,
        },
        credentials: TelegramChannelCredentials {
            bot_token: Some("bot-token".into()),
            webhook_secret_token: Some(SECRET.into()),
            webhook_verifier: None,
        },
        ..Default::default()
    }
}

fn signed_request(body: &JsonValue, secret: &str) -> ChannelRequest {
    ChannelRequest::new(
        Method::POST,
        url::Url::parse("https://example.com/eve/v1/telegram").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_header("x-telegram-bot-api-secret-token", secret)
    .with_body(serde_json::to_vec(body).unwrap())
}

struct Fired {
    status: StatusCode,
    sends: Vec<(String, JsonValue)>,
    created: Vec<RunInput>,
}

async fn fire_post(channel: &Channel, body: JsonValue) -> Fired {
    fire_request(channel, signed_request(&body, SECRET)).await
}

async fn fire_request(channel: &Channel, request: ChannelRequest) -> Fired {
    fire_request_with(channel, request, RecordingRuntime::default()).await
}

async fn fire_request_with(
    channel: &Channel,
    request: ChannelRequest,
    runtime: RecordingRuntime,
) -> Fired {
    let runtime = Arc::new(runtime);
    let collector = WaitUntilCollector::default();
    let operations = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: channel.adapter.clone(),
        channel_name: "telegram".to_string(),
        metadata: None,
        runtime: runtime.clone(),
        turn_policy: None,
    });
    let args = RouteHandlerArgs {
        from: operations.from,
        resolve_session: operations.resolve_session,
        attach_session: create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default()),
        to: create_cross_channel_to_fn(runtime.clone(), Vec::new()),
        params: Default::default(),
        wait_until: collector.wait_until_fn(),
        request_ip: None,
        extensions: Default::default(),
    };
    let response = (post_route(channel).handler)(request, args).await.unwrap();
    collector.drain().await;
    let sends = runtime.sends.lock().clone();
    let created = std::mem::take(&mut *runtime.created.lock());
    Fired {
        status: response.status,
        sends,
        created,
    }
}

fn first_context(send: &JsonValue) -> &str {
    send["payload"]["context"][0].as_str().unwrap_or_default()
}

#[test]
fn mounts_the_default_telegram_webhook_route() {
    let channel = telegram_channel(TelegramChannelConfig::default());
    let routes: Vec<(String, String)> = channel
        .routes
        .iter()
        .map(|route| {
            (
                route.method().as_str().to_string(),
                route.path().to_string(),
            )
        })
        .collect();
    assert_eq!(
        routes,
        vec![("POST".to_string(), "/eve/v1/telegram".to_string())]
    );
}

#[test]
fn maps_s_chats_to_the_s_audience() {
    for (chat_type, audience) in [
        (json!("private"), ChannelAudience::Private),
        (json!("group"), ChannelAudience::Private),
        (json!("supergroup"), ChannelAudience::Private),
        (JsonValue::Null, ChannelAudience::Unknown),
    ] {
        let patch = json!({ "chatType": chat_type })
            .as_object()
            .cloned()
            .unwrap();
        let adapter = telegram_channel(TelegramChannelConfig::default())
            .adapter
            .merge_state(&patch);
        let project = adapter
            .instrumentation()
            .audience
            .expect("telegram declares an audience projector");
        let classified = project(&adam_channel::audience::AudienceContext {
            state: adapter.state.clone(),
            auth: None,
            caller: adam_protocol::AudienceCaller::Anonymous,
            channel: adam_protocol::ConversationChannel {
                kind: adam_protocol::InstrumentationChannelKind::normalize(Some(
                    "channel:telegram",
                )),
                name: None,
            },
            mode: adam_protocol::RunMode::Conversation,
            environment: adam_protocol::ConversationEnvironment::Production,
        })
        .unwrap();
        assert_eq!(classified, audience, "chat type {chat_type}");
    }
}

#[tokio::test]
async fn dispatches_verified_private_messages_with_telegram_auth_and_chat_wide_token() {
    let server = fake_telegram().await;
    let on_message: TelegramOnMessageFn = Arc::new(|_ctx, message| {
        Box::pin(async move {
            Ok(Some(TelegramInboundResult {
                auth: default_telegram_auth(&message),
                context: None,
                title: Some("Telegram run".to_string()),
            }))
        })
    });
    let channel = telegram_channel(TelegramChannelConfig {
        bot_username: Some("testbot".to_string()),
        on_message: Some(on_message),
        ..config(&server)
    });

    let body = json!({
        "update_id": 1,
        "message": {
            "message_id": 10,
            "from": { "id": 42, "is_bot": false, "first_name": "Ada", "username": "ada" },
            "chat": { "id": 42, "type": "private" },
            "text": "hello",
        },
    });
    // No session owns the chat yet, so eve's `send` starts one: the title rides on the new run.
    let fired = fire_request_with(
        &channel,
        signed_request(&body, SECRET),
        RecordingRuntime {
            unowned: true,
            ..Default::default()
        },
    )
    .await;

    assert_eq!(fired.status, StatusCode::OK);
    assert_eq!(fired.sends.len(), 1);
    let (token, send) = &fired.sends[0];
    assert_eq!(token, "telegram:42::");
    let context = first_context(send);
    assert!(context.contains("<telegram_context>"), "{context}");
    assert!(context.contains("bot_username: testbot"), "{context}");
    assert!(context.contains("is_mentioned: false"), "{context}");
    assert!(
        send["payload"]["message"].to_string().contains("hello"),
        "{send}"
    );
    assert_eq!(send["auth"]["authenticator"], "telegram-webhook");
    assert_eq!(send["auth"]["principalId"], "telegram:42");
    assert_eq!(send["payload"]["state"]["chatId"], "42");
    assert_eq!(send["payload"]["state"]["chatType"], "private");
    assert_eq!(send["payload"]["state"]["conversationId"], JsonValue::Null);
    assert_eq!(fired.created.len(), 1);
    assert_eq!(fired.created[0].title.as_deref(), Some("Telegram run"));
}

#[test]
fn reports_exact_bot_mention_state_for_j() {
    for (text, expected) in [
        ("hello @testbot", true),
        ("/ask@testbot hello", true),
        ("hello @testbotany", false),
        ("email x@testbot.org", false),
    ] {
        let update = parse_telegram_update(&json!({
            "message": {
                "message_id": 1,
                "from": { "id": 42, "is_bot": false },
                "chat": { "id": 42, "type": "private" },
                "caption": "",
                "text": text,
            }
        }));
        let Some(TelegramUpdate::Message(message)) = update else {
            panic!("expected a message update");
        };
        assert_eq!(
            is_telegram_bot_mentioned(&message, Some("testbot")),
            expected,
            "{text}"
        );
    }
}

#[tokio::test]
async fn gates_group_messages_to_commands_mentions_and_replies_to_the_bot() {
    let server = fake_telegram().await;
    let channel = telegram_channel(TelegramChannelConfig {
        bot_username: Some("testbot".to_string()),
        ..config(&server)
    });

    let ignored = fire_post(
        &channel,
        json!({
            "message": {
                "message_id": 10,
                "from": { "id": 42, "is_bot": false },
                "chat": { "id": -1001, "type": "supergroup" },
                "text": "hello everyone",
            },
        }),
    )
    .await;
    assert!(ignored.sends.is_empty());

    let mentioned = fire_post(
        &channel,
        json!({
            "message": {
                "message_id": 11,
                "from": { "id": 42, "is_bot": false },
                "chat": { "id": -1001, "type": "supergroup" },
                "text": "/ask@testbot hello",
            },
        }),
    )
    .await;
    assert_eq!(mentioned.sends.len(), 1);
    assert_eq!(mentioned.sends[0].0, "telegram:-1001::11");
    assert!(first_context(&mentioned.sends[0].1).contains("is_mentioned: true"));
}

#[tokio::test]
async fn delivers_telegram_callback_queries_as_compact_hitl_input_responses() {
    let server = fake_telegram().await;
    let channel = telegram_channel(config(&server));

    let fired = fire_post(
        &channel,
        json!({
            "callback_query": {
                "id": "cb1",
                "from": { "id": 42, "is_bot": false },
                "data": "eve:0",
                "message": {
                    "message_id": 55,
                    "chat": { "id": -1001, "type": "supergroup" },
                },
            },
        }),
    )
    .await;

    assert_eq!(fired.sends.len(), 1);
    let (token, send) = &fired.sends[0];
    assert_eq!(token, "telegram:-1001::55");
    assert_eq!(send["auth"]["principalId"], "telegram:-1001:42");
    assert_eq!(send["auth"]["issuer"], "telegram:-1001");
    assert_eq!(
        send["payload"]["inputResponses"],
        json!([{ "optionId": "selected", "requestId": "telegram_callback:eve:0" }])
    );
}

#[tokio::test]
async fn keeps_direct_approval_replies_as_fallback_text_for_option_prompts() {
    let server = fake_telegram().await;
    let channel = telegram_channel(config(&server));

    let fired = fire_post(
        &channel,
        json!({
            "message": {
                "message_id": 56,
                "from": { "id": 42, "is_bot": false },
                "chat": { "id": 42, "type": "private" },
                "reply_to_message": {
                    "message_id": 55,
                    "from": { "id": 99, "is_bot": true, "username": "testbot" },
                    "chat": { "id": 42, "type": "private" },
                },
                "text": "approve",
            },
        }),
    )
    .await;

    let (_, send) = &fired.sends[0];
    assert_eq!(
        send["payload"]["inputResponses"],
        json!([{ "requestId": "telegram_reply:55", "text": "approve" }])
    );
    assert!(send["payload"]["message"].to_string().contains("approve"));
}

#[tokio::test]
async fn rejects_requests_with_invalid_webhook_verification() {
    let channel = telegram_channel(TelegramChannelConfig {
        credentials: TelegramChannelCredentials {
            webhook_secret_token: Some(SECRET.into()),
            ..Default::default()
        },
        ..Default::default()
    });
    let fired = fire_request(&channel, signed_request(&json!({}), "wrong")).await;
    assert_eq!(fired.status, StatusCode::UNAUTHORIZED);
    assert!(fired.sends.is_empty());
}

// ---------------------------------------------------------------------------------------------
// Default event handlers
// ---------------------------------------------------------------------------------------------

/// Bot API stand-in: `sendMessage` answers with `message`, every other method with `true`.
async fn bot_api(message: JsonValue) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::path("/botbot-token/sendMessage"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "result": message })),
        )
        .mount(&server)
        .await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "result": true })),
        )
        .mount(&server)
        .await;
    server
}

struct EventHarness {
    channel: ChannelContext<TelegramContext>,
    session: Arc<dyn adam_definitions::context::SessionContext>,
    state: SharedAdapterState,
}

fn event_harness(server: &MockServer, state: JsonValue, continuation_token: &str) -> EventHarness {
    use adam_context::keys::{
        AUTH_KEY, CONTINUATION_TOKEN_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession,
    };
    let mut telegram_state = initial_telegram_state(None);
    let mut merged = to_json_object(&telegram_state);
    merged.extend(state.as_object().cloned().unwrap_or_default());
    telegram_state = serde_json::from_value(JsonValue::Object(merged)).unwrap();
    let shared_state = to_shared_state(&telegram_state);

    let mut container = adam_context::ContextContainer::new();
    container.set(&SESSION_ID_KEY, "test-session".to_string());
    container.set(&AUTH_KEY, None);
    container.set(&CONTINUATION_TOKEN_KEY, continuation_token.to_string());
    container.set(
        &SESSION_KEY,
        ContextSession {
            auth: adam_protocol::SessionAuth::default(),
            parent: None,
            session_id: "test-session".to_string(),
            turn: adam_protocol::SessionTurn {
                id: "test-turn".to_string(),
                sequence: 0,
            },
        },
    );
    let ctx = adam_context::share(container);
    let session = adam_channel::session::build_session_handle(ctx.clone());
    let runtime = Arc::new(TelegramRuntime {
        client: reqwest::Client::new(),
        api: TelegramApiOptions {
            api_base_url: Some(server.uri()),
            file_base_url: None,
        },
        credentials: TelegramChannelCredentials {
            bot_token: Some("bot-token".into()),
            webhook_secret_token: None,
            webhook_verifier: None,
        },
        bot_username: None,
    });
    let telegram = build_telegram_handle(runtime, shared_state.clone(), Some(session.clone()));
    let session_context = Arc::new(
        adam_context::callback_context::build_callback_context_from(&*ctx.lock()).unwrap(),
    ) as Arc<dyn adam_definitions::context::SessionContext>;
    EventHarness {
        channel: ChannelContext {
            channel: Arc::new(TelegramContext { telegram }),
            state: shared_state.clone(),
            ctx,
            session,
        },
        session: session_context,
        state: shared_state,
    }
}

impl EventHarness {
    fn state(&self) -> JsonValue {
        JsonValue::Object(self.state.lock().clone())
    }

    fn continuation_token(&self) -> Option<String> {
        adam_context::ContextReaderExt::get(
            &*self.channel.ctx.lock(),
            &adam_context::keys::CONTINUATION_TOKEN_KEY,
        )
        .cloned()
    }
}

async fn request_bodies(server: &MockServer) -> Vec<(String, JsonValue)> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .map(|request| {
            let method = request.url.path().rsplit('/').next().unwrap().to_string();
            (method, request.body_json().unwrap_or(JsonValue::Null))
        })
        .collect()
}

fn event<T: serde::de::DeserializeOwned>(value: JsonValue) -> T {
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn renders_authorization_privately_in_a_direct_chat_and_replaces_it_on_completion() {
    let server =
        bot_api(json!({ "message_id": 71, "chat": { "id": 42, "type": "private" } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "42", "chatType": "private" }),
        "telegram:42::",
    );
    let events = default_events();

    (events.authorization_required.clone().unwrap())(
        event(json!({
            "authorization": {
                "displayName": "Notion Workspace",
                "instructions": "Choose a workspace.",
                "url": "https://connect.example.com/a/sca_1",
                "userCode": "ABC-123",
            },
            "description": "Authorization required for notion",
            "name": "notion",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let bodies = request_bodies(&server).await;
    assert_eq!(
        bodies[0].1,
        json!({
            "chat_id": "42",
            "reply_markup": {
                "inline_keyboard": [
                    [{ "text": "Sign in with Notion Workspace", "url": "https://connect.example.com/a/sca_1" }],
                ],
            },
            "text": "Authorization required for Notion Workspace.\n\nChoose a workspace.\n\nCode: ABC-123",
        })
    );
    assert_eq!(
        harness.state()["pendingAuthMessageIds"],
        json!({ "notion": "71" })
    );

    (events.authorization_completed.clone().unwrap())(
        event(json!({
            "authorization": { "displayName": "Notion Workspace" },
            "name": "notion",
            "outcome": "authorized",
            "sequence": 1,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let bodies = request_bodies(&server).await;
    let edit = bodies
        .iter()
        .find(|(method, _)| method == "editMessageText")
        .expect("the challenge message is replaced");
    assert_eq!(
        edit.1,
        json!({
            "chat_id": "42",
            "message_id": 71,
            "reply_markup": { "inline_keyboard": [] },
            "text": "Notion Workspace connected.",
        })
    );
    assert_eq!(harness.state()["pendingAuthMessageIds"], json!({}));
}

#[tokio::test]
async fn restarts_the_typing_indicator_after_authorization_succeeds() {
    let server = bot_api(json!(true)).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "42", "chatType": "private" }),
        "telegram:42::",
    );
    (default_events().authorization_completed.unwrap())(
        event(json!({
            "name": "notion",
            "outcome": "authorized",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    let bodies = request_bodies(&server).await;
    assert_eq!(bodies[0].1, json!({ "action": "typing", "chat_id": "42" }));
}

#[tokio::test]
async fn input_requested_posts_an_inline_keyboard_and_stores_compact_callback_mappings() {
    let server = bot_api(json!({ "message_id": 50, "chat": { "id": 42 } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "42", "chatType": "private" }),
        "telegram:42::",
    );
    (default_events().input_requested.unwrap())(
        event(json!({
            "requests": [{
                "action": { "callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "ask_question" },
                "kind": "question",
                "options": [{ "id": "approve", "label": "Approve" }],
                "prompt": "Approve?",
                "requestId": "call_1",
            }],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    let bodies = request_bodies(&server).await;
    assert_eq!(
        bodies[0].1["reply_markup"]["inline_keyboard"][0][0],
        json!({ "callback_data": "eve:0", "text": "Approve" })
    );
    assert_eq!(
        harness.state()["hitlCallbacks"],
        json!({ "eve:0": { "optionId": "approve", "requestId": "call_1" } })
    );
}

#[tokio::test]
async fn freeform_input_requests_register_the_prompt_message_id() {
    let server = bot_api(json!({ "message_id": 51, "chat": { "id": 42 } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "42", "chatType": "private" }),
        "telegram:42::",
    );
    (default_events().input_requested.unwrap())(
        event(json!({
            "requests": [{
                "action": { "callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "ask_question" },
                "allowFreeform": true,
                "kind": "question",
                "prompt": "Explain",
                "requestId": "call_1",
            }],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        harness.state()["pendingFreeformReplies"],
        json!({ "51": "call_1" })
    );
}

async fn complete_message(harness: &EventHarness) {
    (default_events().message_completed.unwrap())(
        event(json!({
            "finishReason": "stop",
            "message": "hello",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn hydrates_unknown_private_message_posts_without_aliasing_the_session() {
    let server =
        bot_api(json!({ "message_id": 77, "chat": { "id": 42, "type": "private" } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "42", "chatType": null, "conversationId": null }),
        "telegram:42::",
    );
    complete_message(&harness).await;
    assert_eq!(
        harness.continuation_token().as_deref(),
        Some("telegram:42::")
    );
    assert_eq!(harness.state()["chatType"], "private");
    assert_eq!(harness.state()["conversationId"], JsonValue::Null);
}

#[tokio::test]
async fn keeps_proactive_private_topic_posts_topic_wide_without_a_message_id_anchor() {
    let server =
        bot_api(json!({ "message_id": 77, "chat": { "id": 42, "type": "private" } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "42", "chatType": null, "conversationId": null, "messageThreadId": 7 }),
        "telegram:42:7:",
    );
    complete_message(&harness).await;
    assert_eq!(
        harness.continuation_token().as_deref(),
        Some("telegram:42:7:")
    );
    assert_eq!(harness.state()["chatType"], "private");
    assert_eq!(harness.state()["conversationId"], JsonValue::Null);
}

#[tokio::test]
async fn hydrates_unknown_group_message_posts_and_adds_an_alias_for_to_the_posted_message_id() {
    let server =
        bot_api(json!({ "message_id": 77, "chat": { "id": -1001, "type": "supergroup" } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "-1001", "chatType": null, "conversationId": null }),
        "telegram:-1001::",
    );
    complete_message(&harness).await;
    assert_eq!(
        harness.continuation_token().as_deref(),
        Some("telegram:-1001::77")
    );
    assert_eq!(harness.state()["chatType"], "supergroup");
    assert_eq!(harness.state()["conversationId"], "77");
}

#[tokio::test]
async fn sends_authorization_privately_after_the_requester_taps_its_group_callback() {
    let server = fake_telegram().await;
    let channel = telegram_channel(config(&server));
    let authorization_required = StreamEvent {
        body: serde_json::from_value(json!({
            "type": "authorization.required",
            "data": {
                "authorization": { "url": "https://connect.example.com/a/sca_1", "userCode": "ABC-123" },
                "description": "Authorization required for notion",
                "name": "notion",
                "sequence": 0,
                "stepIndex": 0,
                "turnId": "t1",
                "principalId": "telegram:-1001:U1",
                "principalIdentity": {"authenticator":"telegram-webhook","issuer":"telegram:-1001","principalId":"telegram:-1001:U1","principalType":"user"},
            },
        }))
        .unwrap(),
        meta: None,
    };
    let body = json!({
        "callback_query": {
            "id": "cb-auth",
            "from": { "id": "U1", "is_bot": false },
            "data": "eve_auth:U1",
            "message": { "message_id": 55, "chat": { "id": -1001, "type": "supergroup" } },
        },
    });
    fire_request_with(
        &channel,
        signed_request(&body, SECRET),
        RecordingRuntime {
            session_events: Some(vec![authorization_required]),
            ..Default::default()
        },
    )
    .await;

    let bodies = request_bodies(&server).await;
    assert_eq!(
        bodies[0].1,
        json!({
            "chat_id": "-1001",
            "ephemeral_message_parameters": { "callback_query_id": "cb-auth", "receiver_user_id": "U1" },
            "reply_markup": {
                "inline_keyboard": [
                    [{ "text": "Sign in with Notion", "url": "https://connect.example.com/a/sca_1" }],
                ],
            },
            "text": "Authorization required for Notion.\n\nCode: ABC-123",
        })
    );
    assert_eq!(
        bodies[1].1,
        json!({ "callback_query_id": "cb-auth", "text": "Sign-in prompt sent privately." })
    );
}

#[tokio::test]
async fn keeps_the_group_status_link_free_and_sends_the_challenge_ephemerally() {
    let server =
        bot_api(json!({ "message_id": 72, "chat": { "id": -100, "type": "group" } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "-100", "chatType": "group", "triggeringUserId": "U1" }),
        "telegram:-100::",
    );
    let events = default_events();
    (events.authorization_required.clone().unwrap())(
        event(json!({
            "authorization": { "url": "https://connect.example.com/a/sca_1", "userCode": "ABC-123" },
            "description": "Authorization required for notion",
            "name": "notion",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let bodies = request_bodies(&server).await;
    assert_eq!(
        bodies[0].1,
        json!({
            "chat_id": "-100",
            "reply_markup": {
                "inline_keyboard": [[{ "callback_data": "eve_auth:U1", "text": "Authorize" }]],
            },
            "text": "Authorization required for Notion. The requester must sign in to resume.",
        })
    );
    assert!(!bodies[0].1.to_string().contains("connect.example.com"));

    (events.authorization_completed.clone().unwrap())(
        event(json!({
            "name": "notion",
            "outcome": "declined",
            "reason": "access_denied",
            "sequence": 1,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let bodies = request_bodies(&server).await;
    assert_eq!(
        bodies[1].1,
        json!({
            "chat_id": "-100",
            "message_id": 72,
            "reply_markup": { "inline_keyboard": [] },
            "text": "Notion authorization declined (access_denied).",
        })
    );
    assert_eq!(harness.state()["pendingAuthMessageIds"], json!({}));
}

#[tokio::test]
async fn preserves_explicit_conversation_ids_after_telegram_identifies_a_private_chat() {
    let server =
        bot_api(json!({ "message_id": 77, "chat": { "id": 42, "type": "private" } })).await;
    let harness = event_harness(
        &server,
        json!({ "chatId": "42", "chatType": null, "conversationId": "caller-selected" }),
        "telegram:42::caller-selected",
    );
    complete_message(&harness).await;
    assert_eq!(
        harness.continuation_token().as_deref(),
        Some("telegram:42::caller-selected")
    );
    assert_eq!(harness.state()["chatType"], "private");
    assert_eq!(harness.state()["conversationId"], "caller-selected");
}

// ---------------------------------------------------------------------------------------------
// receive
// ---------------------------------------------------------------------------------------------

/// Runs `channel.receive` against a recording runtime and returns the continuation sends.
async fn fire_receive(channel: &Channel, target: JsonValue) -> Result<Vec<RunInput>, BoxError> {
    fire_receive_with_schema(channel, target, None).await
}

async fn fire_receive_with_schema(
    channel: &Channel,
    target: JsonValue,
    output_schema: Option<adam_protocol::JsonObject>,
) -> Result<Vec<RunInput>, BoxError> {
    let runtime = Arc::new(RecordingRuntime::default());
    let operations = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: channel.adapter.clone(),
        channel_name: "telegram".to_string(),
        metadata: None,
        runtime: runtime.clone(),
        turn_policy: None,
    });
    let receive = channel.receive.clone().expect("telegram defines receive");
    receive(
        adam_channel::compiled_channel::ReceiveInput {
            history: Some(receive_imported_history()),
            context: output_schema
                .as_ref()
                .map(|_| vec!["receiver caller context".into()]),
            title: output_schema
                .as_ref()
                .map(|_| "Receiver caller title".into()),
            output_schema,
            idempotency_key: None,
            message: serde_json::from_value(json!("run")).unwrap(),
            target,
            auth: None,
        },
        operations,
    )
    .await?;
    let sends = runtime.created.lock().clone();
    Ok(sends)
}

async fn receive_channel(result: JsonValue) -> (MockServer, Channel) {
    let server = bot_api(result).await;
    let channel = telegram_channel(TelegramChannelConfig {
        api: TelegramApiOptions {
            api_base_url: Some(server.uri()),
            file_base_url: None,
        },
        credentials: TelegramChannelCredentials {
            bot_token: Some("bot-token".into()),
            ..Default::default()
        },
        ..Default::default()
    });
    (server, channel)
}

fn assert_receive_send(sends: &[RunInput], token: &str, state: JsonValue) {
    assert_eq!(sends.len(), 1);
    let send = &sends[0];
    assert_eq!(
        send.continuation_token.as_deref(),
        Some(format!("telegram:{token}").as_str())
    );
    assert!(
        serde_json::to_value(&send.input.message)
            .unwrap()
            .to_string()
            .contains("run")
    );
    for (key, value) in state.as_object().unwrap() {
        assert_eq!(
            send.adapter.state.as_ref().unwrap().get(key),
            Some(value),
            "state.{key}"
        );
    }
}

#[tokio::test]
async fn keeps_private_initialmessage_sessions_chat_wide() {
    let (_server, channel) =
        receive_channel(json!({ "message_id": 88, "chat": { "id": 42, "type": "private" } })).await;
    let sends = fire_receive(
        &channel,
        json!({ "chatId": 42, "initialMessage": "Starting" }),
    )
    .await
    .unwrap();
    assert_receive_send(
        &sends,
        "42::",
        json!({ "chatId": "42", "chatType": "private", "conversationId": null }),
    );
}

#[tokio::test]
async fn keeps_private_topic_initialmessage_sessions_topic_wide() {
    let (_server, channel) =
        receive_channel(json!({ "message_id": 88, "chat": { "id": 42, "type": "private" } })).await;
    let sends = fire_receive(
        &channel,
        json!({ "chatId": 42, "initialMessage": "Starting", "messageThreadId": 7 }),
    )
    .await
    .unwrap();
    assert_receive_send(
        &sends,
        "42:7:",
        json!({
            "chatId": "42",
            "chatType": "private",
            "conversationId": null,
            "messageThreadId": 7,
        }),
    );
}

#[tokio::test]
async fn anchors_group_initialmessage_sessions_under_telegram_s_message_id() {
    for chat_type in ["group", "supergroup"] {
        let (_server, channel) = receive_channel(
            json!({ "message_id": 88, "chat": { "id": -1001, "type": chat_type } }),
        )
        .await;
        let sends = fire_receive(
            &channel,
            json!({ "chatId": -1001, "initialMessage": "Starting" }),
        )
        .await
        .unwrap();
        assert_receive_send(
            &sends,
            "-1001::88",
            json!({ "chatId": "-1001", "chatType": chat_type, "conversationId": "88" }),
        );
    }
}

#[tokio::test]
async fn leaves_initialmessage_sessions_unanchored_when_telegram_omits_the_chat_type() {
    let (_server, channel) =
        receive_channel(json!({ "message_id": 88, "chat": { "id": 42 } })).await;
    let sends = fire_receive(
        &channel,
        json!({ "chatId": 42, "initialMessage": "Starting" }),
    )
    .await
    .unwrap();
    assert_receive_send(
        &sends,
        "42::",
        json!({ "chatId": "42", "chatType": null, "conversationId": null }),
    );
}

#[tokio::test]
async fn leaves_initialmessage_sessions_unanchored_for_unsupported_returned_chat_types() {
    let (_server, channel) =
        receive_channel(json!({ "message_id": 88, "chat": { "id": 42, "type": "bot" } })).await;
    let sends = fire_receive(
        &channel,
        json!({ "chatId": 42, "initialMessage": "Starting" }),
    )
    .await
    .unwrap();
    assert_receive_send(
        &sends,
        "42::",
        json!({ "chatId": "42", "chatType": null, "conversationId": null }),
    );
}

#[tokio::test]
async fn requires_chatid_and_rejects_conversationid_plus_initialmessage() {
    let channel = telegram_channel(TelegramChannelConfig::default());
    let missing = fire_receive(&channel, json!({})).await.unwrap_err();
    assert!(
        missing.to_string().contains("requires target.chatId"),
        "{missing}"
    );
    let both = fire_receive(
        &channel,
        json!({ "chatId": 42, "conversationId": "1", "initialMessage": "x" }),
    )
    .await
    .unwrap_err();
    assert!(both.to_string().contains("mutually exclusive"), "{both}");
}

#[path = "pending_authorization_route_tests.rs"]
mod pending_authorization_route_tests;

#[path = "inactive_prompt_tests.rs"]
mod inactive_prompt_tests;

#[tokio::test]
async fn proactive_receive_preserves_an_explicit_turn_schema() {
    let (_server, channel) = receive_channel(json!({})).await;
    let schema = json!({"type":"object","properties":{"ok":{"type":"boolean"}}});
    for expected in [schema.clone(), serde_json::Value::Null] {
        let sends = fire_receive_with_schema(
            &channel,
            json!({"chatId":42}),
            expected.as_object().cloned(),
        )
        .await
        .unwrap();
        assert_eq!(
            sends[0].input.context,
            expected
                .as_object()
                .map(|_| vec!["receiver caller context".into()])
        );
        assert_eq!(
            sends[0].title,
            expected.as_object().map(|_| "Receiver caller title".into())
        );
        assert_eq!(sends[0].input.output_schema, expected.as_object().cloned());
        assert_eq!(sends[0].input.history, Some(receive_imported_history()));
    }
}

fn receive_imported_history() -> Vec<adam_protocol::SessionHistoryMessage> {
    vec![
        adam_protocol::SessionHistoryMessage {
            id: Some("receiver-user".into()),
            role: adam_protocol::SessionHistoryRole::User,
            text: "prior receiver user".into(),
        },
        adam_protocol::SessionHistoryMessage {
            id: None,
            role: adam_protocol::SessionHistoryRole::Assistant,
            text: "prior receiver assistant".into(),
        },
    ]
}
