//! Route, `receive`, and default-event cases ported 1:1 from eve
//! `public/channels/chat-sdk/chatSdkChannel.test.ts`.
//!
//! eve's `firePost` hands the route a mocked `send`/`cancel`; here
//! [`adam_channel::testing::RecordingRuntime`] records every continuation command the route
//! dispatches.

use std::sync::Arc;

use adam_channel::compiled_channel::ReceiveInput;
use adam_channel::testing::{RecordingRuntime, fire_receive, fire_route};
use adam_chat_adapter::memory_state::MemoryState;
use adam_chat_adapter::test_adapter::{EditedMessage, PostedMessage, TestAdapter};
use adam_protocol::{ChannelAudience, InputResponse};
use http::{Method, StatusCode};
use parking_lot::Mutex as SyncMutex;
use serde_json::json;

use super::*;

const THREAD_ID: &str = "test:C01:1700000000.000001";
const CHANNEL_ID: &str = "test:C01";

fn auth() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test".to_string(),
        issuer: None,
        principal_id: "user-1".to_string(),
        principal_type: "user".to_string(),
        subject: None,
    }
}

fn test_adapter() -> Arc<TestAdapter> {
    Arc::new(TestAdapter::new("test").with_channel(CHANNEL_ID))
}

fn bridge_with(
    adapter: Arc<TestAdapter>,
    configure: impl FnOnce(&mut ChatSdkChannelConfig),
) -> Arc<ChatSdkChannelBridge> {
    let mut config = ChatSdkChannelConfig::new("bot", Arc::new(MemoryState::new()));
    config
        .adapters
        .insert("test".to_string(), adapter as Arc<dyn ChatAdapter>);
    configure(&mut config);
    Arc::new(chat_channel(config))
}

fn bridge(adapter: Arc<TestAdapter>) -> Arc<ChatSdkChannelBridge> {
    bridge_with(adapter, |config| {
        config.concurrency = adam_chat_adapter::chat::Concurrency::Concurrent;
    })
}

fn post_request(path: &str, body: JsonValue) -> ChannelRequest {
    ChannelRequest::new(
        Method::POST,
        url::Url::parse(&format!("https://example.com{path}")).unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_body(serde_json::to_vec(&body).unwrap())
}

fn serialized_thread() -> SerializedThread {
    let mut thread = SerializedThread::new("test", CHANNEL_ID, THREAD_ID);
    thread.channel_visibility = Some(adam_chat_adapter::thread::ChannelVisibility::Workspace);
    thread
}

#[test]
fn classifies_the_audience_audience() {
    for (is_dm, visibility, audience) in [
        (true, "unknown", ChannelAudience::Private),
        (false, "workspace", ChannelAudience::Public),
        (false, "private", ChannelAudience::Private),
    ] {
        let bridge = bridge(test_adapter());
        let patch = json!({
            "thread": {
                "_type": "chat:Thread",
                "adapterName": "test",
                "channelId": CHANNEL_ID,
                "channelVisibility": visibility,
                "id": THREAD_ID,
                "isDM": is_dm,
            },
        })
        .as_object()
        .cloned()
        .unwrap();
        let adapter = bridge.channel.adapter.merge_state(&patch);
        let project = adapter
            .instrumentation()
            .audience
            .expect("chat-sdk declares an audience projector");
        let classified = project(&adam_channel::audience::AudienceContext {
            state: adapter.state.clone(),
            auth: None,
            caller: adam_protocol::AudienceCaller::Anonymous,
            channel: adam_protocol::ConversationChannel {
                kind: adam_protocol::InstrumentationChannelKind::normalize(Some(
                    "channel:chat-sdk",
                )),
                name: None,
            },
            mode: adam_protocol::RunMode::Conversation,
            environment: adam_protocol::ConversationEnvironment::Production,
        })
        .unwrap();
        assert_eq!(
            classified, audience,
            "isDM {is_dm}, visibility {visibility}"
        );
    }
}

#[test]
fn mounts_get_and_post_webhook_routes_per_chat_sdk_adapter() {
    let bridge = bridge(test_adapter());
    let routes: Vec<(String, String)> = bridge
        .channel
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
        vec![
            ("GET".to_string(), "/eve/v1/test".to_string()),
            ("POST".to_string(), "/eve/v1/test".to_string()),
        ]
    );
}

#[tokio::test]
async fn routes_get_verification_challenges_to_the_adapter_webhook() {
    let bridge = bridge(test_adapter());
    let response = fire_route(
        &bridge.channel,
        "chat",
        ChannelRequest::new(
            Method::GET,
            url::Url::parse("https://example.com/eve/v1/test?crc_token=abc123").unwrap(),
        ),
        Arc::new(RecordingRuntime::default()),
    )
    .await
    .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let body: JsonValue = response.body_json().unwrap();
    assert_eq!(body, json!({ "response_token": "sha256=abc123" }));
}

#[tokio::test]
async fn hands_chat_sdk_mentions_to_eve_through_bridge_send() {
    let bridge = bridge(test_adapter());
    let handler_bridge = bridge.clone();
    bridge.bot.on_new_mention(move |thread, message| {
        let bridge = handler_bridge.clone();
        async move {
            bridge
                .send(
                    message.text.clone(),
                    ChatSdkSendOptions {
                        idempotency_key: None,
                        auth: Some(auth()),
                        callback: None,
                        context: None,
                        mode: None,
                        thread: thread.to_json(),
                        title: Some("mention".to_string()),
                        turn_policy: None,
                        task_delivery_policy: Some(adam_protocol::TaskDeliveryPolicy::Cohort),
                    },
                )
                .await?;
            Ok(())
        }
    });

    // No session owns the thread yet, so the send starts one and the title rides on the new run.
    let runtime = Arc::new(RecordingRuntime::unowned());
    let response = fire_route(
        &bridge.channel,
        "chat",
        post_request("/eve/v1/test", json!({ "text": "@bot hello" })),
        runtime.clone(),
    )
    .await
    .unwrap();

    assert_eq!(response.status, StatusCode::OK);
    assert!(runtime.cancels().is_empty());
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert_eq!(token, &format!("chat:{THREAD_ID}"));
    assert_eq!(send["auth"], serde_json::to_value(auth()).unwrap());
    assert!(
        send["payload"]["message"]
            .to_string()
            .contains("@bot hello"),
        "{send}"
    );
    assert_eq!(runtime.created.lock()[0].title.as_deref(), Some("mention"));
    assert_eq!(send["taskDeliveryPolicy"], "cohort");
    assert_eq!(
        runtime.created.lock()[0].task_delivery_policy,
        Some(adam_protocol::TaskDeliveryPolicy::Cohort)
    );
    let thread = &send["payload"]["state"]["thread"];
    assert_eq!(thread["_type"], "chat:Thread");
    assert_eq!(thread["adapterName"], "test");
    assert_eq!(thread["channelId"], CHANNEL_ID);
    assert_eq!(thread["id"], THREAD_ID);
}

#[tokio::test]
async fn carries_a_steering_send_on_the_shared_delivery() {
    let bridge = bridge(test_adapter());
    let handler_bridge = bridge.clone();
    bridge.bot.on_new_mention(move |thread, message| {
        let bridge = handler_bridge.clone();
        async move {
            bridge
                .send(
                    message.text.clone(),
                    ChatSdkSendOptions {
                        idempotency_key: None,
                        task_delivery_policy: None,
                        auth: Some(auth()),
                        callback: None,
                        context: None,
                        mode: None,
                        thread: thread.to_json(),
                        title: None,
                        turn_policy: Some(TurnPolicy::Steer),
                    },
                )
                .await?;
            Ok(())
        }
    });

    let runtime = Arc::new(RecordingRuntime::default());
    let response = fire_route(
        &bridge.channel,
        "chat",
        post_request("/eve/v1/test", json!({ "text": "@bot correction" })),
        runtime.clone(),
    )
    .await
    .unwrap();

    assert_eq!(response.status, StatusCode::OK);
    assert!(runtime.cancels().is_empty());
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert_eq!(token, &format!("chat:{THREAD_ID}"));
    assert_eq!(send["turnPolicy"], "steer");
    assert!(
        send["payload"]["message"]
            .to_string()
            .contains("@bot correction"),
        "{send}"
    );
    assert_eq!(send["payload"]["state"]["thread"]["adapterName"], "test");
    assert_eq!(send["payload"]["state"]["thread"]["id"], THREAD_ID);
}

#[tokio::test]
async fn does_not_cancel_for_a_steering_response_without_a_message() {
    let bridge = bridge(test_adapter());
    let handler_bridge = bridge.clone();
    bridge.bot.on_new_mention(move |thread, _message| {
        let bridge = handler_bridge.clone();
        async move {
            bridge
                .respond(
                    vec![InputResponse {
                        option_id: Some("approve".to_string()),
                        request_id: "request-1".to_string(),
                        text: None,
                    }],
                    ChatSdkSendOptions {
                        idempotency_key: Some("stable-approval".into()),
                        task_delivery_policy: None,
                        auth: None,
                        callback: None,
                        context: None,
                        mode: None,
                        thread: thread.to_json(),
                        title: None,
                        turn_policy: Some(TurnPolicy::Steer),
                    },
                )
                .await?;
            Ok(())
        }
    });

    let runtime = Arc::new(RecordingRuntime::default());
    let response = fire_route(
        &bridge.channel,
        "chat",
        post_request("/eve/v1/test", json!({ "text": "@bot approve" })),
        runtime.clone(),
    )
    .await
    .unwrap();

    assert_eq!(response.status, StatusCode::OK);
    assert!(runtime.cancels().is_empty());
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].0, format!("chat:{THREAD_ID}"));
    assert_eq!(sends[0].1["idempotencyKey"], "stable-approval");
    assert_eq!(
        sends[0].1["payload"]["inputResponses"],
        json!([{ "optionId": "approve", "requestId": "request-1" }])
    );
}

#[tokio::test]
async fn fails_loudly_when_bridge_send_is_called_outside_a_chat_sdk_webhook() {
    let bridge = bridge_with(test_adapter(), |_| {});
    let error = bridge
        .send(
            "hello",
            ChatSdkSendOptions {
                idempotency_key: None,
                task_delivery_policy: None,
                auth: None,
                callback: None,
                context: None,
                mode: None,
                thread: serialized_thread(),
                title: None,
                turn_policy: None,
            },
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("send can only run during a Chat SDK webhook handler"),
        "{error}"
    );
}

#[tokio::test]
async fn supports_proactive_receive_with_a_thread_id_target() {
    let bridge = bridge_with(test_adapter(), |_| {});
    let runtime = Arc::new(RecordingRuntime::default());
    fire_receive(
        &bridge.channel,
        "chat",
        ReceiveInput {
 history: Some(receive_imported_history()),
            context: Some(vec!["receiver caller context".into()]),
            title: Some("Receiver caller title".into()),
            output_schema: Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()),
            idempotency_key: None,
            message: UserContent::text("proactive"),
            target: json!({ "adapterName": "test", "threadId": THREAD_ID }),
            auth: Some(auth()),
        },
        runtime.clone(),
    )
    .await
    .unwrap();

    let created = runtime.created.lock();
    assert_eq!(created.len(), 1);
    let input = &created[0];
    assert_eq!(
        input.input.context,
        Some(vec!["receiver caller context".into()])
    );
    assert_eq!(input.title.as_deref(), Some("Receiver caller title"));
    assert_eq!(input.input.history, Some(receive_imported_history()));
    assert_eq!(input.input.output_schema, serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().cloned());
    assert_eq!(
        input.continuation_token.as_deref(),
        Some(format!("chat:{THREAD_ID}").as_str())
    );
    assert_eq!(input.auth, Some(auth()));
    assert!(
        serde_json::to_value(&input.input.message)
            .unwrap()
            .to_string()
            .contains("proactive")
    );
    assert_eq!(
        input.adapter.state.as_ref().unwrap()["thread"],
        json!({"_type":"chat:Thread","adapterName":"test","channelId":CHANNEL_ID,"channelVisibility":"workspace","id":THREAD_ID,"isDM":false})
    );
}

// ---------------------------------------------------------------------------------------------
// Default event handlers
// ---------------------------------------------------------------------------------------------

struct EventHarness {
    channel: ChannelContext<ChatSdkChannelContext>,
    session: Arc<dyn adam_definitions::context::SessionContext>,
    events: ChatSdkChannelEvents,
}

fn event_harness(
    adapter: Arc<TestAdapter>,
    streaming: bool,
    state: ChatSdkChannelState,
) -> EventHarness {
    use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession};

    let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
    adapters.insert("test".to_string(), adapter.clone() as Arc<dyn ChatAdapter>);
    let bot = Chat::new(ChatConfig {
        user_name: "bot".into(),
        adapters,
        state: Arc::new(MemoryState::new()),
        concurrency: adam_chat_adapter::chat::Concurrency::Sequential,
    });
    let thread = state
        .thread
        .as_ref()
        .map(|serialized| Thread::from_serialized(adapter.clone(), serialized));
    let object = match serde_json::to_value(&state).unwrap() {
        JsonValue::Object(object) => object,
        _ => serde_json::Map::new(),
    };
    let shared: SharedAdapterState = Arc::new(SyncMutex::new(object));

    let mut container = adam_context::ContextContainer::new();
    container.set(&SESSION_ID_KEY, "test-session".to_string());
    container.set(&AUTH_KEY, None);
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
    let session_context = Arc::new(
        adam_context::callback_context::build_callback_context_from(&*ctx.lock()).unwrap(),
    ) as Arc<dyn adam_definitions::context::SessionContext>;
    EventHarness {
        channel: ChannelContext {
            channel: Arc::new(ChatSdkChannelContext {
                bot,
                thread,
                state: shared.clone(),
                streaming,
                streaming_edit_interval_ms: 0,
            }),
            state: shared,
            ctx,
            session,
        },
        session: session_context,
        events: default_events(DEFAULT_INPUT_ACTION_PREFIX.to_string(), streaming, 0),
    }
}

impl EventHarness {
    fn state(&self) -> ChatSdkChannelState {
        self.channel.channel.state_snapshot()
    }
}

fn event<T: serde::de::DeserializeOwned>(value: JsonValue) -> T {
    serde_json::from_value(value).unwrap()
}

fn thread_state() -> ChatSdkChannelState {
    ChatSdkChannelState {
        thread: Some(serialized_thread()),
        ..Default::default()
    }
}

#[tokio::test]
async fn keeps_authorization_challenges_link_free_outside_direct_messages() {
    let adapter = test_adapter();
    let harness = event_harness(adapter.clone(), true, thread_state());
    (harness.events.authorization_required.clone().unwrap())(
        event(json!({
            "authorization": { "url": "https://connect.example.com/a/sca_1", "userCode": "ABC-123" },
            "description": "Authorization required for notion",
            "name": "notion",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn-1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    assert_eq!(
        adapter.posted(),
        vec![PostedMessage {
            thread_id: THREAD_ID.to_string(),
            message: AdapterPostableMessage::markdown(
                "Authorization required for Notion. Continue in a direct message with this agent."
            ),
        }]
    );
}

#[tokio::test]
async fn does_not_throw_when_the_adapter_s_starttyping_is_not_implemented() {
    let adapter = test_adapter();
    *adapter.start_typing_error.lock() = Some("startTyping");
    let harness = event_harness(adapter.clone(), true, thread_state());
    (harness.events.turn_started.clone().unwrap())(
        event(json!({ "sequence": 0, "turnId": "turn-1" })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        adapter.typing_statuses(),
        vec![Some("Working...".to_string())]
    );
}

#[tokio::test]
async fn finalizes_a_retried_stream_from_the_canonical_completed_message() {
    let adapter = test_adapter();
    let harness = event_harness(adapter.clone(), true, thread_state());
    for message_delta in ["abandoned", "replacement"] {
        (harness.events.message_appended.clone().unwrap())(
            event(json!({
                "messageDelta": message_delta,
                "sequence": 1,
                "stepIndex": 0,
                "turnId": "turn-1",
            })),
            harness.channel.clone(),
            harness.session.clone(),
        )
        .await
        .unwrap();
    }
    (harness.events.message_completed.clone().unwrap())(
        event(json!({
            "finishReason": "stop",
            "message": "replacement",
            "sequence": 1,
            "stepIndex": 0,
            "turnId": "turn-1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    assert_eq!(
        adapter.edited().last(),
        Some(&EditedMessage {
            thread_id: THREAD_ID.to_string(),
            message_id: "posted-1".to_string(),
            message: AdapterPostableMessage::markdown("replacement"),
        })
    );
    assert_eq!(harness.state().anchor_message_id, None);
}

#[tokio::test]
async fn providers_without_edits_publish_only_the_canonical_completed_answer() {
    let adapter = Arc::new(
        TestAdapter::new("test")
            .with_channel(CHANNEL_ID)
            .with_streaming_edits(false),
    );
    let harness = event_harness(adapter.clone(), true, thread_state());
    for message_delta in ["intermediate", " replacement"] {
        (harness.events.message_appended.clone().unwrap())(
            event(
                json!({"messageDelta":message_delta,"sequence":1,"stepIndex":0,"turnId":"turn-1"}),
            ),
            harness.channel.clone(),
            harness.session.clone(),
        )
        .await
        .unwrap();
    }
    assert!(adapter.posted().is_empty());
    assert!(adapter.edited().is_empty());
    (harness.events.message_completed.clone().unwrap())(
        event(json!({"finishReason":"stop","message":"canonical answer","sequence":2,"stepIndex":0,"turnId":"turn-1"})),
        harness.channel.clone(),harness.session.clone(),
    ).await.unwrap();
    assert_eq!(
        adapter.posted(),
        vec![PostedMessage {
            thread_id: THREAD_ID.into(),
            message: AdapterPostableMessage::markdown("canonical answer")
        }]
    );
    assert!(adapter.edited().is_empty());
}

#[tokio::test]
async fn finalizes_the_streamed_anchor_when_a_step_completes_with_tool_calls() {
    let adapter = test_adapter();
    let harness = event_harness(
        adapter.clone(),
        true,
        ChatSdkChannelState {
            anchor_message_id: Some("posted-1".to_string()),
            edit_supported: Some(true),
            stream_step_index: Some(0),
            ..thread_state()
        },
    );
    (harness.events.message_completed.clone().unwrap())(
        event(json!({
            "finishReason": "tool-calls",
            "message": "Let me check that.\nlooking now",
            "sequence": 2,
            "stepIndex": 0,
            "turnId": "turn-1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    assert_eq!(
        adapter.edited(),
        vec![EditedMessage {
            thread_id: THREAD_ID.to_string(),
            message_id: "posted-1".to_string(),
            message: AdapterPostableMessage::markdown("Let me check that.\nlooking now"),
        }]
    );
    assert!(adapter.posted().is_empty());
    assert_eq!(
        harness.state().pending_tool_call_message.as_deref(),
        Some("Let me check that.")
    );
    assert_eq!(harness.state().anchor_message_id, None);
}

#[tokio::test]
async fn does_not_post_intermediate_tool_call_narration_when_streaming_is_off() {
    let adapter = test_adapter();
    let harness = event_harness(adapter.clone(), false, thread_state());
    (harness.events.message_completed.clone().unwrap())(
        event(json!({
            "finishReason": "tool-calls",
            "message": "Let me check that.",
            "sequence": 1,
            "stepIndex": 0,
            "turnId": "turn-1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    assert!(adapter.posted().is_empty());
    assert!(adapter.edited().is_empty());
    assert_eq!(
        harness.state().pending_tool_call_message.as_deref(),
        Some("Let me check that.")
    );
}

// eve `isNotImplemented`: adam's adapter errors are a typed enum, so "by name and by code" is
// the `NotImplemented` variant, and "non-errors" (strings, `null`) cannot reach the function.
#[test]
fn matches_errors_by_name_and_by_code() {
    assert!(crate::not_implemented::is_not_implemented(
        &crate::not_implemented::ChatAdapterError::NotImplemented {
            feature: "startTyping",
        }
    ));
}

#[test]
fn ignores_unrelated_errors_and_non_errors() {
    assert!(!crate::not_implemented::is_not_implemented(
        &crate::not_implemented::ChatAdapterError::Other("boom".into())
    ));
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
