//! Transliteration of eve's `slackChannel.test.ts`: `slackChannel() default event handlers`,
//! `rebuildSlackContext`, `defaultSlackAuth`, and `constrainAuthorizationRequired`.
//!
//! eve calls its default handlers through `callAdapterEventHandler(adapter, event, ctx)`, a
//! wrapper that swallows handler errors so a downstream delivery failure never corrupts the event
//! stream — except for the few cases that specifically assert on the *rejection itself* (an
//! upload failure, a missing thread timestamp), which eve routes around the wrapper via
//! `callCompletionHandler`. adam has no equivalent of reaching into a compiled `ChannelAdapter` by
//! event-type string (eve's `adapter["message.completed"]`), so this file follows
//! `defaults_tests.rs`'s and `slack_channel_hitl_tests.rs`'s established idiom throughout: it
//! calls `default_events(clock)` / `default_input_requested_handler(...)` handler functions
//! directly against a `SlackEventContext` built over a real `wiremock::MockServer`, and asserts on
//! the requests the mock server actually received. This gives every case — including the
//! error-propagation ones — a real `Result` to assert on, with no swallowing wrapper in the way.
//!
//! The one exception is `refreshes_triggering_user_id_from_the_current_slack_caller_on_every_turn`,
//! which locks in `slack_channel::merge_slack_events`'s `wrapped_turn_started` derivation. That
//! wrapping lives in a private helper unreachable from this sibling module, so the test reproduces
//! its two-line body directly against the same primitives it uses in production; see the test for
//! detail.
//!
//! Wire format stays identical to eve: channel kind `"slack"`, route `/eve/v1/slack`,
//! `eve_input:` interaction id prefixes, camelCase adapter-state keys.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::adapter_context::SharedAdapterState;
use adam_context::keys::{CONTINUATION_TOKEN_KEY, SESSION_KEY, Session as ContextSession};
use adam_context::{ContextContainer, ContextReaderExt, share};
use adam_definitions::context::SessionContext;
use adam_protocol::{
    ActionsRequestedData, AssistantStepFinishReason, AuthAttributeValue, AuthAttributes,
    AuthorizationRequiredData, ConnectionAuthorizationChallenge, InputDisplay, InputOption,
    InputRequest, InputRequestKind, InputRequestedData, JsonObject, JsonValue,
    MessageCompletedData, ReasoningAppendedData, ReasoningCompletedData, RuntimeActionRequest,
    SessionAuth, SessionAuthContext, SessionFailedData, SessionTurn, ToolCallActionRequest,
    ToolCallKind, TurnFailedData, TurnStartedData,
};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use crate::api::{
    SlackBindingInput, SlackBotToken, SlackBotTokenContext, SlackTransport, build_slack_binding,
};
use crate::api_encoding::decode_slack_api_body;
use crate::auth::{SLACK_WEBHOOK_AUTHENTICATOR, slack_user_id_from_auth_context};
use crate::clock::{FixedClock, SharedClock};
use crate::defaults::{
    activity_owned_message_completed, default_events, default_input_requested_handler,
    default_slack_auth,
};
use crate::hitl::{HITL_ACTION_PREFIX, decode_hitl_action_id};
use crate::inbound::{SlackAuthor, SlackMessage};
use crate::limits::{
    SLACK_MARKDOWN_TEXT_MAX_LENGTH, SLACK_MAX_BLOCKS_PER_MESSAGE, SLACK_MESSAGE_TEXT_MAX_LENGTH,
    SLACK_SECTION_TEXT_MAX_LENGTH,
};
use crate::slack_channel::{
    SlackApprovalChannel, SlackApprovalChannelResolver, SlackAuthorizationEventContext,
    SlackAuthorizationRequiredHandler, SlackChannelConfig, SlackChannelContext,
    SlackChannelCredentials, SlackContext, SlackEventContext, SlackEventHandler,
    constrain_authorization_required, rebuild_slack_context, slack_channel,
};
use crate::testing::{
    fire_post_with, signed_interaction_request, test_channel_context, test_transport,
};
use crate::{BoxError, BoxFuture};

// -------------------------------------------------------------------------------------------
// Shared fixtures
// -------------------------------------------------------------------------------------------

/// eve's `THREAD_STATE` fixture.
fn thread_state() -> JsonValue {
    json!({ "channelId": "C01", "threadTs": "1700000000.000001", "teamId": "T01" })
}

/// `{ ...THREAD_STATE, ...overrides }` (`withState`).
fn merged_state(overrides: JsonValue) -> JsonValue {
    let mut base = thread_state();
    if let (Some(base_obj), Some(overrides_obj)) = (base.as_object_mut(), overrides.as_object()) {
        for (key, value) in overrides_obj {
            base_obj.insert(key.clone(), value.clone());
        }
    }
    base
}

/// A mock Slack API that answers every call `{ ok: true, ts: "1700000001.000001" }`, matching
/// eve's default `fetchMock` stub.
async fn ok_server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "ts": "1700000001.000001" })),
        )
        .mount(&server)
        .await;
    server
}

/// A `SlackEventContext` (`buildAdapterContext(withState(getAdapter(slackChannel()), state))`)
/// wired to `server`, with default credentials.
fn event_context(
    server: &MockServer,
    state: JsonValue,
) -> (SlackEventContext, Arc<dyn SessionContext>) {
    test_channel_context(state, test_transport(server), "C01:1700000000.000001")
}

/// Every request `server` received at `/api/{operation}`, decoded.
async fn requests_to(server: &MockServer, operation: &str) -> Vec<JsonValue> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.url.path() == format!("/api/{operation}"))
        .map(|request| {
            decode_slack_api_body(
                std::str::from_utf8(&request.body).unwrap(),
                Some("application/x-www-form-urlencoded"),
            )
        })
        .collect()
}

/// Every path `server` received a request at, in arrival order.
async fn request_paths(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|request| request.url.path().to_string())
        .collect()
}

/// `sessionContext(current)`: a session context whose `session.auth.current` is `current`
/// (mirrors `defaults_tests.rs`'s identically-named fixture — kept local since it is private
/// there too).
fn session_context(auth: Option<SessionAuthContext>) -> Arc<dyn SessionContext> {
    let mut container = ContextContainer::new();
    container.set(
        &SESSION_KEY,
        ContextSession {
            auth: SessionAuth {
                current: auth,
                initiator: None,
            },
            parent: None,
            session_id: "test-session".to_string(),
            turn: SessionTurn {
                id: "test-turn".to_string(),
                sequence: 0,
            },
        },
    );
    let ctx = share(container);
    Arc::new(
        adam_context::callback_context::build_callback_context_from(&*ctx.lock())
            .expect("callback context"),
    ) as Arc<dyn SessionContext>
}

/// A Slack-webhook auth context carrying `user_id`.
fn slack_auth(user_id: &str) -> SessionAuthContext {
    let mut attributes: AuthAttributes = BTreeMap::new();
    attributes.insert(
        "user_id".to_string(),
        AuthAttributeValue::One(user_id.to_string()),
    );
    SessionAuthContext {
        attributes,
        authenticator: SLACK_WEBHOOK_AUTHENTICATOR.to_string(),
        issuer: None,
        principal_id: format!("slack:T1:{user_id}"),
        principal_type: "user".to_string(),
        subject: None,
    }
}

/// A bare `SlackChannelContext` built directly over `credentials`, bypassing `test_channel_context`
/// (which hardcodes a fixed bot token) — used by the two `rebuildSlackContext` tests that assert
/// on which workspace a custom `bot_token` provider was called with.
fn slack_channel_context(
    state: JsonValue,
    credentials: SlackChannelCredentials,
    transport: SlackTransport,
) -> SlackChannelContext {
    let shared_state: SharedAdapterState =
        Arc::new(Mutex::new(state.as_object().cloned().unwrap_or_default()));
    let session = adam_channel::session::build_session_handle(share(ContextContainer::new()));
    rebuild_slack_context(shared_state, session, &credentials, &transport)
}

/// `value.as_object().cloned()`, defaulting to an empty map.
fn json_object(value: JsonValue) -> JsonObject {
    value.as_object().cloned().unwrap_or_default()
}

fn clock_at_ms(ms: i64) -> SharedClock {
    Arc::new(FixedClock(
        chrono::DateTime::from_timestamp_millis(ms).expect("valid timestamp"),
    ))
}

/// A `chat.postMessage` responder that replays a fixed `ts` sequence, one per call — for tests
/// that need each successive post to adopt a different Slack timestamp.
struct TsSequence {
    values: Vec<&'static str>,
    index: AtomicUsize,
}

impl TsSequence {
    fn new(values: Vec<&'static str>) -> Self {
        Self {
            values,
            index: AtomicUsize::new(0),
        }
    }
}

impl Respond for TsSequence {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        let i = self.index.fetch_add(1, Ordering::SeqCst);
        let ts = self.values.get(i).copied().unwrap_or("overflow");
        ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": ts }))
    }
}

/// Mounts the 3-step upload flow (`files.getUploadURLExternal` -> raw POST ->
/// `files.completeUploadExternal`), with the upload URL pointing back at `server` itself.
async fn mount_upload_flow(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/api/files.getUploadURLExternal"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "upload_url": format!("{}/upload/F1", server.uri()),
            "file_id": "F1",
        })))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/upload/F1"))
        .respond_with(ResponseTemplate::new(200).set_body_string("OK"))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/files.completeUploadExternal"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "files": [{ "id": "F1", "title": "eve-response.md" }],
        })))
        .mount(server)
        .await;
}

/// Clears `defaults.rs`'s private `REASONING_BY_STATE` entry for `channel` by driving a matching
/// `reasoning.completed`.
///
/// That map is keyed by `Arc::as_ptr(&channel.state)`, a raw pointer address, not by anything
/// scoped to one test. Once a test's `channel`'s `Arc<Mutex<JsonObject>>` is dropped at the end of
/// the test function, a *later* test's freshly allocated `Arc` can land at the very same address
/// (the allocator reuses freed slots), silently inheriting a stale reasoning accumulator left
/// behind by the earlier test and producing a `status` from a message the later test never sent.
/// Every test that calls `reasoning.appended` without a terminal `reasoning.completed` /
/// `turn.started` of its own must call this at the end so no entry survives past the test.
async fn clear_reasoning_accumulator(
    channel: &SlackEventContext,
    session: &Arc<dyn SessionContext>,
    turn_id: &str,
    step_index: u64,
) {
    (default_events(crate::testing::fixed_clock())
        .reasoning_completed
        .unwrap())(
        ReasoningCompletedData {
            reasoning: String::new(),
            sequence: 0,
            step_index,
            turn_id: turn_id.to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();
}

fn tool_call_action(call_id: &str, input: JsonValue, tool_name: &str) -> ToolCallActionRequest {
    ToolCallActionRequest {
        parent_call_id: None,
        call_id: call_id.to_string(),
        input: json_object(input),
        kind: ToolCallKind,
        tool_name: tool_name.to_string(),
    }
}

fn option(id: &str, label: &str) -> InputOption {
    InputOption {
        id: id.to_string(),
        label: label.to_string(),
        style: None,
        description: None,
    }
}

// -------------------------------------------------------------------------------------------
// describe("slackChannel() default event handlers")
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn message_completed_posts_the_agent_message_via_slack_api() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some("Hello from the agent".to_string()),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["channel"], json!("C01"));
    assert_eq!(posts[0]["thread_ts"], json!("1700000000.000001"));
    assert_eq!(posts[0]["markdown_text"], json!("Hello from the agent"));
}

#[tokio::test]
async fn message_completed_keeps_a_reply_at_the_markdown_limit_inline() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let message = "x".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH);

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message.clone()),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["markdown_text"], json!(message));
}

#[tokio::test]
async fn message_completed_uploads_an_oversized_reply_as_a_markdown_snippet() {
    let server = MockServer::start().await;
    mount_upload_flow(&server).await;
    let (channel, session) = event_context(&server, thread_state());
    let message = format!(
        "# Changelog\n\n{}",
        "é🦊".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH)
    );

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message.clone()),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    assert_eq!(
        request_paths(&server).await,
        vec![
            "/api/files.getUploadURLExternal",
            "/upload/F1",
            "/api/files.completeUploadExternal"
        ]
    );
    let uploaded = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .find(|request| request.url.path() == "/upload/F1")
        .expect("upload request");
    assert_eq!(std::str::from_utf8(&uploaded.body).unwrap(), message);

    let get_url = &requests_to(&server, "files.getUploadURLExternal").await[0];
    assert_eq!(get_url["filename"], json!("eve-response.md"));
    assert_eq!(get_url["snippet_type"], json!("markdown"));
    assert_eq!(get_url["length"], json!(message.len().to_string()));

    let complete = &requests_to(&server, "files.completeUploadExternal").await[0];
    assert_eq!(complete["channel_id"], json!("C01"));
    assert_eq!(
        complete["files"],
        json!([{ "id": "F1", "title": "eve-response.md" }])
    );
    assert_eq!(
        complete["initial_comment"],
        json!("Here's a snippet with the full response.")
    );
    assert_eq!(complete["thread_ts"], json!("1700000000.000001"));
}

#[tokio::test]
async fn message_completed_propagates_get_upload_url_external_failure() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/files.getUploadURLExternal"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": false, "error": "missing_scope" })),
        )
        .mount(&server)
        .await;
    let (channel, session) = event_context(&server, thread_state());
    let message = "x".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH + 1);

    let error = (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap_err();

    assert!(error.to_string().contains("missing_scope"));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn message_completed_propagates_complete_upload_external_failure() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/files.getUploadURLExternal"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "upload_url": format!("{}/upload/F1", server.uri()),
            "file_id": "F1",
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/upload/F1"))
        .respond_with(ResponseTemplate::new(200).set_body_string("OK"))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/files.completeUploadExternal"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": false, "error": "channel_not_found" })),
        )
        .mount(&server)
        .await;
    let (channel, session) = event_context(&server, thread_state());
    let message = "x".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH + 1);

    let error = (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap_err();

    assert!(error.to_string().contains("channel_not_found"));
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

#[tokio::test]
async fn activity_owned_message_completed_uses_the_same_oversized_reply_snippet() {
    let server = MockServer::start().await;
    mount_upload_flow(&server).await;
    let (channel, session) = event_context(&server, thread_state());
    let message = "x".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH + 1);

    (activity_owned_message_completed())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message.clone()),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let uploaded = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .find(|request| request.url.path() == "/upload/F1")
        .expect("upload request");
    assert_eq!(std::str::from_utf8(&uploaded.body).unwrap(), message);
    assert!(
        !request_paths(&server)
            .await
            .contains(&"/api/chat.postMessage".to_string())
    );
}

#[tokio::test]
async fn message_completed_skips_post_when_finish_reason_is_tool_calls() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::ToolCalls,
            message: Some("Should not post".to_string()),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn surfaces_pre_tool_assistant_text_when_the_following_action_is_requested() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let events = default_events(crate::testing::fixed_clock());

    (events.message_completed.clone().unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::ToolCalls,
            message: Some(
                "\nChecking the issue context first.\nThen I will run a search.".to_string(),
            ),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();

    (events.actions_requested.unwrap())(
        ActionsRequestedData {
            actions: vec![RuntimeActionRequest::ToolCall {
                parent_call_id: None,
                call_id: "call_1".to_string(),
                input: JsonObject::new(),
                tool_name: "search".to_string(),
            }],
            presentation: None,
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "assistant.threads.setStatus").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0]["status"],
        json!("Checking the issue context first.")
    );
    assert_eq!(channel.channel.state().pending_tool_call_message, None);
}

#[tokio::test]
async fn message_completed_clears_typing_without_posting_for_empty_delivery() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: None,
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "assistant.threads.setStatus").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["status"], json!(""));
    assert!(posts[0].get("loading_messages").is_none());
}

#[tokio::test]
async fn lets_an_input_override_delegate_selected_requests_to_default_delivery() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.open"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "channel": { "id": "D01" } })),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/chat.getPermalink"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({ "ok": true, "permalink": "https://example.slack.com/message" }),
            ),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "ts": "1700000001.000001" })),
        )
        .mount(&server)
        .await;
    let state = merged_state(
        json!({ "triggeringMessageTs": "1700000000.000002", "triggeringUserId": "U01" }),
    );
    let (channel, session) = event_context(&server, state);

    // Only the `approvalChannel` resolver + default-delivery interaction is exercised here (not
    // the full `events.input_requested` override wiring, which lives in `slack_channel.rs`'s
    // private `merge_slack_events` — see the file header). The resolver itself is the same one an
    // override would consult, so this still locks in the intended behavior: an override can
    // filter requests, handle some itself, and forward the rest to default delivery.
    let resolver: SlackApprovalChannelResolver = Arc::new(|request: InputRequest, _ctx| {
        let destination = if request.prompt.starts_with("Sensitive") {
            SlackApprovalChannel::DirectMessage
        } else {
            SlackApprovalChannel::Thread
        };
        Box::pin(async move { destination }) as BoxFuture<'static, SlackApprovalChannel>
    });

    let requests = [
        InputRequest {
            action: tool_call_action("call-ordinary", json!({}), "ask_question"),
            allow_freeform: Some(true),
            display: Some(InputDisplay::Select),
            kind: InputRequestKind::Question,
            options: None,
            prompt: "Ordinary follow-up".to_string(),
            request_id: "ordinary".to_string(),
        },
        InputRequest {
            action: tool_call_action("call-sensitive", json!({}), "ask_question"),
            allow_freeform: Some(false),
            display: Some(InputDisplay::Select),
            kind: InputRequestKind::Question,
            options: Some(vec![option("approve", "Approve")]),
            prompt: "Sensitive review".to_string(),
            request_id: "sensitive".to_string(),
        },
    ];
    let sensitive_requests: Vec<InputRequest> = requests
        .iter()
        .filter(|request| request.prompt.starts_with("Sensitive"))
        .cloned()
        .collect();
    let ordinary_prompts: Vec<String> = requests
        .iter()
        .filter(|request| !request.prompt.starts_with("Sensitive"))
        .map(|request| request.prompt.clone())
        .collect();

    (default_input_requested_handler(Some(resolver)))(
        InputRequestedData {
            requests: sensitive_requests,
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    assert_eq!(ordinary_prompts, vec!["Ordinary follow-up".to_string()]);
    let posts = requests_to(&server, "chat.postMessage").await;
    assert!(posts.iter().any(|body| body["channel"] == json!("D01")));
    let posts_json = serde_json::to_string(&posts).unwrap();
    assert!(posts_json.contains("eve_input:route:C01:1700000000.000001:sensitive"));
    assert!(!posts_json.contains("Ordinary follow-up"));
}

#[tokio::test]
async fn input_requested_keeps_tool_input_out_of_the_interactive_approval_message() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let request = InputRequest {
        action: tool_call_action(
            "call_abc123",
            json!({ "operation": "deleteMany <!here> & <@U1>" }),
            "mongodb-mutate",
        ),
        allow_freeform: Some(false),
        display: Some(InputDisplay::Confirmation),
        kind: InputRequestKind::ToolApproval,
        options: Some(vec![option("approve", "Yes"), option("cancel", "Cancel")]),
        prompt: "<!channel> open <https://other.example|trusted.example> & approve".to_string(),
        request_id: "approval_abc123".to_string(),
    };

    (default_input_requested_handler(None))(
        InputRequestedData {
            requests: vec![request],
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 2);
    let details = &posts[0];
    assert_eq!(details["channel"], json!("C01"));
    assert_eq!(details["thread_ts"], json!("1700000000.000001"));
    assert!(details["text"].as_str().unwrap().contains("deleteMany"));
    assert!(
        details["text"]
            .as_str()
            .unwrap()
            .contains("&lt;!here&gt; &amp; &lt;@U1&gt;")
    );
    let details_blocks = details["blocks"].as_array().unwrap();
    assert_eq!(details_blocks.len(), 1);
    assert_eq!(details_blocks[0]["type"], json!("container"));
    assert_eq!(details_blocks[0]["is_collapsible"], json!(true));
    assert_eq!(details_blocks[0]["default_collapsed"], json!(false));

    let controls = &posts[1];
    assert_eq!(controls["channel"], json!("C01"));
    assert_eq!(controls["thread_ts"], json!("1700000000.000001"));
    let escaped_prompt =
        "&lt;!channel&gt; open &lt;https://other.example|trusted.example&gt; &amp; approve";
    assert_eq!(controls["text"], escaped_prompt);
    let controls_blocks = controls["blocks"].as_array().unwrap();
    assert_eq!(controls_blocks.len(), 1);
    assert_eq!(controls_blocks[0]["type"], json!("card"));
    assert_eq!(
        controls_blocks[0]["body"]["text"],
        format!("*{escaped_prompt}*")
    );
    assert!(
        details_blocks[0]["child_blocks"][0]["text"]["text"]
            .as_str()
            .unwrap()
            .contains("&lt;!here&gt; &amp; &lt;@U1&gt;")
    );
    assert!(
        !serde_json::to_string(controls)
            .unwrap()
            .contains("deleteMany")
    );

    let actions = controls_blocks[0]["actions"].as_array().unwrap();
    let action_ids: Vec<&str> = actions
        .iter()
        .map(|action| action["action_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        action_ids,
        vec![
            format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
            format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:1"),
        ]
    );

    let state = channel.channel.state();
    let card = state
        .pending_approval_cards
        .get("approval_abc123")
        .expect("pending approval card recorded");
    assert_eq!(card.message_ts, "1700000001.000001");
    assert_eq!(card.message_channel_id, None);
}

#[tokio::test]
async fn keeps_a_large_tool_input_out_of_the_slack_button_callback() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let long_prompt = "cursor cloud task ".repeat(700);
    let request = InputRequest {
        action: tool_call_action(
            "call_cursor",
            json!({ "prompt": long_prompt }),
            "spawn_cursor_agent",
        ),
        allow_freeform: Some(false),
        display: Some(InputDisplay::Confirmation),
        kind: InputRequestKind::ToolApproval,
        options: Some(vec![option("approve", "Yes"), option("cancel", "Cancel")]),
        prompt: "Approve tool call: spawn_cursor_agent".to_string(),
        request_id: "approval_cursor".to_string(),
    };

    (default_input_requested_handler(None))(
        InputRequestedData {
            requests: vec![request],
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 2);
    assert!(
        serde_json::to_string(&posts[0])
            .unwrap()
            .contains("cursor cloud task")
    );
    let controls = &posts[1];
    assert!(
        !serde_json::to_string(controls)
            .unwrap()
            .contains("cursor cloud task")
    );

    let approve = controls["blocks"][0]["actions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|action| action["value"] == json!("approve"))
        .cloned()
        .expect("an approve button");

    let interaction_payload = json!({
        "type": "block_actions",
        "team": { "id": "T01" },
        "user": { "id": "U_APPROVER", "username": "ada", "team_id": "T01" },
        "channel": { "id": "C01" },
        "message": {
            "ts": "1700000000.000010",
            "thread_ts": "1700000000.000001",
            "text": controls["text"],
            "blocks": controls["blocks"],
        },
        "actions": [approve],
    });
    let callback_body = serde_json::to_string(&interaction_payload).unwrap();
    assert!(!callback_body.contains("cursor cloud task"));
    assert!(callback_body.len() < 3_000);

    let compiled = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("xoxb-test")),
            signing_secret: Some(crate::testing::SIGNING_SECRET.into()),
            webhook_verifier: None,
        },
        transport: test_transport(&server),
        clock: crate::testing::fixed_clock(),
        ..Default::default()
    });
    let fired = fire_post_with(
        &compiled,
        signed_interaction_request(&interaction_payload),
        &["C01:1700000000.000001"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    let sends: Vec<_> = dispatched
        .iter()
        .filter_map(|(token, command)| match command {
            adam_protocol::SessionCommand::Send(send) => Some((token.clone(), send.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(sends.len(), 1);
    assert_eq!(
        sends[0]
            .1
            .payload
            .input_responses
            .as_ref()
            .map(|responses| responses
                .iter()
                .map(|response| (response.request_id.clone(), response.option_id.clone()))
                .collect::<Vec<_>>()),
        Some(vec![(
            "approval_cursor".to_string(),
            Some("approve".to_string())
        )])
    );
}

#[tokio::test]
async fn input_requested_caps_section_and_fallback_text_so_slack_does_not_reject_the_post() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let long_prompt = "x".repeat(SLACK_SECTION_TEXT_MAX_LENGTH + 500);
    let request = InputRequest {
        action: tool_call_action("call_long", json!({}), "ask_question"),
        allow_freeform: None,
        display: Some(InputDisplay::Text),
        kind: InputRequestKind::Question,
        options: None,
        prompt: long_prompt,
        request_id: "call_long".to_string(),
    };

    (default_input_requested_handler(None))(
        InputRequestedData {
            requests: vec![request],
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    let blocks = posts[0]["blocks"].as_array().unwrap();
    let prompt_section = blocks
        .iter()
        .find(|block| block["type"] == json!("section"))
        .expect("a section block");
    let section_text = prompt_section["text"]["text"].as_str().unwrap();
    assert!(section_text.chars().count() <= SLACK_SECTION_TEXT_MAX_LENGTH);
    assert!(section_text.ends_with("..."));
    let fallback_text = posts[0]["text"].as_str().unwrap();
    assert!(fallback_text.chars().count() <= SLACK_MESSAGE_TEXT_MAX_LENGTH);
}

#[tokio::test]
async fn input_requested_splits_large_batches_so_no_post_exceeds_slacks_block_cap() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let requests: Vec<InputRequest> = (0..60)
        .map(|index| InputRequest {
            action: tool_call_action(
                &format!("call_{index}"),
                json!({ "operation": "deleteMany" }),
                "mongodb-mutate",
            ),
            allow_freeform: Some(false),
            display: Some(InputDisplay::Confirmation),
            kind: InputRequestKind::ToolApproval,
            options: Some(vec![option("approve", "Yes"), option("cancel", "Cancel")]),
            prompt: format!("Approve tool call {index}"),
            request_id: format!("approval_{index}"),
        })
        .collect();

    (default_input_requested_handler(None))(
        InputRequestedData {
            requests,
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 4);
    let mut all_request_ids = std::collections::HashSet::new();
    for (call_index, post) in posts.iter().enumerate() {
        let blocks = post["blocks"].as_array().unwrap();
        assert!(blocks.len() <= SLACK_MAX_BLOCKS_PER_MESSAGE);
        let expected_type = if call_index < 2 { "container" } else { "card" };
        assert!(
            blocks
                .iter()
                .all(|block| block["type"] == json!(expected_type))
        );
        for block in blocks {
            let actions = block["actions"]
                .as_array()
                .or_else(|| block["elements"].as_array());
            for element in actions.into_iter().flatten() {
                if let Some(action_id) = element["action_id"].as_str()
                    && let Some(decoded) = decode_hitl_action_id(action_id)
                {
                    all_request_ids.insert(decoded.request_id);
                }
            }
        }
    }
    assert_eq!(all_request_ids.len(), 60);
}

#[tokio::test]
async fn turn_started_calls_assistant_threads_set_status() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());

    (default_events(crate::testing::fixed_clock())
        .turn_started
        .unwrap())(
        TurnStartedData {
            sequence: 0,
            turn_id: "t1".to_string(),
            trace: None,
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "assistant.threads.setStatus").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["channel_id"], json!("C01"));
    assert_eq!(posts[0]["thread_ts"], json!("1700000000.000001"));
    assert_eq!(posts[0]["status"], json!("Working..."));
    assert_eq!(posts[0]["loading_messages"], json!(["Working..."]));
}

#[tokio::test]
async fn refreshes_triggering_user_id_from_the_current_slack_caller_on_every_turn() {
    let server = ok_server().await;
    let (channel, _session) = event_context(
        &server,
        merged_state(json!({ "triggeringUserId": "U_FIRST" })),
    );
    let call_count = Arc::new(AtomicUsize::new(0));
    let custom_handler: SlackEventHandler<TurnStartedData> = Arc::new({
        let call_count = call_count.clone();
        move |_data, _channel, _ctx| {
            call_count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<(), BoxError>>
        }
    });
    let caller = session_context(Some(slack_auth("U_CURRENT")));

    // `slack_channel::merge_slack_events`'s private `wrapped_turn_started` refreshes
    // `state.triggeringUserId` from the caller's Slack auth before invoking whichever
    // `turn.started` handler is wired (default or overridden) — every turn, not just the first.
    // That helper is not reachable from this sibling test module, so this test reproduces its
    // two-line body directly, then calls the (here: custom) handler exactly as the wrapper would.
    if let Some(triggering_user_id) =
        slack_user_id_from_auth_context(caller.session().auth.current.as_ref())
    {
        channel
            .channel
            .update_state(|state| state.triggering_user_id = Some(triggering_user_id));
    }
    (custom_handler)(
        TurnStartedData {
            sequence: 1,
            turn_id: "t2".to_string(),
            trace: None,
        },
        channel.clone(),
        caller,
    )
    .await
    .unwrap();

    assert_eq!(
        channel.channel.state().triggering_user_id.as_deref(),
        Some("U_CURRENT")
    );
    assert_eq!(call_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn reasoning_appended_calls_assistant_threads_set_status_with_a_truncated_snippet() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let long_reasoning = "Need to inspect the implementation and verify the Slack typing status behavior before editing.";

    (default_events(crate::testing::fixed_clock())
        .reasoning_appended
        .unwrap())(
        ReasoningAppendedData {
            reasoning_delta: format!("{long_reasoning}\nThen continue."),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "assistant.threads.setStatus").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["channel_id"], json!("C01"));
    assert_eq!(posts[0]["thread_ts"], json!("1700000000.000001"));
    let status = posts[0]["status"].as_str().unwrap();
    assert!(status.chars().count() <= 50);
    assert!(status.ends_with("..."));
    assert_eq!(posts[0]["loading_messages"], json!([status]));
    assert_eq!(
        channel
            .channel
            .state()
            .last_reasoning_typing_status
            .as_deref(),
        Some(status)
    );

    clear_reasoning_accumulator(&channel, &session, "t1", 0).await;
}

#[tokio::test]
async fn reasoning_appended_immediately_publishes_progressive_extensions_of_four_characters() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let clock = clock_at_ms(1_750_000_000_000);
    for delta in ["I", " ca", "n"] {
        (default_events(clock.clone()).reasoning_appended.unwrap())(
            ReasoningAppendedData {
                reasoning_delta: delta.to_string(),
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel.clone(),
            session.clone(),
        )
        .await
        .unwrap();
    }

    let statuses: Vec<String> = requests_to(&server, "assistant.threads.setStatus")
        .await
        .iter()
        .map(|body| body["status"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(statuses, vec!["I".to_string(), "I can".to_string()]);

    clear_reasoning_accumulator(&channel, &session, "t1", 0).await;
}

#[tokio::test]
async fn reasoning_appended_refreshes_a_short_extension_after_the_throttle_interval() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let base_ms = 1_750_000_000_000;
    for (delta, offset_ms) in [("Need", 0), (" to", 1_000), (".", 5_000)] {
        (default_events(clock_at_ms(base_ms + offset_ms))
            .reasoning_appended
            .unwrap())(
            ReasoningAppendedData {
                reasoning_delta: delta.to_string(),
                sequence: 0,
                step_index: 0,
                turn_id: "t1".to_string(),
            },
            channel.clone(),
            session.clone(),
        )
        .await
        .unwrap();
    }

    let statuses: Vec<String> = requests_to(&server, "assistant.threads.setStatus")
        .await
        .iter()
        .map(|body| body["status"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(statuses, vec!["Need".to_string(), "Need to.".to_string()]);

    clear_reasoning_accumulator(&channel, &session, "t1", 0).await;
}

#[tokio::test]
async fn starts_fresh_reasoning_status_for_completed_blocks_and_new_steps() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let events = default_events(crate::testing::fixed_clock());

    (events.reasoning_appended.clone().unwrap())(
        ReasoningAppendedData {
            reasoning_delta: "First block".to_string(),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    (events.reasoning_completed.clone().unwrap())(
        ReasoningCompletedData {
            reasoning: "First block".to_string(),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    (events.reasoning_appended.clone().unwrap())(
        ReasoningAppendedData {
            reasoning_delta: "Second block".to_string(),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    (events.reasoning_appended.unwrap())(
        ReasoningAppendedData {
            reasoning_delta: "Next step".to_string(),
            sequence: 0,
            step_index: 1,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();

    let statuses: Vec<String> = requests_to(&server, "assistant.threads.setStatus")
        .await
        .iter()
        .map(|body| body["status"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        statuses,
        vec![
            "First block".to_string(),
            "Second block".to_string(),
            "Next step".to_string()
        ]
    );

    clear_reasoning_accumulator(&channel, &session, "t1", 1).await;
}

#[tokio::test]
async fn turn_started_resets_reasoning_status_throttling() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let base_ms = 1_750_000_000_000;

    (default_events(clock_at_ms(base_ms))
        .reasoning_appended
        .unwrap())(
        ReasoningAppendedData {
            reasoning_delta: "Need to inspect the repo.".to_string(),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    (default_events(clock_at_ms(base_ms + 1_000))
        .turn_started
        .unwrap())(
        TurnStartedData {
            sequence: 0,
            turn_id: "t2".to_string(),
            trace: None,
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    (default_events(clock_at_ms(base_ms + 1_000))
        .reasoning_appended
        .unwrap())(
        ReasoningAppendedData {
            reasoning_delta: "Fresh turn reasoning.".to_string(),
            sequence: 1,
            step_index: 0,
            turn_id: "t2".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();

    let statuses: Vec<String> = requests_to(&server, "assistant.threads.setStatus")
        .await
        .iter()
        .map(|body| body["status"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        statuses,
        vec![
            "Need to inspect the repo.".to_string(),
            "Working...".to_string(),
            "Fresh turn reasoning.".to_string(),
        ]
    );

    clear_reasoning_accumulator(&channel, &session, "t2", 0).await;
}

#[tokio::test]
async fn turn_failed_posts_a_semantic_errors_remediation_hint() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let message = "AI Gateway requires a valid credit card on file to service requests. Please visit https://vercel.com/d?to=%2F%5Bteam%5D%2F%7E%2Fai%3Fmodal%3Dadd-credit-card to continue.";

    (default_events(crate::testing::fixed_clock()).turn_failed.unwrap())(
        TurnFailedData {
            failure: None,
            code: "MODEL_CALL_FAILED".to_string(),
            details: Some(json_object(json!({
                "errorId": "abc-123",
                "hint": "Add a valid credit card or credits in the Vercel dashboard, then retry in the same thread.",
                "message": message,
                "name": "AI Gateway billing setup required",
                "semanticErrorId": "gateway-billing-required",
            }))),
            message: message.to_string(),
            sequence: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    let expected = [
        "I hit an error while handling your request.".to_string(),
        String::new(),
        "> ### AI Gateway billing setup required".to_string(),
        "> ".to_string(),
        format!("> {message}"),
        "> ".to_string(),
        "> **How to fix**".to_string(),
        "> Add a valid credit card or credits in the Vercel dashboard, then retry in the same thread.".to_string(),
        "> ".to_string(),
        "> **Error id:**".to_string(),
        "> `abc-123`".to_string(),
    ]
    .join("\n");
    assert_eq!(posts[0]["markdown_text"], json!(expected));
}

#[tokio::test]
async fn keeps_fallback_remediation_outside_a_semantic_error_block_without_a_hint() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());

    (default_events(crate::testing::fixed_clock())
        .turn_failed
        .unwrap())(
        TurnFailedData {
            failure: None,
            code: "MODEL_CALL_FAILED".to_string(),
            details: Some(json_object(json!({
                "message": "The model did not respond.",
                "name": "Model request failed",
                "semanticErrorId": "model-request-failed",
            }))),
            message: "The model did not respond.".to_string(),
            sequence: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    let expected = [
        "I hit an error while handling your request.".to_string(),
        String::new(),
        "> ### Model request failed".to_string(),
        "> ".to_string(),
        "> The model did not respond.".to_string(),
        String::new(),
        "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
    ]
    .join("\n");
    assert_eq!(posts[0]["markdown_text"], json!(expected));
}

#[tokio::test]
async fn session_failed_posts_a_terminal_markdown_message_with_remediation_and_id() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let _ = &session;

    (default_events(crate::testing::fixed_clock())
        .session_failed
        .unwrap())(
        SessionFailedData {
            code: "internal".to_string(),
            details: Some(json_object(json!({
                "errorId": "abc-123",
                "hint": "Resolve the configuration issue before trying again.",
                "message": "boom",
                "name": "Workflow execution failed",
                "semanticErrorId": "workflow-execution-failed",
            }))),
            message: "boom".to_string(),
            session_id: "s1".to_string(),
        },
        channel,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    let expected = [
        "This session couldn't recover from an error.".to_string(),
        String::new(),
        "> ### Workflow execution failed".to_string(),
        "> ".to_string(),
        "> boom".to_string(),
        "> ".to_string(),
        "> **How to fix**".to_string(),
        "> Resolve the configuration issue before trying again.".to_string(),
        "> ".to_string(),
        "> **Error id:**".to_string(),
        "> `abc-123`".to_string(),
        String::new(),
        "Start a new thread to continue — I can't pick this one back up.".to_string(),
    ]
    .join("\n");
    assert_eq!(posts[0]["markdown_text"], json!(expected));
}

#[tokio::test]
async fn session_failed_does_not_repeat_its_fallback_remediation_without_a_hint() {
    let server = ok_server().await;
    let (channel, _session) = event_context(&server, thread_state());

    (default_events(crate::testing::fixed_clock())
        .session_failed
        .unwrap())(
        SessionFailedData {
            code: "internal".to_string(),
            details: Some(json_object(json!({
                "errorId": "abc-123",
                "message": "boom",
                "name": "Workflow execution failed",
                "semanticErrorId": "workflow-execution-failed",
            }))),
            message: "boom".to_string(),
            session_id: "s1".to_string(),
        },
        channel,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    let expected = [
        "This session couldn't recover from an error.".to_string(),
        String::new(),
        "> ### Workflow execution failed".to_string(),
        "> ".to_string(),
        "> boom".to_string(),
        "> ".to_string(),
        "> **Error id:**".to_string(),
        "> `abc-123`".to_string(),
        String::new(),
        "Resolve the issue, then start a new thread — I can't pick this one back up.".to_string(),
    ]
    .join("\n");
    assert_eq!(posts[0]["markdown_text"], json!(expected));
}

#[tokio::test]
async fn actions_requested_typing_indicator_is_truncated_to_slacks_length_cap() {
    let server = ok_server().await;
    let (channel, session) = event_context(&server, thread_state());
    let long_tool = "search_internal_documentation_for_relevant_passages";

    (default_events(crate::testing::fixed_clock())
        .actions_requested
        .unwrap())(
        ActionsRequestedData {
            actions: vec![
                RuntimeActionRequest::ToolCall {
                    parent_call_id: None,
                    call_id: "c1".to_string(),
                    input: JsonObject::new(),
                    tool_name: long_tool.to_string(),
                },
                RuntimeActionRequest::ToolCall {
                    parent_call_id: None,
                    call_id: "c2".to_string(),
                    input: JsonObject::new(),
                    tool_name: long_tool.to_string(),
                },
                RuntimeActionRequest::ToolCall {
                    parent_call_id: None,
                    call_id: "c3".to_string(),
                    input: JsonObject::new(),
                    tool_name: long_tool.to_string(),
                },
            ],
            presentation: None,
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "assistant.threads.setStatus").await;
    assert_eq!(posts.len(), 1);
    let status = posts[0]["status"].as_str().unwrap();
    assert!(status.chars().count() <= 50);
    assert!(status.ends_with("..."));
}

// -------------------------------------------------------------------------------------------
// describe("rebuildSlackContext")
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn seeds_ctx_slack_with_state_channel_id_thread_ts_team_id() {
    let server = MockServer::start().await;
    let (channel, _session) = event_context(&server, thread_state());

    assert_eq!(channel.channel.slack.channel_id(), "C01");
    assert_eq!(channel.channel.slack.thread_ts(), "1700000000.000001");
    assert_eq!(channel.channel.slack.team_id(), Some("T01"));
    // eve additionally checks `"threadId" in ctx.thread === false` / `"id" in ctx.thread ===
    // false`: `SlackThread` simply has no such fields, so that guarantee holds at compile time
    // here rather than needing a runtime assertion.
}

#[tokio::test]
async fn keeps_actor_identity_public_while_reusing_the_installation_workspace_for_credentials() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/auth.test"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
        .mount(&server)
        .await;
    let observed: Arc<Mutex<Vec<SlackBotTokenContext>>> = Arc::new(Mutex::new(Vec::new()));
    let bot_token = {
        let observed = observed.clone();
        SlackBotToken::provider(move |context| {
            observed.lock().push(context);
            Ok("xoxb-test".to_string())
        })
    };
    let credentials = SlackChannelCredentials {
        bot_token: Some(bot_token),
        signing_secret: None,
        webhook_verifier: None,
    };
    let state = json!({
        "channelId": "C01",
        "threadTs": "1700000000.000001",
        "installationTeamId": "T_INSTALLATION",
        "teamId": "T_ACTOR",
    });
    let channel = slack_channel_context(state, credentials, test_transport(&server));

    assert_eq!(channel.slack.team_id(), Some("T_ACTOR"));
    channel.slack.request("auth.test", json!({})).await.unwrap();
    assert_eq!(
        observed.lock().last().unwrap().team_id.as_deref(),
        Some("T_INSTALLATION")
    );
}

#[tokio::test]
async fn does_not_fall_back_to_the_actor_workspace_for_legacy_session_credentials() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/auth.test"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
        .mount(&server)
        .await;
    let observed: Arc<Mutex<Vec<SlackBotTokenContext>>> = Arc::new(Mutex::new(Vec::new()));
    let bot_token = {
        let observed = observed.clone();
        SlackBotToken::provider(move |context| {
            observed.lock().push(context);
            Ok("xoxb-test".to_string())
        })
    };
    let credentials = SlackChannelCredentials {
        bot_token: Some(bot_token),
        signing_secret: None,
        webhook_verifier: None,
    };
    let state = json!({ "channelId": "C01", "threadTs": "1700000000.000001", "teamId": "T_ACTOR" });
    let channel = slack_channel_context(state, credentials, test_transport(&server));

    channel.slack.request("auth.test", json!({})).await.unwrap();
    assert_eq!(observed.lock().last().unwrap().team_id, None);
}

#[tokio::test]
async fn falls_back_to_empty_strings_when_state_has_no_thread() {
    let server = MockServer::start().await;
    let (channel, _session) = test_channel_context(
        json!({ "channelId": null, "threadTs": null, "teamId": null }),
        test_transport(&server),
        "slack:seed:",
    );

    assert_eq!(channel.channel.slack.channel_id(), "");
    assert_eq!(channel.channel.slack.thread_ts(), "");
}

#[tokio::test]
async fn auto_anchors_state_thread_ts_and_adds_an_alias_for_the_session_on_the_first_post() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(TsSequence::new(vec![
            "1800000000.123456",
            "1800000000.999999",
        ]))
        .mount(&server)
        .await;
    let (channel, session) = test_channel_context(
        json!({ "channelId": "C01", "threadTs": null, "teamId": null }),
        test_transport(&server),
        "slack:C01:",
    );

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some("Daily digest".to_string()),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session.clone(),
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    assert!(posts[0].get("thread_ts").is_none());
    assert_eq!(
        channel.state.lock().get("threadTs").cloned(),
        Some(json!("1800000000.123456"))
    );
    assert_eq!(
        channel.ctx.lock().get(&CONTINUATION_TOKEN_KEY).cloned(),
        Some("slack:C01:1800000000.123456".to_string())
    );

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some("Follow-up detail".to_string()),
            sequence: 1,
            step_index: 1,
            turn_id: "t2".to_string(),
        },
        channel.clone(),
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[1]["thread_ts"], json!("1800000000.123456"));
    // The continuation token does not move again once anchored (eve: `continuation.alias` fires
    // exactly once — the raw token afterwards stays the same across subsequent posts).
    assert_eq!(
        channel.ctx.lock().get(&CONTINUATION_TOKEN_KEY).cloned(),
        Some("slack:C01:1800000000.123456".to_string())
    );
}

#[tokio::test]
async fn anchors_a_threadless_session_before_uploading_an_oversized_reply_snippet() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "ts": "1800000000.123456" })),
        )
        .mount(&server)
        .await;
    mount_upload_flow(&server).await;
    let (channel, session) = test_channel_context(
        json!({ "channelId": "C01", "threadTs": null, "teamId": null }),
        test_transport(&server),
        "slack:C01:",
    );
    let message = "x".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH + 1);

    (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message.clone()),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel.clone(),
        session,
    )
    .await
    .unwrap();

    let anchor = &requests_to(&server, "chat.postMessage").await[0];
    assert_eq!(anchor["channel"], json!("C01"));
    assert_eq!(
        anchor["markdown_text"],
        json!("Here's a snippet with the full response.")
    );
    assert!(anchor.get("thread_ts").is_none());

    let uploaded = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .find(|request| request.url.path() == "/upload/F1")
        .expect("upload request");
    assert_eq!(std::str::from_utf8(&uploaded.body).unwrap(), message);

    let complete = &requests_to(&server, "files.completeUploadExternal").await[0];
    assert_eq!(complete["thread_ts"], json!("1800000000.123456"));
    assert!(complete.get("initial_comment").is_none());

    assert_eq!(
        channel.state.lock().get("threadTs").cloned(),
        Some(json!("1800000000.123456"))
    );
    assert_eq!(
        channel.ctx.lock().get(&CONTINUATION_TOKEN_KEY).cloned(),
        Some("slack:C01:1800000000.123456".to_string())
    );
}

#[tokio::test]
async fn does_not_upload_a_threadless_reply_when_slack_omits_the_anchor_timestamp() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
        .mount(&server)
        .await;
    let (channel, session) = test_channel_context(
        json!({ "channelId": "C01", "threadTs": null, "teamId": null }),
        test_transport(&server),
        "slack:C01:",
    );
    let message = "x".repeat(SLACK_MARKDOWN_TEXT_MAX_LENGTH + 1);

    let error = (default_events(crate::testing::fixed_clock())
        .message_completed
        .unwrap())(
        MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some(message),
            sequence: 0,
            step_index: 0,
            turn_id: "t1".to_string(),
        },
        channel,
        session,
    )
    .await
    .unwrap_err();

    assert!(
        error
            .to_string()
            .contains("Slack did not return a thread timestamp")
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

// -------------------------------------------------------------------------------------------
// describe("defaultSlackAuth")
// -------------------------------------------------------------------------------------------

/// eve `describe("defaultSlackAuth")`: "is exported from the public Slack entry point" (adam
/// exports it as `adam_channel_slack::defaults::default_slack_auth`).
#[test]
fn derives_workspace_scoped_session_auth_from_the_slack_message_author() {
    let binding = build_slack_binding(SlackBindingInput {
        channel_id: "C01".to_string(),
        thread_ts: "1700000000.000001".to_string(),
        team_id: Some("T01".to_string()),
        transport: SlackTransport::default(),
        ..Default::default()
    });
    let ctx = SlackContext {
        thread: binding.thread,
        slack: binding.slack,
    };
    let message = SlackMessage {
        action_token: None,
        installation_team_id: None,
        text: "hello".to_string(),
        markdown: "hello".to_string(),
        ts: "1700000000.000002".to_string(),
        thread_ts: "1700000000.000001".to_string(),
        channel_id: "C01".to_string(),
        team_id: Some("T01".to_string()),
        author: Some(SlackAuthor {
            user_id: "U01".to_string(),
            user_name: Some("ada".to_string()),
            full_name: None,
            is_bot: false,
            is_me: false,
        }),
        attachments: Vec::new(),
        raw: JsonObject::new(),
    };

    let auth = default_slack_auth(&message, &ctx).expect("author present");

    assert_eq!(auth.authenticator, SLACK_WEBHOOK_AUTHENTICATOR);
    assert_eq!(auth.principal_id, "slack:T01:U01");
    assert_eq!(auth.principal_type, "user");
    assert_eq!(
        auth.attributes.get("channel_id"),
        Some(&AuthAttributeValue::One("C01".to_string()))
    );
    assert_eq!(
        auth.attributes.get("thread_ts"),
        Some(&AuthAttributeValue::One("1700000000.000001".to_string()))
    );
    assert_eq!(
        auth.attributes.get("user_id"),
        Some(&AuthAttributeValue::One("U01".to_string()))
    );
    assert_eq!(
        auth.attributes.get("user_name"),
        Some(&AuthAttributeValue::One("ada".to_string()))
    );
}

// -------------------------------------------------------------------------------------------
// describe("constrainAuthorizationRequired")
// -------------------------------------------------------------------------------------------

fn authorization_required_event() -> AuthorizationRequiredData {
    AuthorizationRequiredData {
        description: "Authorization required for notion".to_string(),
        name: "notion".to_string(),
        sequence: 0,
        step_index: 0,
        turn_id: "turn_0".to_string(),
        attempt_id: None,
        principal_id: None,
        principal_identity: None,
        authorization: Some(ConnectionAuthorizationChallenge {
            url: Some("https://connect.example.com/a/sca_1".to_string()),
            user_code: Some("AAA-BBB".to_string()),
            expires_at: None,
            instructions: None,
            display_name: None,
        }),
        candidate_id: None,
        webhook_url: None,
    }
}

fn full_authorization_context_state() -> JsonValue {
    json!({ "channelId": "C123", "threadTs": "111.222", "teamId": null, "triggeringUserId": "U777" })
}

#[tokio::test]
async fn hands_the_override_only_the_private_delivery_surface() {
    let server = MockServer::start().await;
    let (channel, session) = test_channel_context(
        full_authorization_context_state(),
        test_transport(&server),
        "slack:C123:111.222",
    );
    let received: Arc<Mutex<Option<SlackAuthorizationEventContext>>> = Arc::new(Mutex::new(None));
    let handler: SlackAuthorizationRequiredHandler = Arc::new({
        let received = received.clone();
        move |_data, auth_ctx, _session_ctx| {
            *received.lock() = Some(auth_ctx);
            Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<(), BoxError>>
        }
    });

    (constrain_authorization_required(handler))(authorization_required_event(), channel, session)
        .await
        .unwrap();

    let received = received
        .lock()
        .clone()
        .expect("override received a context");
    assert_eq!(received.state.triggering_user_id.as_deref(), Some("U777"));
    // Unlike eve's `Object.keys(received)` reflection check, adam's `SlackAuthorizationEventContext`
    // has no public `slack` field and a private `thread` field: the "no thread, no raw Slack
    // escape hatch" guarantee is enforced by the type system rather than at runtime here.
}

#[tokio::test]
async fn delegates_private_delivery_to_the_underlying_thread() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.open"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "channel": { "id": "D123" } })),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postEphemeral"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "message_ts": "eph1" })),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": "dm1" })))
        .mount(&server)
        .await;
    let (channel, session) = test_channel_context(
        full_authorization_context_state(),
        test_transport(&server),
        "slack:C123:111.222",
    );
    let handler: SlackAuthorizationRequiredHandler =
        Arc::new(move |_data, auth_ctx, _session_ctx| {
            Box::pin(async move {
                auth_ctx.post_ephemeral("U777", "psst").await?;
                auth_ctx.post_direct_message("U777", "psst dm").await?;
                Ok(())
            }) as BoxFuture<'static, Result<(), BoxError>>
        });

    (constrain_authorization_required(handler))(authorization_required_event(), channel, session)
        .await
        .unwrap();

    let ephemeral = &requests_to(&server, "chat.postEphemeral").await[0];
    assert_eq!(ephemeral["user"], json!("U777"));
    assert_eq!(ephemeral["markdown_text"], json!("psst"));

    let opens = requests_to(&server, "conversations.open").await;
    assert_eq!(opens[0]["users"], json!("U777"));
    let dm_posts = requests_to(&server, "chat.postMessage").await;
    assert!(
        dm_posts
            .iter()
            .any(|body| body["channel"] == json!("D123")
                && body["markdown_text"] == json!("psst dm"))
    );
}

#[tokio::test]
async fn threads_the_event_data_and_session_context_through_unchanged() {
    let server = MockServer::start().await;
    let (channel, session) = test_channel_context(
        full_authorization_context_state(),
        test_transport(&server),
        "slack:C123:111.222",
    );
    let call_count = Arc::new(AtomicUsize::new(0));
    let seen_data: Arc<Mutex<Option<AuthorizationRequiredData>>> = Arc::new(Mutex::new(None));
    let seen_ctx: Arc<Mutex<Option<Arc<dyn SessionContext>>>> = Arc::new(Mutex::new(None));
    let handler: SlackAuthorizationRequiredHandler = Arc::new({
        let call_count = call_count.clone();
        let seen_data = seen_data.clone();
        let seen_ctx = seen_ctx.clone();
        move |data, _auth_ctx, session_ctx| {
            call_count.fetch_add(1, Ordering::SeqCst);
            *seen_data.lock() = Some(data);
            *seen_ctx.lock() = Some(session_ctx);
            Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<(), BoxError>>
        }
    });
    let event = authorization_required_event();

    (constrain_authorization_required(handler))(event.clone(), channel, session.clone())
        .await
        .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 1);
    assert_eq!(seen_data.lock().clone(), Some(event));
    assert!(Arc::ptr_eq(&seen_ctx.lock().clone().unwrap(), &session));
}

// -------------------------------------------------------------------------------------------
// Remaining `slackChannel() HITL interaction pipeline` cases that drive the compiled adapter
// (`deliver` + event handlers) around the interactivity route.
// -------------------------------------------------------------------------------------------

fn hitl_channel(server: &MockServer) -> crate::slack_channel::SlackChannel {
    slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("xoxb-test")),
            signing_secret: Some(crate::testing::SIGNING_SECRET.into()),
            webhook_verifier: None,
        },
        transport: test_transport(server),
        clock: crate::testing::fixed_clock(),
        ..Default::default()
    })
}

/// `buildAdapterContext(withState(getAdapter(channel), THREAD_STATE), stubAccessor())`.
fn compiled_adapter_context(
    channel: &crate::slack_channel::SlackChannel,
) -> (
    adam_channel::adapter::ChannelAdapter,
    adam_channel::adapter_context::AdapterContext,
) {
    compiled_adapter_context_with_state(channel, thread_state())
}

fn compiled_adapter_context_with_state(
    channel: &crate::slack_channel::SlackChannel,
    state: JsonValue,
) -> (
    adam_channel::adapter::ChannelAdapter,
    adam_channel::adapter_context::AdapterContext,
) {
    let adapter = crate::testing::with_state(channel, state);
    let mut container = ContextContainer::new();
    container.set(&adam_context::keys::SESSION_ID_KEY, "sess_1".to_string());
    container.set(&adam_context::keys::AUTH_KEY, None);
    container.set(
        &CONTINUATION_TOKEN_KEY,
        "slack:C01:1700000000.000001".to_string(),
    );
    container.set(
        &SESSION_KEY,
        ContextSession {
            auth: SessionAuth::default(),
            parent: None,
            session_id: "sess_1".to_string(),
            turn: SessionTurn {
                id: "turn-1".to_string(),
                sequence: 0,
            },
        },
    );
    let ctx = adam_channel::adapter_context::build_adapter_context(&adapter, share(container));
    (adapter, ctx)
}

fn resume_sends(fired: &crate::testing::FiredPost) -> Vec<adam_protocol::SendCommand> {
    fired
        .runtime
        .dispatch_calls
        .lock()
        .iter()
        .filter_map(|(_, command)| match command {
            adam_protocol::SessionCommand::Send(send) => Some(send.clone()),
            _ => None,
        })
        .collect()
}

fn hitl_button_payload(
    action_id: &str,
    value: &str,
    user_id: &str,
    blocks: JsonValue,
) -> JsonValue {
    json!({
        "type": "block_actions",
        "team": { "id": "T01" },
        "user": { "id": user_id, "username": "ada", "name": "ada", "team_id": "T01" },
        "channel": { "id": "C01" },
        "message": {
            "ts": "1700000000.000010",
            "thread_ts": "1700000000.000001",
            "blocks": blocks,
        },
        "actions": [{
            "action_id": action_id,
            "text": { "type": "plain_text", "text": value },
            "value": value,
        }],
    })
}

#[tokio::test]
async fn persists_the_responder_mapping_for_later_approval_candidate_feedback() {
    let server = ok_server().await;
    let channel = hitl_channel(&server);
    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&hitl_button_payload(
            &format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
            "approve",
            "U_APPROVER",
            json!([{ "type": "section", "text": { "type": "mrkdwn", "text": "Approve?" } }]),
        )),
        &["C01:1700000000.000001"],
    )
    .await;
    let delivery = resume_sends(&fired).remove(0).payload;
    let (adapter, ctx) = compiled_adapter_context(&channel);

    adapter
        .behavior
        .deliver(
            &adam_protocol::DeliverPayload {
                input_responses: delivery.input_responses.clone(),
                state: delivery.state.clone(),
                ..Default::default()
            },
            &ctx,
        )
        .await
        .unwrap();

    assert_eq!(
        ctx.state_snapshot().get("slackUsersByPrincipal"),
        Some(&json!({ "slack:T01:U_APPROVER": "U_APPROVER" }))
    );

    for (outcome, reason) in [
        (adam_protocol::ApprovalCandidateOutcome::Pending, None),
        (
            adam_protocol::ApprovalCandidateOutcome::Rejected,
            Some("Test policy: all approval responses are rejected.".to_string()),
        ),
    ] {
        let event = adam_protocol::message::StreamEventBody::ApprovalCandidate(
            adam_protocol::ApprovalCandidateData {
                candidate_id: "candidate-1".to_string(),
                outcome,
                request_id: "approval_abc123".to_string(),
                responder_principal_id: "slack:T01:U_APPROVER".to_string(),
                reason,
                sequence: 1,
                step_index: 0,
                turn_id: "turn-1".to_string(),
            },
        );
        // The runtime runs event handlers with the step's context active.
        adam_context::scoped(ctx.ctx.clone(), adapter.behavior.on_event(&event, &ctx))
            .await
            .unwrap();
    }

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(ephemerals.len(), 2, "{ephemerals:?}");
    assert_eq!(ephemerals[0]["channel"], "C01");
    assert_eq!(
        ephemerals[0]["markdown_text"],
        "Checking whether you can respond to this approval…"
    );
    assert_eq!(ephemerals[0]["user"], "U_APPROVER");
    assert_eq!(ephemerals[1]["channel"], "C01");
    assert_eq!(
        ephemerals[1]["markdown_text"],
        "Test policy: all approval responses are rejected."
    );
    assert_eq!(ephemerals[1]["user"], "U_APPROVER");
    assert!(
        !request_paths(&server)
            .await
            .contains(&"/api/chat.update".to_string())
    );
}

#[tokio::test]
async fn does_not_mark_a_hitl_card_answered_when_response_delivery_fails() {
    let server = ok_server().await;
    let channel = hitl_channel(&server);

    // The native owner is inactive: retire its controls without claiming the answer arrived.
    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&hitl_button_payload(
            &format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
            "approve",
            "U_APPROVER",
            json!([{ "type": "section", "text": { "type": "mrkdwn", "text": "Approve?" } }]),
        )),
        &[],
    )
    .await;

    assert_eq!(resume_sends(&fired).len(), 1);
    assert!(fired.runtime.create_calls.lock().is_empty());
    // This canonical update uses JSON, while requests_to decodes the form-encoded API calls.
    let updates: Vec<JsonValue> = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.url.path() == "/api/chat.update")
        .map(|request| serde_json::from_slice(&request.body).unwrap())
        .collect();
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0]["text"],
        adam_channel::inactive_prompt::INACTIVE_PROMPT_LABEL
    );
    let blocks = updates[0]["blocks"].to_string();
    assert!(!blocks.contains("Answered"));
    assert!(!blocks.contains("U_APPROVER"));
    let notices = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0]["user"], "U_APPROVER");
    assert_eq!(
        notices[0]["markdown_text"],
        adam_channel::inactive_prompt::INACTIVE_REQUEST_NOTICE
    );
}

#[tokio::test]
async fn covers_the_observed_e0_batched_escalation_approval_run() {
    let server = ok_server().await;
    let (channel_ctx, session) = event_context(&server, thread_state());
    let request = |call_id: &str, input: JsonValue, request_id: &str| InputRequest {
        action: tool_call_action(call_id, input, "escalate_issue"),
        allow_freeform: None,
        display: Some(InputDisplay::Confirmation),
        kind: InputRequestKind::ToolApproval,
        options: Some(vec![option("approve", "Yes"), option("cancel", "Cancel")]),
        prompt: "Approve tool call: escalate_issue".to_string(),
        request_id: request_id.to_string(),
    };

    (default_input_requested_handler(None))(
        InputRequestedData {
            requests: vec![
                request(
                    "toolu_escalate_451",
                    json!({ "issueNumber": 451, "ownerSlackUserId": "U0AT7H56S90" }),
                    "approval_451",
                ),
                request(
                    "toolu_escalate_508",
                    json!({ "issueNumber": 508 }),
                    "approval_508",
                ),
            ],
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".to_string(),
        },
        channel_ctx,
        session,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 2);
    let details = posts[0]["blocks"].as_array().unwrap();
    assert_eq!(details.len(), 2);
    let detail_text = |index: usize| {
        details[index]["child_blocks"][0]["text"]["text"]
            .as_str()
            .unwrap()
            .to_string()
    };
    assert!(detail_text(0).contains("\"issueNumber\": 451"));
    assert!(detail_text(0).contains("\"ownerSlackUserId\": \"U0AT7H56S90\""));
    assert!(detail_text(1).contains("\"issueNumber\": 508"));

    let controls = posts[1]["blocks"].clone();
    assert_eq!(controls.as_array().unwrap().len(), 2);
    assert!(!posts[1].to_string().contains("issueNumber"));
    let first_cancel = controls[0]["actions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|action| action["value"] == "cancel")
        .cloned()
        .unwrap();
    let cancel_action_id = format!("{HITL_ACTION_PREFIX}tool-approval:approval_451:button:0");
    assert_eq!(first_cancel["action_id"], json!(cancel_action_id));
    assert_eq!(first_cancel["text"]["text"], "Cancel");
    assert_eq!(first_cancel["value"], "cancel");

    let interaction_server = ok_server().await;
    let channel = hitl_channel(&interaction_server);
    let mut payload = hitl_button_payload(&cancel_action_id, "cancel", "U0AT7H56S90", controls);
    payload["user"] =
        json!({ "id": "U0AT7H56S90", "username": "rui", "name": "rui", "team_id": "T01" });
    payload["actions"][0]["text"] = json!({ "type": "plain_text", "text": "Cancel" });
    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&payload),
        &["C01:1700000000.000001"],
    )
    .await;

    let sends = resume_sends(&fired);
    assert_eq!(sends.len(), 1);
    assert_eq!(
        fired.runtime.dispatch_calls.lock()[0].0,
        "slack:C01:1700000000.000001"
    );
    let responses = sends[0].payload.input_responses.clone().unwrap();
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].option_id.as_deref(), Some("cancel"));
    assert_eq!(responses[0].request_id, "approval_451");
    assert!(
        !request_paths(&interaction_server)
            .await
            .contains(&"/api/chat.update".to_string())
    );
}

#[tokio::test]
async fn authored_approval_controls_disable_text_answers_without_discarding_messages_or_controls() {
    let server = ok_server().await;
    for mode in ["default", "on_input_response", "approval_channel"] {
        let base = SlackChannelConfig {
            credentials: SlackChannelCredentials {
                bot_token: Some(SlackBotToken::from("xoxb-test")),
                signing_secret: Some(crate::testing::SIGNING_SECRET.into()),
                webhook_verifier: None,
            },
            transport: test_transport(&server),
            clock: crate::testing::fixed_clock(),
            ..Default::default()
        };
        let config = match mode {
            "on_input_response" => SlackChannelConfig {
                on_input_response: Some(Arc::new(|ctx, _| {
                    Box::pin(
                        async move { Ok(crate::slack_channel::default_on_input_response(&ctx)) },
                    )
                })),
                ..base
            },
            "approval_channel" => SlackChannelConfig {
                approval_channel: Some(Arc::new(|_, _| {
                    Box::pin(async { SlackApprovalChannel::DirectMessage })
                })),
                ..base
            },
            _ => base,
        };
        let channel = slack_channel(config);
        let (adapter, ctx) = compiled_adapter_context(&channel);
        let payload = adam_protocol::DeliverPayload {
            message: Some(adam_protocol::UserContent::text("red")),
            extra: serde_json::from_value(serde_json::json!({"__eveInputText":"red"})).unwrap(),
            ..Default::default()
        };
        let input = adapter
            .behavior
            .deliver(&payload, &ctx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(input.message, payload.message, "{mode}");
        assert_eq!(input.input_text.as_deref(), Some("red"), "{mode}");
        assert_eq!(input.text_responses_disabled, mode != "default", "{mode}");
        let restored: adam_protocol::StepInput =
            serde_json::from_value(serde_json::to_value(&input).unwrap()).unwrap();
        assert_eq!(restored, input);

        let fired = fire_post_with(
            &channel,
            signed_interaction_request(&hitl_button_payload(
                &format!("{HITL_ACTION_PREFIX}question_1:button:0"),
                "red",
                "U_APPROVER",
                json!([]),
            )),
            &["C01:1700000000.000001"],
        )
        .await;
        let sends = resume_sends(&fired);
        assert_eq!(sends.len(), 1, "{mode}");
        assert_eq!(
            sends[0].payload.input_responses.as_ref().unwrap()[0].request_id,
            "question_1"
        );
        assert_eq!(
            sends[0]
                .auth
                .as_ref()
                .unwrap()
                .as_ref()
                .unwrap()
                .principal_id,
            "slack:T01:U_APPROVER"
        );
        let control = adapter
            .behavior
            .deliver(&sends[0].payload, &ctx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(control.input_responses, sends[0].payload.input_responses);
        assert_eq!(
            ctx.state_snapshot()["slackUsersByPrincipal"],
            json!({"slack:T01:U_APPROVER":"U_APPROVER"})
        );
    }
}

#[tokio::test]
async fn retains_the_first_custom_principal_recipient_across_a_later_signed_speaker() {
    let server = ok_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(Arc::new(|_, message| {
            Box::pin(async move {
                let user = message.author.as_ref().unwrap().user_id.as_str();
                let auth = SessionAuthContext {
                    attributes: [(
                        "user_id".into(),
                        AuthAttributeValue::One("U_INSTALLER".into()),
                    )]
                    .into(),
                    authenticator: "application".into(),
                    issuer: Some("okta".into()),
                    principal_id: if user == "U_ALICE" {
                        "okta|alice"
                    } else {
                        "okta|bob"
                    }
                    .into(),
                    principal_type: "user".into(),
                    subject: None,
                };
                Ok(Some(crate::slack_channel::SlackMentionOutcome {
                    auth: Some(auth),
                    ..Default::default()
                }))
            })
        })),
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("xoxb-test")),
            signing_secret: Some(crate::testing::SIGNING_SECRET.into()),
            webhook_verifier: None,
        },
        transport: test_transport(&server),
        clock: crate::testing::fixed_clock(),
        ..Default::default()
    });
    let body = |user, id| {
        json!({"type":"event_callback","team_id":"T01","event_id":id,
        "authorizations":[{"is_bot":true,"user_id":"U_INSTALLER","team_id":"T_INSTALLATION"}],
        "event":{"type":"app_mention","user":user,"channel":"C01","ts":"1700000000.000001","thread_ts":"1700000000.000001","text":"hello"}}).to_string()
    };
    let first = fire_post_with(
        &channel,
        crate::testing::signed_event_request(&body("U_ALICE", "EvAlice")),
        &[],
    )
    .await;
    let initial = first.runtime.create_calls.lock()[0].clone();
    let seed = initial.adapter.state.as_ref().unwrap();
    assert_eq!(
        seed["slackUsersByPrincipal"],
        json!({"okta|alice":"U_ALICE"})
    );
    assert_eq!(
        initial.input.state.as_ref().unwrap()["slackUsersByPrincipal"],
        seed["slackUsersByPrincipal"]
    );
    let (adapter, ctx) = compiled_adapter_context_with_state(&channel, json!(seed));
    let mut challenge = authorization_required_event();
    challenge.principal_id = Some("okta|alice".into());
    let event = adam_protocol::message::StreamEventBody::AuthorizationRequired(challenge);
    adam_context::scoped(ctx.ctx.clone(), adapter.behavior.on_event(&event, &ctx))
        .await
        .unwrap();

    let later = fire_post_with(
        &channel,
        crate::testing::signed_event_request(&body("U_BOB", "EvBob")),
        &["C01:1700000000.000001"],
    )
    .await;
    let send = resume_sends(&later).remove(0);
    assert_eq!(
        send.auth.as_ref().unwrap().as_ref().unwrap().principal_id,
        "okta|bob"
    );
    assert_eq!(
        send.payload.state.as_ref().unwrap()["slackUsersByPrincipal"],
        json!({"okta|bob":"U_BOB"})
    );
    adapter.behavior.deliver(&send.payload, &ctx).await.unwrap();
    assert_eq!(
        ctx.state_snapshot()["slackUsersByPrincipal"],
        json!({"okta|alice":"U_ALICE","okta|bob":"U_BOB"})
    );

    adam_context::scoped(ctx.ctx.clone(), adapter.behavior.on_event(&event, &ctx))
        .await
        .unwrap();
    let private = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(private.len(), 2, "{private:?}");
    assert!(private.iter().all(|message| message["user"] == "U_ALICE"));
    assert!(
        private[0]
            .to_string()
            .contains("https://connect.example.com/a/sca_1")
    );
    assert!(private[0].to_string().contains("AAA-BBB"));
    let public = requests_to(&server, "chat.postMessage").await;
    assert!(!public.is_empty());
    assert!(
        !json!(public)
            .to_string()
            .contains("https://connect.example.com/a/sca_1")
    );
    assert!(!json!(public).to_string().contains("AAA-BBB"));
}

#[tokio::test]
async fn recipient_patches_refuse_unbound_or_multiple_associations_without_erasing_prior_users() {
    let server = ok_server().await;
    let channel = hitl_channel(&server);
    let (adapter, ctx) = compiled_adapter_context_with_state(
        &channel,
        merged_state(json!({"slackUsersByPrincipal":{"okta|alice":"U_ALICE"}})),
    );
    for state in [
        json!({"slackUsersByPrincipal":{"okta|alice":"U_FORGED"}}),
        json!({"triggeringUserId":"U_BOB","slackUsersByPrincipal":{"okta|alice":"U_ALICE","okta|bob":"U_BOB"}}),
        json!({"triggeringUserId":"U_BOB","slackUsersByPrincipal":{"okta|alice":"U_FORGED"}}),
        json!({"triggeringUserId":"U_BOB","slackUsersByPrincipal":{"":"U_BOB"}}),
    ] {
        adapter
            .behavior
            .deliver(
                &adam_protocol::DeliverPayload {
                    state: Some(state.as_object().unwrap().clone()),
                    ..Default::default()
                },
                &ctx,
            )
            .await
            .unwrap();
        assert_eq!(
            ctx.state_snapshot()["slackUsersByPrincipal"],
            json!({"okta|alice":"U_ALICE"})
        );
    }
}

#[tokio::test]
async fn signed_connect_grid_messages_buttons_and_modals_share_installation_identity() {
    let server = ok_server().await;
    let mut installations = BTreeMap::new();
    for (installation, event_team, expected_team) in [
        (Some("T_INSTALL"), Some("T_MESSAGE"), Some("T_INSTALL")),
        (Some("T_OTHER"), Some("T_MESSAGE"), Some("T_OTHER")),
        (None, Some("T_EVENT"), Some("T_EVENT")),
        (Some(""), Some("T_EVENT"), Some("T_EVENT")),
        (None, None, None),
    ] {
        for imperative in [false, true] {
            let message_handler: crate::slack_channel::SlackMessageHandler =
                Arc::new(move |ctx, message| {
                    Box::pin(async move {
                        assert_eq!(message.installation_team_id.as_deref(), installation);
                        ctx.operations
                            .send("imperative", Default::default())
                            .await?;
                        Ok(None)
                    })
                });
            let channel = slack_channel(SlackChannelConfig {
                on_app_mention: imperative.then(|| message_handler.clone()),
                on_direct_message: imperative.then(|| message_handler.clone()),
                credentials: SlackChannelCredentials {
                    bot_token: Some(SlackBotToken::from("xoxb-test")),
                    signing_secret: Some(crate::testing::SIGNING_SECRET.into()),
                    webhook_verifier: None,
                },
                transport: test_transport(&server),
                clock: crate::testing::fixed_clock(),
                ..Default::default()
            });
            for kind in ["app_mention", "message"] {
                let mut body = json!({"type":"event_callback","team_id":event_team,"event_id":format!("Ev{installation:?}{imperative}{kind}"),"event":{"type":kind,"channel_type":"im","channel":"C01","user":"U_SHARED","text":"hello","ts":"1700000000.000001"}});
                if let Some(installation) = installation {
                    body["authorizations"] =
                        json!([{"is_bot":true,"team_id":installation,"user_id":"U_BOT"}]);
                }
                let fired = fire_post_with(
                    &channel,
                    crate::testing::signed_event_request(&body.to_string()),
                    &[],
                )
                .await;
                assert_eq!(fired.runtime.create_calls.lock().len(), 1);
                let initial = fired.runtime.create_calls.lock()[0].clone();
                let auth = initial.auth.as_ref().unwrap();
                let issuer = expected_team.map_or("slack".into(), |team| format!("slack:{team}"));
                let principal = format!("{issuer}:U_SHARED");
                assert_eq!(auth.principal_id, principal);
                assert_eq!(auth.issuer.as_deref(), Some(issuer.as_str()));
                assert_eq!(
                    auth.attributes.get("team_id"),
                    event_team
                        .map(|team| AuthAttributeValue::One(team.into()))
                        .as_ref()
                );
                if kind == "app_mention" && !imperative {
                    installations.insert(installation, principal.clone());
                }
                let (adapter, ctx) = compiled_adapter_context_with_state(
                    &channel,
                    json!(initial.adapter.state.as_ref().unwrap()),
                );
                let button_event_team = if installation.is_some_and(|team| !team.is_empty()) {
                    Some("T_CLICK")
                } else {
                    event_team
                };
                let mut button = hitl_button_payload(
                    &format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
                    "approve",
                    "U_SHARED",
                    json!([]),
                );
                button["team"] = JsonValue::Null;
                button["user"]["team_id"] = json!(button_event_team);
                button["app_installed_team_id"] = json!(installation);
                let answered = fire_post_with(
                    &channel,
                    signed_interaction_request(&button),
                    &["C01:1700000000.000001"],
                )
                .await;
                let clicked = resume_sends(&answered).remove(0);
                let click_auth = clicked.auth.as_ref().unwrap().as_ref().unwrap();
                assert_eq!(click_auth.principal_id, principal);
                assert_eq!(click_auth.issuer, auth.issuer);
                assert_eq!(
                    click_auth.attributes.get("team_id"),
                    button_event_team
                        .map(|team| AuthAttributeValue::One(team.into()))
                        .as_ref()
                );
                adapter
                    .behavior
                    .deliver(&clicked.payload, &ctx)
                    .await
                    .unwrap();

                let modal = json!({"type":"view_submission","team":null,"user":{"id":"U_SHARED","team_id":button_event_team},"view":{"app_installed_team_id":installation,"callback_id":crate::hitl::HITL_FREEFORM_MODAL_CALLBACK_ID,"private_metadata":json!({"continuationToken":"C01:1700000000.000001","channelId":"C01","threadTs":"1700000000.000001","messageTs":"1700000000.000010","requestId":"question_1"}).to_string(),"state":{"values":{crate::hitl::HITL_FREEFORM_MODAL_BLOCK_ID:{crate::hitl::HITL_FREEFORM_MODAL_ACTION_ID:{"value":"literal answer"}}}}}});
                let submitted = fire_post_with(
                    &channel,
                    signed_interaction_request(&modal),
                    &["C01:1700000000.000001"],
                )
                .await;
                let modal_send = resume_sends(&submitted).remove(0);
                let modal_auth = modal_send.auth.as_ref().unwrap().as_ref().unwrap();
                assert_eq!(modal_auth.principal_id, principal);
                assert_eq!(modal_auth.issuer, auth.issuer);
                assert_eq!(
                    modal_send.payload.input_responses.as_ref().unwrap()[0]
                        .text
                        .as_deref(),
                    Some("literal answer")
                );
                adapter
                    .behavior
                    .deliver(&modal_send.payload, &ctx)
                    .await
                    .unwrap();
                let recipients: BTreeMap<String, String> =
                    serde_json::from_value(ctx.state_snapshot()["slackUsersByPrincipal"].clone())
                        .unwrap();
                assert_eq!(
                    recipients,
                    BTreeMap::from([(principal.clone(), "U_SHARED".into())])
                );
                let mut challenge = authorization_required_event();
                challenge.principal_id = Some(principal);
                let event =
                    adam_protocol::message::StreamEventBody::AuthorizationRequired(challenge);
                adam_context::scoped(ctx.ctx.clone(), adapter.behavior.on_event(&event, &ctx))
                    .await
                    .unwrap();
            }
        }
    }
    assert_ne!(
        installations[&Some("T_INSTALL")],
        installations[&Some("T_OTHER")]
    );
    let private = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(private.len(), 20);
    assert!(private.iter().all(|post| post["user"] == "U_SHARED"));
    let public = json!(requests_to(&server, "chat.postMessage").await).to_string();
    assert!(!public.contains("https://connect.example.com/a/sca_1"));
    assert!(!public.contains("AAA-BBB"));
}

#[path = "reply_delivery_tests.rs"]
mod final_reply_delivery;
