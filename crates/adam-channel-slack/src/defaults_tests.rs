//! Transliteration of eve's `defaults.test.ts`: `defaultInputRequestedHandler private input
//! requests`, `defaultEvents approval lifecycle`, `defaultEvents authorization.required` and
//! `defaultEvents authorization.completed`.
//!
//! eve's fixture hand-replaces `channel.thread.post` / `postEphemeral` / `postDirectMessage` /
//! `startTyping` with plain jest mocks, decoupled from the `channel.slack.request` fake used for
//! the private-delivery assertions. adam's [`SlackEventContext`] is always backed by a real
//! [`crate::api::SlackTransport`], so `thread.post(...)` and `slack.request("chat.postMessage",
//! ...)` are the *same* wire call here. Every test below mounts a [`wiremock::MockServer`] and
//! asserts on the requests it actually received (`crate::testing`'s harness, same as
//! `slack_channel_hitl_tests.rs`'s `constrainAuthorizationRequired` tests) instead of re-creating
//! eve's split fakes; call counts and returned `ts` values are derived from adam's real call
//! order, documented per test, rather than copied from eve's separately-faked literals.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::keys::{SESSION_KEY, Session as ContextSession};
use adam_context::{ContextContainer, share};
use adam_definitions::context::SessionContext;
use adam_protocol::{
    ApprovalCandidateData, ApprovalCandidateOutcome, ApprovalSettledData, ApprovalSettledOutcome,
    AuthAttributeValue, AuthAttributes, AuthorizationCompletedData, AuthorizationOutcome,
    AuthorizationRequiredData, ConnectionAuthorizationChallenge, InputDisplay, InputOption,
    InputOptionStyle, InputRequest, InputRequestKind, InputRequestedData, JsonObject, JsonValue,
    SessionAuth, SessionAuthContext, SessionTurn, ToolCallActionRequest, ToolCallKind,
};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use crate::auth::SLACK_WEBHOOK_AUTHENTICATOR;
use crate::chat_adapter_slack::api::SlackRetryPolicy;
use crate::defaults::{default_events, default_input_requested_handler};
use crate::slack_channel::{SlackApprovalChannel, SlackApprovalChannelResolver, SlackEventContext};
use crate::testing::{test_channel_context, test_transport};
use crate::{BoxFuture, api_encoding::decode_slack_api_body};

// -------------------------------------------------------------------------------------------
// Fixtures
// -------------------------------------------------------------------------------------------

/// `sessionContext(current)`: a session context whose `session.auth.current` is `current`.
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

/// A Slack-webhook auth context carrying `user_id`, as `slack_user_id_from_auth_context` reads.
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

fn tool_input(pairs: &[(&str, &str)]) -> JsonObject {
    let mut map = JsonObject::new();
    for (key, value) in pairs {
        map.insert((*key).to_string(), JsonValue::String((*value).to_string()));
    }
    map
}

/// `approvalRequest(requestId)`.
fn approval_request(request_id: &str) -> InputRequest {
    InputRequest {
        action: ToolCallActionRequest {
            parent_call_id: None,
            call_id: "call-1".to_string(),
            input: tool_input(&[("answer", "private draft")]),
            kind: ToolCallKind,
            tool_name: "review_answer".to_string(),
        },
        allow_freeform: Some(false),
        display: Some(InputDisplay::Confirmation),
        kind: InputRequestKind::ToolApproval,
        options: Some(vec![
            InputOption {
                id: "approve".to_string(),
                label: "Approve".to_string(),
                style: Some(InputOptionStyle::Primary),
                description: None,
            },
            InputOption {
                id: "cancel".to_string(),
                label: "Cancel".to_string(),
                style: Some(InputOptionStyle::Danger),
                description: None,
            },
        ]),
        prompt: "Approve review_answer?".to_string(),
        request_id: request_id.to_string(),
    }
}

/// `questionRequest(requestId)`.
fn question_request(request_id: &str) -> InputRequest {
    InputRequest {
        action: ToolCallActionRequest {
            parent_call_id: None,
            call_id: "call-1".to_string(),
            input: tool_input(&[("prompt", "Share the result?")]),
            kind: ToolCallKind,
            tool_name: "ask_question".to_string(),
        },
        allow_freeform: Some(false),
        display: Some(InputDisplay::Confirmation),
        kind: InputRequestKind::Question,
        options: Some(vec![
            InputOption {
                id: "yes".to_string(),
                label: "Yes".to_string(),
                style: Some(InputOptionStyle::Primary),
                description: None,
            },
            InputOption {
                id: "no".to_string(),
                label: "No".to_string(),
                style: Some(InputOptionStyle::Danger),
                description: None,
            },
        ]),
        prompt: "Share the result?".to_string(),
        request_id: request_id.to_string(),
    }
}

/// `authRequiredEvent(overrides)`.
fn auth_required_event(
    url: Option<&str>,
    user_code: Option<&str>,
    display_name: Option<&str>,
    candidate_id: Option<&str>,
) -> AuthorizationRequiredData {
    AuthorizationRequiredData {
        description: "Authorization required for notion".to_string(),
        name: "notion".to_string(),
        sequence: 0,
        step_index: 0,
        turn_id: "turn_0".to_string(),
        attempt_id: None,
        principal_id: Some("slack:T01:U777".into()),
        principal_identity: None,
        authorization: Some(ConnectionAuthorizationChallenge {
            url: Some(
                url.unwrap_or("https://connect.example.com/a/sca_1")
                    .to_string(),
            ),
            user_code: user_code.map(str::to_string),
            expires_at: None,
            instructions: None,
            display_name: display_name.map(str::to_string),
        }),
        candidate_id: candidate_id.map(str::to_string),
        webhook_url: None,
    }
}

// -------------------------------------------------------------------------------------------
// buildChannelStub: a real `SlackEventContext` wired to a mock Slack, plus request inspection.
// -------------------------------------------------------------------------------------------

/// `buildChannelStub(state)`: shallow-merges `overrides` onto eve's default state fixture
/// (`channelId: "C123", threadTs: "111.222", teamId: null`).
fn channel_state(overrides: JsonValue) -> JsonValue {
    let mut base = json!({
        "channelId": "C123",
        "threadTs": "111.222",
        "teamId": null,
    });
    if let (Some(base_obj), Some(overrides_obj)) = (base.as_object_mut(), overrides.as_object()) {
        for (key, value) in overrides_obj {
            base_obj.insert(key.clone(), value.clone());
        }
    }
    base
}

/// One scripted outcome for a mocked Slack Web API call.
enum Outcome {
    /// `200 { ok: true, ts }`.
    Ok(&'static str),
    /// `200 { ok: false, error }`: a Slack-level failure `SlackThread`'s explicit-`ok`-checking
    /// callers (`chat.postMessage` inside `deliver_private_input_request`) surface as an `Err`.
    SlackError(&'static str),
    /// A raw HTTP status with no body: the only way to make `SlackThread::post` /
    /// `post_ephemeral` themselves return `Err`, since they do not check Slack's `ok` field.
    HttpStatus(u16),
}

/// Replays `outcomes` in order, one per call to the mocked operation; calls past the end of the
/// script get a generic `{ ok: true, ts: "overflow<n>" }` (no test below relies on this).
struct Scripted {
    outcomes: Vec<Outcome>,
    index: AtomicUsize,
}

impl Scripted {
    fn new(outcomes: Vec<Outcome>) -> Self {
        Self {
            outcomes,
            index: AtomicUsize::new(0),
        }
    }
}

impl Respond for Scripted {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        let i = self.index.fetch_add(1, Ordering::SeqCst);
        match self.outcomes.get(i) {
            Some(Outcome::Ok(ts)) => {
                ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": ts }))
            }
            Some(Outcome::SlackError(code)) => {
                ResponseTemplate::new(200).set_body_json(json!({ "ok": false, "error": code }))
            }
            Some(Outcome::HttpStatus(status)) => ResponseTemplate::new(*status),
            None => ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "ts": format!("overflow{i}") })),
        }
    }
}

/// Returns `{ ok: true, ts: "dm<n>" }` for the nth call (1-indexed), forever. This is the only
/// responder most tests need: eve pins several of its own literal `ts` values (`"ts1"`, `"dm1"`,
/// `"123.456"`, ...) across two *separate* fakes (`channel.thread.post` and
/// `channel.slack.request`); adam's single real wire path merges both into one call sequence, so
/// this port derives the expected `ts` for each test from that real sequence (documented inline)
/// instead of eve's per-fake literals.
struct IncrementingTs(AtomicUsize);

impl Respond for IncrementingTs {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "ts": format!("dm{n}") }))
    }
}

const PERMALINK: &str =
    "https://example.slack.com/archives/C123/p111333?thread_ts=111.222&cid=C123";

async fn mount_ok(server: &MockServer, operation: &str, body: JsonValue) {
    Mock::given(method("POST"))
        .and(path(format!("/api/{operation}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

/// Mounts every non-`chat.postMessage` operation the handlers under test touch, with eve's
/// default canned success responses.
async fn mount_common(server: &MockServer) {
    mount_ok(
        server,
        "conversations.open",
        json!({ "ok": true, "channel": { "id": "D123" } }),
    )
    .await;
    mount_ok(
        server,
        "chat.getPermalink",
        json!({ "ok": true, "permalink": PERMALINK }),
    )
    .await;
    mount_ok(server, "chat.delete", json!({ "ok": true })).await;
    mount_ok(server, "chat.update", json!({ "ok": true })).await;
    mount_ok(
        server,
        "chat.postEphemeral",
        json!({ "ok": true, "ts": "eph1" }),
    )
    .await;
    mount_ok(server, "assistant.threads.setStatus", json!({ "ok": true })).await;
}

/// `buildChannelStub(state)`, with `chat.postMessage` replayed from `post_message`.
async fn channel_stub_with(
    overrides: JsonValue,
    post_message: impl Respond + 'static,
) -> (MockServer, SlackEventContext, Arc<dyn SessionContext>) {
    let server = MockServer::start().await;
    mount_common(&server).await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(post_message)
        .mount(&server)
        .await;
    let transport = test_transport(&server);
    let (channel_ctx, session_ctx) =
        test_channel_context(channel_state(overrides), transport, "C123:111.222");
    (server, channel_ctx, session_ctx)
}

/// [`channel_stub_with`] using [`IncrementingTs`] (`dm1`, `dm2`, ...) for `chat.postMessage`.
async fn channel_stub(
    overrides: JsonValue,
) -> (MockServer, SlackEventContext, Arc<dyn SessionContext>) {
    channel_stub_with(overrides, IncrementingTs(AtomicUsize::new(0))).await
}

/// A transport with `max_attempts: 1`, so a mocked HTTP-level failure fails on the first try
/// instead of retrying through the rest of a test's script.
fn single_attempt_transport(server: &MockServer) -> crate::api::SlackTransport {
    test_transport(server).with_retry(SlackRetryPolicy {
        max_attempts: 1,
        ..Default::default()
    })
}

/// Every request adam sent to `operation`, decoded (`chat.postMessage`, `chat.postEphemeral`,
/// `chat.update`, `conversations.open`, `chat.getPermalink`, `chat.delete`,
/// `assistant.threads.setStatus` are all form-encoded — see `crate::api_encoding`).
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

// -------------------------------------------------------------------------------------------
// describe("defaultInputRequestedHandler private input requests")
// -------------------------------------------------------------------------------------------

/// A resolver that always answers `channel` and records every `(requestId, session id)` call.
fn constant_approval_channel(
    channel: SlackApprovalChannel,
    calls: Arc<Mutex<Vec<(String, String)>>>,
) -> SlackApprovalChannelResolver {
    Arc::new(move |request, ctx| {
        calls
            .lock()
            .push((request.request_id.clone(), ctx.session().id.clone()));
        Box::pin(async move { channel }) as BoxFuture<'static, SlackApprovalChannel>
    })
}

#[tokio::test]
async fn uses_the_authored_destination_for_a_tool_approval() {
    let (server, channel_ctx, _session_ctx) = channel_stub(json!({})).await;
    let session_ctx = session_context(None);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let resolver = constant_approval_channel(SlackApprovalChannel::Thread, calls.clone());

    (default_input_requested_handler(Some(resolver)))(
        InputRequestedData {
            requests: vec![approval_request("approval-1")],
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx.clone(),
    )
    .await
    .unwrap();

    assert_eq!(
        calls.lock().as_slice(),
        &[("approval-1".to_string(), "test-session".to_string())]
    );
    assert!(
        !requests_to(&server, "chat.postMessage").await.is_empty(),
        "the thread destination posts the card publicly"
    );
    assert!(
        requests_to(&server, "conversations.open").await.is_empty(),
        "the thread destination never opens a direct message"
    );
}

#[tokio::test]
async fn routes_a_ctx_ask_question_through_the_same_destination_resolver() {
    let (server, channel_ctx, _session_ctx) =
        channel_stub(json!({ "triggeringUserId": "U_REVIEWER" })).await;
    let session_ctx = session_context(None);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let resolver = constant_approval_channel(SlackApprovalChannel::DirectMessage, calls.clone());

    (default_input_requested_handler(Some(resolver)))(
        InputRequestedData {
            requests: vec![question_request("question-1")],
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx.clone(),
    )
    .await
    .unwrap();

    assert_eq!(
        calls.lock().as_slice(),
        &[("question-1".to_string(), "test-session".to_string())]
    );

    // Call order: (1) the permalink preview, (2) the interactive controls (a question has no
    // separate tool-input detail post), both to the reviewer's DM; (3) the public "Waiting on a
    // response..." notice, in the thread.
    let posts = requests_to(&server, "chat.postMessage").await;
    assert!(
        posts.iter().any(|body| body["markdown_text"]
            == json!("Waiting on a response from <@U_REVIEWER>\u{2026}")),
        "expected the public waiting notice, got {posts:?}"
    );
    assert!(
        posts.iter().any(|body| body
            .to_string()
            .contains("eve_input:route:C123:111.222:question-1")),
        "expected the routed HITL controls, got {posts:?}"
    );
    assert!(
        channel_ctx
            .channel
            .state()
            .pending_approval_cards
            .is_empty(),
        "a question is not a tool-approval request, so no card is tracked"
    );
}

#[tokio::test]
async fn fails_closed_when_no_direct_message_reviewer_can_be_resolved() {
    let (server, channel_ctx, _session_ctx) = channel_stub(json!({})).await;
    let session_ctx = session_context(None);

    (default_input_requested_handler(Some(Arc::new(|_request, _ctx| {
        Box::pin(async { SlackApprovalChannel::DirectMessage })
            as BoxFuture<'static, SlackApprovalChannel>
    }))))(
        InputRequestedData {
            requests: vec![approval_request("approval-1")],
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx.clone(),
    )
    .await
    .unwrap();

    assert!(requests_to(&server, "chat.postMessage").await.is_empty());
    assert!(requests_to(&server, "conversations.open").await.is_empty());
    assert!(requests_to(&server, "chat.postEphemeral").await.is_empty());
}

#[tokio::test]
async fn rolls_back_partial_dm_delivery_without_announcing_an_unusable_approval() {
    let script = Scripted::new(vec![
        Outcome::Ok("dm1"),
        Outcome::Ok("dm2"),
        Outcome::SlackError("message_failed"),
    ]);
    let (server, channel_ctx, _session_ctx) = channel_stub_with(
        json!({ "triggeringMessageTs": "111.333", "triggeringUserId": "U_REVIEWER" }),
        script,
    )
    .await;
    let session_ctx = session_context(None);

    let error = (default_input_requested_handler(Some(Arc::new(|_request, _ctx| {
        Box::pin(async { SlackApprovalChannel::DirectMessage })
            as BoxFuture<'static, SlackApprovalChannel>
    }))))(
        InputRequestedData {
            requests: vec![approval_request("approval-1")],
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx.clone(),
    )
    .await
    .unwrap_err();

    assert!(
        error
            .to_string()
            .contains("Slack chat.postMessage failed: message_failed"),
        "{error}"
    );
    // The permalink preview (dm1) and the tool-input detail post (dm2) both succeeded before the
    // final controls post failed, so the handler rolls both back.
    let deletes = requests_to(&server, "chat.delete").await;
    assert!(deletes.contains(&json!({ "channel": "D123", "ts": "dm1" })));
    assert!(deletes.contains(&json!({ "channel": "D123", "ts": "dm2" })));
    assert!(
        requests_to(&server, "chat.postMessage")
            .await
            .iter()
            .all(|body| body["markdown_text"]
                != json!("Waiting on approval from <@U_REVIEWER>\u{2026}")),
        "the public announcement is never reached once delivery fails"
    );
    assert!(
        channel_ctx
            .channel
            .state()
            .pending_approval_cards
            .is_empty()
    );
}

#[tokio::test]
async fn keeps_the_actionable_dm_committed_when_its_thread_announcement_fails() {
    // Calls 1-3 (permalink, tool-input detail, controls) are the private DM delivery and all
    // succeed; call 4 is the public "Waiting on approval..." notice in the thread, which fails at
    // the transport level (the only way `SlackThread::post` itself returns `Err`, since it does
    // not check Slack's `ok` field) and is swallowed rather than propagated.
    let script = Scripted::new(vec![
        Outcome::Ok("dm1"),
        Outcome::Ok("dm2"),
        Outcome::Ok("dm3"),
        Outcome::HttpStatus(500),
    ]);
    let server = MockServer::start().await;
    mount_common(&server).await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(script)
        .mount(&server)
        .await;
    let transport = single_attempt_transport(&server);
    let (channel_ctx, session_ctx) = test_channel_context(
        channel_state(json!({
            "triggeringMessageTs": "111.333",
            "triggeringUserId": "U_REVIEWER",
        })),
        transport,
        "C123:111.222",
    );
    (default_input_requested_handler(Some(Arc::new(|_request, _ctx| {
        Box::pin(async { SlackApprovalChannel::DirectMessage })
            as BoxFuture<'static, SlackApprovalChannel>
    }))))(
        InputRequestedData {
            requests: vec![approval_request("approval-1")],
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx.clone(),
    )
    .await
    .unwrap();

    let private = requests_to(&server, "chat.postMessage")
        .await
        .into_iter()
        .filter(|body| body["channel"] == json!("D123"))
        .count();
    assert_eq!(private, 3);
    let card = channel_ctx
        .channel
        .state()
        .pending_approval_cards
        .get("approval-1")
        .cloned()
        .expect("the committed DM card is still tracked");
    assert_eq!(card.message_channel_id.as_deref(), Some("D123"));
    assert_eq!(card.message_ts, "dm3");
}

#[tokio::test]
async fn previews_the_triggering_message_and_updates_the_routed_dm_card_after_settlement() {
    let (server, channel_ctx, _session_ctx) = channel_stub(json!({
        "triggeringMessageTs": "111.333",
        "triggeringUserId": "U_REVIEWER",
    }))
    .await;
    let session_ctx = session_context(None);

    (default_input_requested_handler(Some(Arc::new(|_request, _ctx| {
        Box::pin(async { SlackApprovalChannel::DirectMessage })
            as BoxFuture<'static, SlackApprovalChannel>
    }))))(
        InputRequestedData {
            requests: vec![approval_request("approval-1")],
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx.clone(),
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert!(posts.iter().any(
        |body| body["markdown_text"] == json!("Waiting on approval from <@U_REVIEWER>\u{2026}")
    ));

    let opens = requests_to(&server, "conversations.open").await;
    assert_eq!(opens.len(), 1);

    let direct_messages: Vec<JsonValue> = posts
        .iter()
        .filter(|body| body["channel"] == json!("D123"))
        .cloned()
        .collect();
    assert_eq!(direct_messages.len(), 3);
    assert_eq!(direct_messages[0]["channel"], json!("D123"));
    assert_eq!(direct_messages[0]["markdown_text"], json!(PERMALINK));
    // Booleans travel as plain form-encoded strings; `decode_slack_api_body` only re-parses
    // values that look like JSON arrays/objects (see its doc comment).
    assert_eq!(direct_messages[0]["unfurl_links"], json!("true"));
    assert!(direct_messages[1].to_string().contains("private draft"));
    assert!(
        direct_messages[2]
            .to_string()
            .contains("eve_input:route:C123:111.222:tool-approval:approval-1")
    );

    let permalinks = requests_to(&server, "chat.getPermalink").await;
    assert!(permalinks.contains(&json!({ "channel": "C123", "message_ts": "111.333" })));

    let card_ts = channel_ctx
        .channel
        .state()
        .pending_approval_cards
        .get("approval-1")
        .expect("card tracked")
        .message_ts
        .clone();
    // Calls 1-3 (dm1..dm3) are the private delivery; call 4 is the public announcement.
    assert_eq!(card_ts, "dm3");
    assert_eq!(
        channel_ctx
            .channel
            .state()
            .pending_approval_cards
            .get("approval-1")
            .unwrap()
            .message_channel_id
            .as_deref(),
        Some("D123")
    );

    (default_events(crate::testing::fixed_clock())
        .approval_settled
        .clone()
        .unwrap())(
        ApprovalSettledData {
            deciding_receipt_id: None,
            outcome: ApprovalSettledOutcome::Approved,
            request_id: "approval-1".to_string(),
            responder_principal_id: "slack:T1:U_REVIEWER".to_string(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx.clone(),
    )
    .await
    .unwrap();

    let updates = requests_to(&server, "chat.update").await;
    let update = updates
        .iter()
        .find(|body| body["channel"] == json!("D123"))
        .expect("the routed DM card is updated");
    assert_eq!(update["text"], json!("Answered: Approve"));
    assert_eq!(update["ts"], json!("dm3"));
    assert!(!update["blocks"].to_string().contains("eve_input:route:"));
}

// -------------------------------------------------------------------------------------------
// describe("defaultEvents approval lifecycle")
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn sends_candidate_progress_privately() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": { "slack:T1:U777": "U777" },
    }))
    .await;
    let session_ctx = session_context(Some(slack_auth("U777")));

    (default_events(crate::testing::fixed_clock())
        .approval_candidate
        .clone()
        .unwrap())(
        ApprovalCandidateData {
            candidate_id: "candidate-1".to_string(),
            outcome: ApprovalCandidateOutcome::Pending,
            request_id: "approval-1".to_string(),
            responder_principal_id: "slack:T1:U777".to_string(),
            reason: None,
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(
        ephemerals,
        vec![json!({
            "user": "U777",
            "channel": "C123",
            "thread_ts": "111.222",
            "markdown_text": "Checking whether you can respond to this approval\u{2026}",
            "unfurl_links": "false",
            "unfurl_media": "false",
        })]
    );
}

#[tokio::test]
async fn routes_candidate_progress_from_event_identity_instead_of_ambient_auth() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": { "slack:T1:U777": "U777" },
        "teamId": "T1",
    }))
    .await;
    let wrong_ambient_user = session_context(Some(slack_auth("U_WRONG")));

    (default_events(crate::testing::fixed_clock())
        .approval_candidate
        .clone()
        .unwrap())(
        ApprovalCandidateData {
            candidate_id: "candidate-1".to_string(),
            outcome: ApprovalCandidateOutcome::Pending,
            request_id: "approval-1".to_string(),
            responder_principal_id: "slack:T1:U777".to_string(),
            reason: None,
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        wrong_ambient_user,
    )
    .await
    .unwrap();

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(ephemerals[0]["user"], json!("U777"));
    let mut expected = BTreeMap::new();
    expected.insert("slack:T1:U777".to_string(), "U777".to_string());
    assert_eq!(
        channel_ctx.channel.state().slack_users_by_principal,
        expected
    );
}

#[tokio::test]
async fn delivers_an_immediate_rejection_through_the_responder_mapping() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": { "slack:T1:U777": "U777" },
    }))
    .await;
    let session_ctx = session_context(Some(slack_auth("U777")));

    (default_events(crate::testing::fixed_clock())
        .approval_candidate
        .clone()
        .unwrap())(
        ApprovalCandidateData {
            candidate_id: "candidate-1".to_string(),
            outcome: ApprovalCandidateOutcome::Rejected,
            request_id: "approval-1".to_string(),
            responder_principal_id: "slack:T1:U777".to_string(),
            reason: Some("GitHub write access is required.".to_string()),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(ephemerals[0]["user"], json!("U777"));
    assert_eq!(
        ephemerals[0]["markdown_text"],
        json!("GitHub write access is required.")
    );
}

#[tokio::test]
async fn updates_the_shared_card_only_after_settlement() {
    let mut slack_users_by_principal = BTreeMap::new();
    slack_users_by_principal.insert("slack:T1:U777".to_string(), "U777".to_string());
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": slack_users_by_principal,
        "pendingApprovalCards": {
            "approval-1": {
                "messageBlocks": [
                    {
                        "actions": [{ "action_id": "eve_input:tool-approval:approval-1:button:1" }],
                        "body": { "text": "Approve?", "type": "mrkdwn" },
                        "type": "card",
                    },
                ],
                "messageTs": "123.456",
            },
        },
    }))
    .await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .approval_settled
        .clone()
        .unwrap())(
        ApprovalSettledData {
            deciding_receipt_id: None,
            outcome: ApprovalSettledOutcome::Approved,
            request_id: "approval-1".to_string(),
            responder_principal_id: "slack:T1:U777".to_string(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx.clone(),
        session_ctx,
    )
    .await
    .unwrap();

    let updates = requests_to(&server, "chat.update").await;
    let update = &updates[0];
    assert_eq!(update["channel"], json!("C123"));
    assert_eq!(update["text"], json!("Answered: Approve"));
    assert_eq!(update["ts"], json!("123.456"));
    assert!(update["blocks"].to_string().contains("Answered by <@U777>"));
    // `pending_approval_cards` is never `skip_serializing_if`-omitted on
    // `SlackChannelState` (see its doc comment), so `update_slack_state`'s merge loop writes the
    // now-empty map back over the raw adapter state and this matches eve's behavior exactly.
    assert!(
        channel_ctx
            .channel
            .state()
            .pending_approval_cards
            .is_empty()
    );
}

#[tokio::test]
async fn settles_the_request_when_its_buttons_carry_tool_approval_metadata() {
    let mut slack_users_by_principal = BTreeMap::new();
    slack_users_by_principal.insert("slack:T1:U777".to_string(), "U777".to_string());
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": slack_users_by_principal,
        "pendingApprovalCards": {
            "approval-1": {
                "messageBlocks": [
                    {
                        "actions": [
                            { "action_id": "eve_input:tool-approval:approval-1:button:0" },
                            { "action_id": "eve_input:tool-approval:approval-1:button:1" },
                        ],
                        "body": { "text": "Approve?", "type": "mrkdwn" },
                        "type": "card",
                    },
                ],
                "messageTs": "123.456",
            },
        },
    }))
    .await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .approval_settled
        .clone()
        .unwrap())(
        ApprovalSettledData {
            deciding_receipt_id: None,
            outcome: ApprovalSettledOutcome::Approved,
            request_id: "approval-1".to_string(),
            responder_principal_id: "slack:T1:U777".to_string(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
        },
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    let updates = requests_to(&server, "chat.update").await;
    assert!(
        !updates[0]["blocks"]
            .to_string()
            .contains("eve_input:tool-approval:approval-1")
    );
}

#[tokio::test]
async fn keeps_earlier_grouped_cards_settled_when_approvals_are_answered_out_of_order() {
    let request_ids: Vec<String> = (1..=5).map(|n| format!("approval-{n}")).collect();
    let message_blocks: Vec<JsonValue> = request_ids
        .iter()
        .map(|request_id| {
            json!({
                "actions": [
                    { "action_id": format!("eve_input:tool-approval:{request_id}:button:0") },
                    { "action_id": format!("eve_input:tool-approval:{request_id}:button:1") },
                ],
                "body": { "text": format!("Approve {request_id}?"), "type": "mrkdwn" },
                "type": "card",
            })
        })
        .collect();
    let mut pending_approval_cards = JsonObject::new();
    for request_id in &request_ids {
        pending_approval_cards.insert(
            request_id.clone(),
            json!({ "messageBlocks": message_blocks, "messageTs": "123.456" }),
        );
    }
    let mut slack_users_by_principal = BTreeMap::new();
    slack_users_by_principal.insert("slack:T1:U777".to_string(), "U777".to_string());
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": slack_users_by_principal,
        "pendingApprovalCards": JsonValue::Object(pending_approval_cards),
    }))
    .await;
    let session_ctx = session_context(None);

    let settlement_order = ["approval-5", "approval-2", "approval-1"];
    for (index, request_id) in settlement_order.iter().enumerate() {
        (default_events(crate::testing::fixed_clock())
            .approval_settled
            .clone()
            .unwrap())(
            ApprovalSettledData {
                deciding_receipt_id: None,
                outcome: ApprovalSettledOutcome::Approved,
                request_id: request_id.to_string(),
                responder_principal_id: "slack:T1:U777".to_string(),
                sequence: (index + 1) as u64,
                step_index: index as u64,
                turn_id: "turn-1".to_string(),
            },
            channel_ctx.clone(),
            session_ctx.clone(),
        )
        .await
        .unwrap();
    }

    let updates = requests_to(&server, "chat.update").await;
    for (index, _) in settlement_order.iter().enumerate() {
        let rendered = updates[index]["blocks"].to_string();
        for settled_request_id in &settlement_order[..=index] {
            assert!(
                !rendered.contains(&format!("eve_input:tool-approval:{settled_request_id}")),
                "update {index} should not still carry {settled_request_id}'s controls: {rendered}"
            );
        }
        for pending_request_id in request_ids
            .iter()
            .filter(|candidate| !settlement_order[..=index].contains(&candidate.as_str()))
        {
            assert!(
                rendered.contains(&format!("eve_input:tool-approval:{pending_request_id}")),
                "update {index} should still carry {pending_request_id}'s controls: {rendered}"
            );
        }
    }
}

// -------------------------------------------------------------------------------------------
// describe("defaultEvents authorization.required")
// -------------------------------------------------------------------------------------------

#[tokio::test]
async fn posts_a_public_status_and_delivers_the_challenge_ephemerally_to_the_event_principal() {
    let (server, channel_ctx, _unused) =
        channel_stub(json!({ "slackUsersByPrincipal": { "slack:T01:U777": "U777" } })).await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, None, None),
        channel_ctx.clone(),
        session_ctx,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0]["markdown_text"],
        json!("Connect with Notion to continue")
    );
    assert!(
        !posts[0]["markdown_text"]
            .as_str()
            .unwrap()
            .contains("https://")
    );

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(ephemerals.len(), 1);
    assert_eq!(ephemerals[0]["user"], json!("U777"));
    let text = ephemerals[0]["text"].as_str().expect("ephemeral text");
    assert!(text.contains("https://connect.example.com/a/sca_1"));

    let mut expected = BTreeMap::new();
    expected.insert("notion".to_string(), "dm1".to_string());
    assert_eq!(
        channel_ctx.channel.state().pending_auth_message_ts,
        expected
    );
}

#[tokio::test]
async fn does_not_post_a_public_status_for_candidate_scoped_authorization() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": { "slack:T01:U777": "U777" },
        "triggeringUserId": "U_OTHER",
    }))
    .await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, None, Some("candidate-1")),
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    assert!(requests_to(&server, "chat.postMessage").await.is_empty());
    assert_eq!(requests_to(&server, "chat.postEphemeral").await.len(), 1);
}

#[tokio::test]
async fn uses_only_the_event_principal_for_candidate_scoped_challenges() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": { "slack:T01:U777": "U_CANDIDATE" },
        "triggeringUserId": "U_STALE",
    }))
    .await;
    let wrong_ambient_user = session_context(Some(SessionAuthContext {
        attributes: {
            let mut attributes = AuthAttributes::new();
            attributes.insert(
                "user_id".to_string(),
                AuthAttributeValue::One("U_WRONG".to_string()),
            );
            attributes
        },
        authenticator: SLACK_WEBHOOK_AUTHENTICATOR.to_string(),
        issuer: None,
        principal_id: "slack:T01:U_WRONG".to_string(),
        principal_type: "user".to_string(),
        subject: None,
    }));

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, None, Some("candidate-1")),
        channel_ctx,
        wrong_ambient_user,
    )
    .await
    .unwrap();

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(ephemerals[0]["user"], json!("U_CANDIDATE"));
}

#[tokio::test]
async fn does_not_leak_a_candidate_challenge_when_its_mapping_is_missing() {
    let (server, channel_ctx, _unused) =
        channel_stub(json!({ "triggeringUserId": "U_STALE" })).await;
    let session_ctx = session_context(Some(slack_auth("U_WRONG")));

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, None, Some("candidate-missing")),
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    assert!(requests_to(&server, "chat.postEphemeral").await.is_empty());
}

#[tokio::test]
async fn targets_the_event_principal_instead_of_the_current_caller() {
    let (server, channel_ctx, _unused) =
        channel_stub(json!({ "triggeringUserId": "U_FIRST", "slackUsersByPrincipal": { "slack:T01:U777": "U777" } })).await;
    let current_caller = session_context(Some(slack_auth("U_CURRENT")));

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, None, None),
        channel_ctx,
        current_caller,
    )
    .await
    .unwrap();

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert_eq!(ephemerals[0]["user"], json!("U777"));
}

#[tokio::test]
async fn renders_the_device_user_code_in_the_ephemeral_blocks_and_fallback_text() {
    let (server, channel_ctx, _unused) =
        channel_stub(json!({ "slackUsersByPrincipal": { "slack:T01:U777": "U777" } })).await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, Some("OTB-DGO"), None, None),
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert!(ephemerals[0]["blocks"].to_string().contains("OTB-DGO"));
    assert!(
        ephemerals[0]["text"]
            .as_str()
            .expect("ephemeral text")
            .contains("(code: OTB-DGO)")
    );
}

#[tokio::test]
async fn renders_the_challenge_display_name_instead_of_the_title_cased_connection_name() {
    let (server, channel_ctx, _unused) =
        channel_stub(json!({ "slackUsersByPrincipal": { "slack:T01:U777": "U777" } })).await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, Some("Notion Workspace"), None),
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(
        posts[0]["markdown_text"],
        json!("Connect with Notion Workspace to continue")
    );
    let ephemerals = requests_to(&server, "chat.postEphemeral").await;
    assert!(
        ephemerals[0]["text"]
            .as_str()
            .expect("ephemeral text")
            .contains("Sign in with Notion Workspace")
    );
}

#[tokio::test]
async fn posts_a_link_free_public_status_when_the_event_principal_is_unmapped() {
    for principal in [None, Some("unknown"), Some("")] {
        let (server, channel_ctx, _unused) = channel_stub(json!({"triggeringUserId":"U_STALE", "slackUsersByPrincipal":{"slack:T1:U_CURRENT":"U_CURRENT"}, "pendingApprovalCandidateUsers":{"candidate-1":"U_STALE"}})).await;
        let session_ctx = session_context(Some(slack_auth("U_CURRENT")));
        let mut event = auth_required_event(None, Some("PRIVATE-CODE"), None, None);
        event.principal_id = principal.map(str::to_string);

        (default_events(crate::testing::fixed_clock())
            .authorization_required
            .clone()
            .unwrap())(event, channel_ctx.clone(), session_ctx)
        .await
        .unwrap();

        assert!(requests_to(&server, "chat.postEphemeral").await.is_empty());
        let posts = requests_to(&server, "chat.postMessage").await;
        assert_eq!(posts.len(), 1);
        assert_eq!(
            posts[0]["markdown_text"],
            json!("Authorization required for Notion (couldn't send the sign-in link privately)")
        );
        assert!(
            !posts[0]["markdown_text"]
                .as_str()
                .unwrap()
                .contains("https://")
        );
        assert!(!json!(posts).to_string().contains("PRIVATE-CODE"));
        let mut expected = BTreeMap::new();
        expected.insert("notion".to_string(), "dm1".to_string());
        assert_eq!(
            channel_ctx.channel.state().pending_auth_message_ts,
            expected
        );
    }
}

#[tokio::test]
async fn keeps_the_link_free_public_status_when_the_ephemeral_delivery_fails() {
    let server = MockServer::start().await;
    mount_ok(
        &server,
        "conversations.open",
        json!({ "ok": true, "channel": { "id": "D123" } }),
    )
    .await;
    mount_ok(
        &server,
        "chat.getPermalink",
        json!({ "ok": true, "permalink": PERMALINK }),
    )
    .await;
    mount_ok(&server, "chat.delete", json!({ "ok": true })).await;
    mount_ok(&server, "chat.update", json!({ "ok": true })).await;
    mount_ok(
        &server,
        "assistant.threads.setStatus",
        json!({ "ok": true }),
    )
    .await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(IncrementingTs(AtomicUsize::new(0)))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postEphemeral"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let transport = single_attempt_transport(&server);
    let (channel_ctx, session_ctx) = test_channel_context(
        channel_state(json!({ "slackUsersByPrincipal": { "slack:T01:U777": "U777" } })),
        transport,
        "C123:111.222",
    );
    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, None, None),
        channel_ctx.clone(),
        session_ctx,
    )
    .await
    .unwrap();

    let posts = requests_to(&server, "chat.postMessage").await;
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0]["markdown_text"],
        json!("Connect with Notion to continue")
    );
    let mut expected = BTreeMap::new();
    expected.insert("notion".to_string(), "dm1".to_string());
    assert_eq!(
        channel_ctx.channel.state().pending_auth_message_ts,
        expected
    );
}

#[tokio::test]
async fn reuses_an_existing_public_status_when_authorization_is_already_pending() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "slackUsersByPrincipal": {"slack:T01:U777": "U777"},
        "pendingAuthMessageTs": { "notion": "ts0" },
    }))
    .await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_required
        .clone()
        .unwrap())(
        auth_required_event(None, None, None, None),
        channel_ctx.clone(),
        session_ctx,
    )
    .await
    .unwrap();

    assert!(requests_to(&server, "chat.postMessage").await.is_empty());
    assert_eq!(requests_to(&server, "chat.postEphemeral").await.len(), 1);
    let mut expected = BTreeMap::new();
    expected.insert("notion".to_string(), "ts0".to_string());
    assert_eq!(
        channel_ctx.channel.state().pending_auth_message_ts,
        expected
    );
}

// -------------------------------------------------------------------------------------------
// describe("defaultEvents authorization.completed")
// -------------------------------------------------------------------------------------------

fn auth_completed_event(
    display_name: Option<&str>,
    outcome: AuthorizationOutcome,
) -> AuthorizationCompletedData {
    AuthorizationCompletedData {
        name: "notion".to_string(),
        outcome,
        sequence: 1,
        step_index: 0,
        turn_id: "turn_0".to_string(),
        attempt_id: None,
        authorization: display_name.map(|display_name| ConnectionAuthorizationChallenge {
            url: None,
            user_code: None,
            expires_at: None,
            instructions: None,
            display_name: Some(display_name.to_string()),
        }),
        candidate_id: None,
        reason: None,
    }
}

#[tokio::test]
async fn shows_that_the_session_is_resuming_after_authorization_succeeds() {
    let (server, channel_ctx, _unused) =
        channel_stub(json!({ "slackUsersByPrincipal": { "slack:T01:U777": "U777" } })).await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_completed
        .clone()
        .unwrap())(
        auth_completed_event(Some("Notion Workspace"), AuthorizationOutcome::Authorized),
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    let statuses = requests_to(&server, "assistant.threads.setStatus").await;
    assert!(
        statuses
            .iter()
            .any(|body| body["status"] == json!("Connected to Notion Workspace. Resuming..."))
    );
}

#[tokio::test]
async fn edits_the_public_status_in_place_when_one_was_posted() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "triggeringUserId": "U777",
        "pendingAuthMessageTs": { "notion": "ts1" },
    }))
    .await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_completed
        .clone()
        .unwrap())(
        auth_completed_event(None, AuthorizationOutcome::Authorized),
        channel_ctx.clone(),
        session_ctx,
    )
    .await
    .unwrap();

    let updates = requests_to(&server, "chat.update").await;
    assert_eq!(
        updates,
        vec![json!({
            "channel": "C123",
            "ts": "ts1",
            "text": ":white_check_mark: Notion connected",
        })]
    );
    assert!(requests_to(&server, "chat.postEphemeral").await.is_empty());
    // `pending_auth_message_ts` is never `skip_serializing_if`-omitted (see the same note on
    // `updates_the_shared_card_only_after_settlement` above), so this matches eve exactly.
    assert!(
        channel_ctx
            .channel
            .state()
            .pending_auth_message_ts
            .is_empty()
    );
}

#[tokio::test]
async fn renders_the_challenge_display_name_in_the_completion_status() {
    let (server, channel_ctx, _unused) = channel_stub(json!({
        "triggeringUserId": "U777",
        "pendingAuthMessageTs": { "notion": "ts1" },
    }))
    .await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_completed
        .clone()
        .unwrap())(
        auth_completed_event(Some("Notion Workspace"), AuthorizationOutcome::Authorized),
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    let updates = requests_to(&server, "chat.update").await;
    assert_eq!(
        updates,
        vec![json!({
            "channel": "C123",
            "ts": "ts1",
            "text": ":white_check_mark: Notion Workspace connected",
        })]
    );
}

#[tokio::test]
async fn stays_silent_when_no_public_status_was_recorded() {
    let (server, channel_ctx, _unused) =
        channel_stub(json!({ "slackUsersByPrincipal": { "slack:T01:U777": "U777" } })).await;
    let session_ctx = session_context(None);

    (default_events(crate::testing::fixed_clock())
        .authorization_completed
        .clone()
        .unwrap())(
        auth_completed_event(None, AuthorizationOutcome::Failed),
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    assert!(requests_to(&server, "chat.update").await.is_empty());
    assert!(requests_to(&server, "chat.postMessage").await.is_empty());
    assert!(requests_to(&server, "chat.postEphemeral").await.is_empty());
}
