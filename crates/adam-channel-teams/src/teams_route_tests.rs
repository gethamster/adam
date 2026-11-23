//! Route, `receive`, and default-event cases ported 1:1 from eve
//! `public/channels/teams/teamsChannel.test.ts` and `public/channels/teams/defaults.test.ts`.
//!
//! eve's `firePost` hands the route a mocked `send`; here
//! [`adam_channel::testing::RecordingRuntime`] records every continuation command, so eve's
//! `send.mock.calls[0][0]` address `TENANT:CONV:` is the runtime token `teams:TENANT:CONV:`.
//! eve stubs `thread.post` / `fetch`; here the Bot Connector `serviceUrl` points at a
//! [`wiremock::MockServer`] and the recorded requests are asserted.

use crate::test_support::ConnectorServer;
use adam_channel::testing::{RecordingRuntime, fire_receive, fire_route};
use adam_context::keys::{AUTH_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession};
use http::Method;
use wiremock::matchers::any;
use wiremock::{Mock, ResponseTemplate};

use super::*;
use crate::api::{TeamsAccessTokenResult, TeamsTokenProvider};
use crate::verify::TeamsWebhookVerifierOutcome;

#[path = "teams_receipt_tests.rs"]
mod receipt_tests;

#[path = "teams_ai_generated_tests.rs"]
mod ai_generated_tests;

async fn connector(activity_id: &str) -> ConnectorServer {
    // A dedicated origin cannot inherit another test runtime's pooled connection.
    let server = ConnectorServer::start().await;
    Mock::given(any())
        // Keep fixture connections on the request's own test runtime, including
        // explicit runtime-lifetime tests; production pooling remains unchanged.
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("connection", "close")
                .set_body_json(json!({ "id": activity_id })),
        )
        .mount(&server)
        .await;
    server
}

fn accept_all() -> TeamsWebhookVerifier {
    Arc::new(|_request, _body| Box::pin(async { TeamsWebhookVerifierOutcome::Accept }))
}

fn token_provider() -> TeamsTokenProvider {
    TeamsTokenProvider(Arc::new(|| {
        Box::pin(async { Ok(TeamsAccessTokenResult::Token("test-token".to_string())) })
    }))
}

fn credentials() -> TeamsChannelCredentials {
    TeamsChannelCredentials {
        token_provider: Some(token_provider()),
        webhook_verifier: Some(accept_all()),
        ..Default::default()
    }
}

fn on_message(result: TeamsInboundResult) -> OnMessageFn {
    Arc::new(move |_ctx, _message| {
        let result = result.clone();
        Box::pin(async move { Ok(result) })
    })
}

fn accept_null_auth() -> TeamsInboundResult {
    Some(TeamsInboundResultValue {
        auth: None,
        context: None,
        title: None,
    })
}

fn base_activity(service_url: &str, conversation_type: &str) -> Value {
    json!({
        "channelData": {
            "channel": { "id": "CHANNEL" },
            "team": { "id": "TEAM" },
            "tenant": { "id": "TENANT" },
        },
        "conversation": { "conversationType": conversation_type, "id": "CONV" },
        "from": { "id": "USER", "name": "Ada" },
        "id": "ACTIVITY_1",
        "recipient": { "id": "BOT", "name": "eve Bot" },
        "serviceUrl": service_url,
    })
}

fn message_activity(service_url: &str, conversation_type: &str) -> Value {
    let mut activity = base_activity(service_url, conversation_type);
    let object = activity.as_object_mut().unwrap();
    object.insert(
        "entities".into(),
        json!([{
            "mentioned": { "id": "BOT", "name": "eve Bot" },
            "text": "<at>eve Bot</at>",
            "type": "mention",
        }]),
    );
    object.insert(
        "text".into(),
        json!(if conversation_type == "personal" {
            "hello"
        } else {
            "<at>eve Bot</at> hello"
        }),
    );
    object.insert("textFormat".into(), json!("xml"));
    object.insert("type".into(), json!("message"));
    activity
}

fn set(activity: &mut Value, key: &str, value: Value) {
    activity.as_object_mut().unwrap().insert(key.into(), value);
}

async fn fire_post_with(
    channel: &Channel,
    body: &Value,
    runtime: RecordingRuntime,
) -> (ChannelResponse, Arc<RecordingRuntime>) {
    let runtime = Arc::new(runtime);
    let request = ChannelRequest::new(
        Method::POST,
        url::Url::parse("https://eve.test/eve/v1/teams").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_body(serde_json::to_vec(body).unwrap());
    let response = fire_route(channel, "teams", request, runtime.clone())
        .await
        .unwrap();
    (response, runtime)
}

async fn fire_post(channel: &Channel, body: &Value) -> (ChannelResponse, Arc<RecordingRuntime>) {
    fire_post_with(channel, body, RecordingRuntime::default()).await
}

#[tokio::test]
async fn dispatches_verified_personal_messages_with_teams_state() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(on_message(Some(TeamsInboundResultValue {
            auth: Some(SessionAuthContext {
                attributes: Default::default(),
                authenticator: "test".to_string(),
                issuer: None,
                principal_id: "USER".to_string(),
                principal_type: "user".to_string(),
                subject: None,
            }),
            context: None,
            title: Some("Teams run".to_string()),
        }))),
        ..Default::default()
    });

    // No session owns the conversation yet, so the title rides on the new run.
    let (response, runtime) = fire_post_with(
        &channel,
        &message_activity(&server.uri(), "personal"),
        RecordingRuntime::unowned(),
    )
    .await;

    assert_eq!(response.status, StatusCode::OK);
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert_eq!(token, "teams:TENANT:CONV:");
    let state = &send["payload"]["state"];
    assert_eq!(state["conversationId"], "CONV");
    assert_eq!(state["replyToActivityId"], Value::Null);
    assert_eq!(state["serviceUrl"], server.uri());
    assert_eq!(
        runtime.created.lock()[0].title.as_deref(),
        Some("Teams run")
    );
    let context = send["payload"]["context"][0].as_str().unwrap();
    assert!(context.contains("<teams_context>"), "{context}");
    assert!(context.contains("bot_id: BOT"), "{context}");
    assert!(context.contains("is_mentioned: true"), "{context}");
}

#[tokio::test]
async fn marks_an_accepted_personal_message_without_a_mention_as_not_mentioned() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(on_message(accept_null_auth())),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "personal");
    set(&mut raw, "entities", json!([]));
    set(&mut raw, "text", json!("Could you investigate?"));

    let (_, runtime) = fire_post(&channel, &raw).await;

    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let context = sends[0].1["payload"]["context"][0].as_str().unwrap();
    assert!(context.contains("bot_id: BOT"), "{context}");
    assert!(context.contains("is_mentioned: false"), "{context}");
}

#[tokio::test]
async fn default_dispatch_ignores_unmentioned_group_messages() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "groupChat");
    set(&mut raw, "entities", json!([]));

    let (_, runtime) = fire_post(&channel, &raw).await;
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn default_dispatch_ignores_bot_authored_personal_messages() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "personal");
    set(
        &mut raw,
        "from",
        json!({ "id": "OTHER_BOT", "name": "Other bot", "role": "bot" }),
    );

    let (_, runtime) = fire_post(&channel, &raw).await;
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn bot_account_ids_and_case_insensitive_bot_roles_do_not_start_turns() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    for sender in [
        json!({"id":"28:other-app","name":"Other"}),
        json!({"id":"other","role":"BOT"}),
        json!({"id":"28:BOT","role":"user"}),
    ] {
        let mut raw = message_activity(&server.uri(), "personal");
        set(&mut raw, "from", sender);
        let (_, runtime) = fire_post(&channel, &raw).await;
        assert!(
            runtime.sends().is_empty(),
            "bot sender must not create a turn"
        );
    }
}

/// A runtime whose every continuation resolves to a live session (`resolveSession` returning
/// `{ id: "SESSION" }`).
fn subscribed_runtime() -> RecordingRuntime {
    RecordingRuntime {
        session_events: Some(Vec::new()),
        ..Default::default()
    }
}

#[tokio::test]
async fn exposes_the_subscription_helper_to_onmessage() {
    let server = connector("act1").await;
    let observed: Arc<Mutex<Vec<bool>>> = Arc::default();
    let observed_by_hook = observed.clone();
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(Arc::new(move |ctx, _message| {
            let observed = observed_by_hook.clone();
            Box::pin(async move {
                let subscribed = ctx.is_subscribed().await?;
                observed.lock().push(subscribed);
                Ok(None)
            })
        })),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "channel");
    set(&mut raw, "entities", json!([]));
    set(
        &mut raw,
        "conversation",
        json!({ "conversationType": "channel", "id": "CONV;messageid=THREAD_ROOT" }),
    );

    let (_, runtime) = fire_post_with(&channel, &raw, subscribed_runtime()).await;

    assert_eq!(*observed.lock(), vec![true]);
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn allows_a_mention_or_subscription_onmessage_policy() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(Arc::new(|ctx, message| {
            Box::pin(async move {
                Ok(if message.is_bot_mentioned || ctx.is_subscribed().await? {
                    accept_null_auth()
                } else {
                    None
                })
            })
        })),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "channel");
    set(&mut raw, "entities", json!([]));
    set(
        &mut raw,
        "conversation",
        json!({ "conversationType": "channel", "id": "CONV;messageid=THREAD_ROOT" }),
    );

    let (_, runtime) = fire_post_with(&channel, &raw, subscribed_runtime()).await;
    assert_eq!(runtime.sends().len(), 1);
    assert_eq!(runtime.sends()[0].0, "teams:TENANT:CONV:THREAD_ROOT");
}

#[tokio::test]
async fn passes_bot_authored_messages_to_onmessage() {
    let server = connector("act1").await;
    type Seen = Arc<Mutex<Vec<(String, Option<String>)>>>;
    let seen: Seen = Arc::default();
    let seen_by_hook = seen.clone();
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(Arc::new(move |_ctx, message| {
            let seen = seen_by_hook.clone();
            Box::pin(async move {
                seen.lock()
                    .push((message.from.id.clone(), message.from.role.clone()));
                Ok(None)
            })
        })),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "channel");
    set(&mut raw, "entities", json!([]));
    set(
        &mut raw,
        "from",
        json!({ "id": "OTHER_BOT", "name": "Other bot", "role": "bot" }),
    );

    let (_, runtime) = fire_post(&channel, &raw).await;

    assert_eq!(
        *seen.lock(),
        vec![("OTHER_BOT".to_string(), Some("bot".to_string()))]
    );
    assert!(runtime.sends().is_empty());
}

fn invoke_activity(service_url: &str, eve_input: Value) -> Value {
    let mut activity = base_activity(service_url, "channel");
    set(&mut activity, "name", json!("adaptiveCard/action"));
    set(&mut activity, "type", json!("invoke"));
    set(
        &mut activity,
        "value",
        json!({ "action": { "data": { "eve_input": eve_input } } }),
    );
    activity
}

#[tokio::test]
async fn resumes_tool_approvals_with_the_clicker_s_auth_and_durable_teams_identity() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let mut raw = invoke_activity(
        &server.uri(),
        json!({
            "replyToActivityId": "THREAD_ROOT",
            "kind": "tool-approval",
            "requestId": "REQ",
            "optionId": "approve",
        }),
    );
    set(
        &mut raw,
        "from",
        json!({ "aadObjectId": "AAD_USER", "id": "USER", "name": "Ada" }),
    );

    let (response, runtime) = fire_post(&channel, &raw).await;

    let body: Value = response.body_json().unwrap();
    assert_eq!(body["statusCode"], 200);
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert_eq!(token, "teams:TENANT:CONV:THREAD_ROOT");
    assert_eq!(send["auth"]["subject"], "AAD_USER");
    assert_eq!(
        send["payload"]["inputResponses"],
        json!([{ "optionId": "approve", "requestId": "REQ" }])
    );
    let account = &send["payload"]["state"]["approvalResponderAccounts"]["teams:TENANT:USER"];
    assert_eq!(account["id"], "USER");
    assert_eq!(account["name"], "Ada");
}

#[tokio::test]
async fn handles_unmentioned_message_form_hitl_responses_before_the_mention_gate() {
    let server = connector("act1").await;
    let on_message_calls: Arc<Mutex<usize>> = Arc::default();
    let counted = on_message_calls.clone();
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_input_response: Some(Arc::new(|_ctx, _activity| {
            Box::pin(async { Ok(Some(TeamsInputResponseResultValue { auth: None })) })
        })),
        on_message: Some(Arc::new(move |_ctx, _message| {
            *counted.lock() += 1;
            Box::pin(async { Ok(None) })
        })),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "channel");
    set(&mut raw, "entities", json!([]));
    set(&mut raw, "text", json!(""));
    set(
        &mut raw,
        "value",
        json!({
            "eve_input": {
                "replyToActivityId": "THREAD_ROOT",
                "requestId": "REQ",
                "optionId": "cancel",
            },
        }),
    );

    let (_, runtime) = fire_post(&channel, &raw).await;

    assert_eq!(*on_message_calls.lock(), 0);
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].0, "teams:TENANT:CONV:THREAD_ROOT");
    assert_eq!(
        sends[0].1["payload"]["inputResponses"],
        json!([{ "optionId": "cancel", "requestId": "REQ" }])
    );
}

#[tokio::test]
async fn rejects_hitl_responses_when_a_custom_message_gate_has_no_input_gate() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(on_message(accept_null_auth())),
        ..Default::default()
    });
    let raw = invoke_activity(
        &server.uri(),
        json!({
            "replyToActivityId": "THREAD_ROOT",
            "requestId": "REQ",
            "optionId": "approve",
        }),
    );

    let (_, runtime) = fire_post(&channel, &raw).await;
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn normalizes_suffixed_channel_conversation_ids_through_the_route() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(on_message(accept_null_auth())),
        ..Default::default()
    });
    let mut raw = message_activity(&server.uri(), "channel");
    set(
        &mut raw,
        "conversation",
        json!({ "conversationType": "channel", "id": "CONV;messageid=THREAD_ROOT" }),
    );
    set(&mut raw, "replyToId", json!("VOLATILE_ACTIVITY"));

    let (_, runtime) = fire_post(&channel, &raw).await;

    let sends = runtime.sends();
    assert_eq!(sends[0].0, "teams:TENANT:CONV:THREAD_ROOT");
    assert_eq!(
        sends[0].1["payload"]["state"]["replyToActivityId"],
        "THREAD_ROOT"
    );
}

#[tokio::test]
async fn keeps_a_channel_thread_token_stable_when_follow_ups_omit_replytoid() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_message: Some(on_message(accept_null_auth())),
        ..Default::default()
    });
    let mut initial = message_activity(&server.uri(), "channel");
    set(
        &mut initial,
        "conversation",
        json!({ "conversationType": "channel", "id": "CONV;messageid=THREAD_ROOT" }),
    );
    set(&mut initial, "id", json!("THREAD_ROOT"));
    let mut follow_up = initial.clone();
    set(&mut follow_up, "id", json!("FOLLOW_UP_ACTIVITY"));

    let (_, initial_runtime) = fire_post(&channel, &initial).await;
    let (_, follow_up_runtime) = fire_post(&channel, &follow_up).await;

    let initial_token = initial_runtime.sends()[0].0.clone();
    assert_eq!(follow_up_runtime.sends()[0].0, initial_token);
    assert_eq!(
        follow_up_runtime.sends()[0].1["payload"]["state"]["replyToActivityId"],
        "THREAD_ROOT"
    );
    assert_eq!(initial_token, "teams:TENANT:CONV:THREAD_ROOT");
}

#[tokio::test]
async fn receive_starts_proactive_sessions_and_anchors_initial_channel_messages() {
    let server = connector("ANCHOR").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(TeamsChannelCredentials {
            token_provider: Some(token_provider()),
            ..Default::default()
        }),
        ..Default::default()
    });
    let runtime = Arc::new(RecordingRuntime::default());

    fire_receive(
        &channel,
        "teams",
        ReceiveInput {
 history: Some(receive_imported_history()),
            context: Some(vec!["receiver caller context".into()]),
            title: Some("Receiver caller title".into()),
            output_schema: Some(serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()),
            idempotency_key: None,
            message: adam_protocol::UserContent::text("Begin"),
            target: json!({
                "conversationId": "CONV",
                "conversationType": "channel",
                "initialMessage": "Investigation",
                "serviceUrl": format!("{}/teams", server.uri()),
                "tenantId": "TENANT",
            }),
            auth: None,
        },
        runtime.clone(),
    )
    .await
    .unwrap();

    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests[0].url.path(),
        "/teams/v3/conversations/CONV/activities"
    );
    let created = runtime.created.lock();
    assert_eq!(
        created[0].input.context,
        Some(vec!["receiver caller context".into()])
    );
    assert_eq!(created[0].title.as_deref(), Some("Receiver caller title"));
    assert_eq!(created[0].input.history, Some(receive_imported_history()));
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].input.output_schema, serde_json::json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().cloned());
    assert_eq!(
        created[0].continuation_token.as_deref(),
        Some("teams:TENANT:CONV:ANCHOR")
    );
    assert_eq!(
        created[0].adapter.state.as_ref().unwrap()["replyToActivityId"],
        "ANCHOR"
    );
}

// ---------------------------------------------------------------------------------------------
// Default event handlers (`defaults.test.ts` and the event-driven `teamsChannel.test.ts` case)
// ---------------------------------------------------------------------------------------------

struct EventHarness {
    channel: ChannelContext<TeamsChannelContext>,
    session: Arc<dyn adam_definitions::context::SessionContext>,
}

fn event_harness(config: &TeamsChannelConfig, state: Value) -> EventHarness {
    let state: TeamsChannelState = serde_json::from_value(state).unwrap();
    let shared = new_state_handle(state);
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
            channel: Arc::new(rebuild_teams_context(
                config,
                shared.clone(),
                Some(session.clone()),
            )),
            state: shared,
            ctx,
            session,
        },
        session: session_context,
    }
}

impl EventHarness {
    fn state(&self) -> TeamsChannelState {
        self.channel.channel.state()
    }
}

fn defaults_harness(server: &ConnectorServer, state: Value) -> EventHarness {
    let mut base = json!({
        "bot": null,
        "channelId": null,
        "conversationId": "conv1",
        "conversationType": "personal",
        "replyToActivityId": null,
        "serviceUrl": server.uri(),
        "teamId": null,
        "tenantId": null,
        "triggeringUser": null,
    });
    for (key, value) in state.as_object().unwrap() {
        set(&mut base, key, value.clone());
    }
    event_harness(
        &TeamsChannelConfig {
            credentials: Some(credentials()),
            ..Default::default()
        },
        base,
    )
}

fn event<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

async fn requests(server: &ConnectorServer) -> Vec<(String, String, Value)> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .map(|request| {
            (
                request.method.to_string(),
                request.url.path().to_string(),
                request.body_json().unwrap_or(Value::Null),
            )
        })
        .collect()
}

fn approval_request() -> Value {
    json!({
        "requests": [{
            "action": { "callId": "call-1", "input": {}, "kind": "tool-call", "toolName": "deploy" },
            "kind": "tool-approval",
            "options": [
                { "id": "approve", "label": "Approve" },
                { "id": "cancel", "label": "Cancel" },
            ],
            "prompt": "Approve deployment?",
            "requestId": "approval_1",
        }],
        "sequence": 1,
        "stepIndex": 0,
        "turnId": "turn-1",
    })
}

#[tokio::test]
async fn records_a_posted_tool_approval_card_for_settlement() {
    let server = connector("act1").await;
    let harness = defaults_harness(&server, json!({}));

    (default_events().input_requested.unwrap())(
        event(approval_request()),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let posts: Vec<_> = requests(&server)
        .await
        .into_iter()
        .filter(|(method, path, _)| method == "POST" && path.ends_with("/activities"))
        .collect();
    assert_eq!(posts.len(), 1);
    assert_eq!(
        serde_json::to_value(&harness.state().pending_approval_cards).unwrap(),
        json!({ "approval_1": { "activityId": "act1", "prompt": "Approve deployment?" } })
    );
}

#[tokio::test]
async fn posts_literal_hitl_text_and_settles_with_the_literal_responder_name() {
    let server = connector("card1").await;
    let prompt = "Open [docs](https://other.example/path)? **Review** <at>user</at>";
    let responder = "**Ada** [profile](https://other.example/ada)";
    let harness = defaults_harness(
        &server,
        json!({
            "approvalResponderAccounts": { "teams:TENANT:USER": { "id": "USER", "name": responder } },
        }),
    );
    let events = default_events();
    for kind in ["tool-approval", "question"] {
        let mut requested = approval_request();
        requested["requests"][0]["kind"] = json!(kind);
        requested["requests"][0]["requestId"] = json!(kind);
        requested["requests"][0]["prompt"] = json!(prompt);
        requested["requests"][0]["action"]["input"] = json!({ "url": prompt });
        (events.input_requested.clone().unwrap())(
            event(requested),
            harness.channel.clone(),
            harness.session.clone(),
        )
        .await
        .unwrap();
    }
    (events.approval_settled.unwrap())(
        event(json!({
            "outcome": "approved",
            "requestId": "tool-approval",
            "responderPrincipalId": "teams:TENANT:USER",
            "sequence": 1,
            "stepIndex": 0,
            "turnId": "turn-1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let sent = requests(&server).await;
    let posts: Vec<_> = sent
        .iter()
        .filter(|(method, _, _)| method == "POST")
        .collect();
    assert_eq!(posts.len(), 2);
    for (_, _, body) in posts {
        assert_eq!(body["textFormat"], "plain");
        assert!(body["text"].as_str().unwrap().starts_with(prompt));
        assert_eq!(
            body["attachments"][0]["content"]["body"][0],
            json!({
                "inlines": [{ "text": prompt, "type": "TextRun" }],
                "type": "RichTextBlock",
            })
        );
    }
    let (_, path, updated) = sent.iter().find(|(method, _, _)| method == "PUT").unwrap();
    assert!(path.ends_with("/activities/card1"));
    let card = &updated["attachments"][0]["content"];
    assert_eq!(card["body"][0]["inlines"][0]["text"], prompt);
    assert_eq!(card["body"][1]["type"], "RichTextBlock");
    assert_eq!(card["body"][1]["inlines"][0]["type"], "TextRun");
    assert_eq!(
        card["body"][1]["inlines"][0]["text"],
        format!("Answered: Approved by {responder}")
    );
    assert!(card.get("actions").is_none());
    assert!(updated.get("text").is_none());
    assert!(updated.get("textFormat").is_none());
    assert!(harness.state().pending_approval_cards.is_empty());
}

#[tokio::test]
async fn replaces_the_settled_approval_card_with_the_responder_s_identity() {
    let server = connector("act1").await;
    let harness = defaults_harness(
        &server,
        json!({
            "approvalResponderAccounts": { "teams:TENANT:USER": { "id": "USER", "name": "Ada" } },
            "pendingApprovalCards": {
                "approval_1": { "activityId": "approval-card", "prompt": "Approve deployment?" },
            },
        }),
    );

    (default_events().approval_settled.unwrap())(
        event(json!({
            "outcome": "approved",
            "requestId": "approval_1",
            "responderPrincipalId": "teams:TENANT:USER",
            "sequence": 1,
            "stepIndex": 0,
            "turnId": "turn-1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let updates: Vec<_> = requests(&server)
        .await
        .into_iter()
        .filter(|(method, _, _)| method == "PUT")
        .collect();
    assert_eq!(updates.len(), 1);
    assert!(updates[0].1.ends_with("/activities/approval-card"));
    assert!(updates[0].2["attachments"].is_array());
    assert!(
        updates[0]
            .2
            .to_string()
            .contains("Answered: Approved by Ada"),
        "{}",
        updates[0].2
    );
    assert!(harness.state().pending_approval_cards.is_empty());
}

fn auth_required_event(display_name: Option<&str>) -> Value {
    let mut authorization = json!({ "url": "https://connect.example.com/a/sca_1" });
    if let Some(display_name) = display_name {
        set(&mut authorization, "displayName", json!(display_name));
    }
    json!({
        "authorization": authorization,
        "description": "Authorization required for notion",
        "name": "notion",
        "sequence": 0,
        "stepIndex": 0,
        "turnId": "turn_0",
    })
}

#[tokio::test]
async fn shared_authorization_card_never_posts_a_url_code_or_instructions() {
    let server = connector("act1").await;
    let harness = defaults_harness(
        &server,
        json!({"conversationType":"channel","triggeringUser":{"id":"USER","name":"Ada"}}),
    );
    let mut data = auth_required_event(None);
    data["authorization"]["userCode"] = json!("private-code");
    data["authorization"]["instructions"] = json!("private-instructions");
    (default_events().authorization_required.unwrap())(
        event(data),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    let posted = requests(&server).await;
    let shared = posted[0].2.to_string();
    for secret in [
        "connect.example.com",
        "private-code",
        "private-instructions",
    ] {
        assert!(!shared.contains(secret), "shared card leaked {secret}")
    }
    assert!(shared.contains("Action.Execute"));
}

#[tokio::test]
async fn authorization_reveal_requires_the_pending_attempts_exact_authenticated_principal() {
    let server = connector("act1").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let required = json!({"type":"authorization.required","data":{"description":"connect","name":"notion","sequence":0,"stepIndex":0,"turnId":"turn","attemptId":"attempt","principalId":"teams:TENANT:USER","principalIdentity":{"authenticator":"teams-activity","issuer":"teams:TENANT","principalId":"teams:TENANT:USER","principalType":"user"},"authorization":{"url":"https://private.example/sign-in","userCode":"private-code"}}});
    let completed = json!({"type":"authorization.completed","data":{"name":"notion","outcome":"authorized","sequence":1,"stepIndex":0,"turnId":"turn","attemptId":"attempt"}});
    for (sender, attempt, events, allowed) in [
        ("USER", "attempt", vec![required.clone()], true),
        ("OTHER", "attempt", vec![required.clone()], false),
        ("USER", "wrong", vec![required.clone()], false),
        ("USER", "attempt", vec![required.clone(), completed], false),
        (
            "USER",
            "attempt",
            vec![{
                let mut old = required.clone();
                old["data"].as_object_mut().unwrap().remove("principalId");
                old
            }],
            false,
        ),
        (
            "USER",
            "attempt",
            vec![{
                let mut foreign = required.clone();
                foreign["data"]["principalIdentity"]["issuer"] = json!("different-issuer");
                foreign
            }],
            false,
        ),
        (
            "USER",
            "attempt",
            vec![{
                let mut foreign = required.clone();
                foreign["data"]["principalIdentity"]["principalType"] = json!("service");
                foreign
            }],
            false,
        ),
    ] {
        let mut raw = invoke_activity(&server.uri(), json!({}));
        raw["from"]["id"] = json!(sender);
        raw["value"] = json!({"action":{"data":{"eve_authorization":{"name":"notion","attemptId":attempt,"replyToActivityId":"root","principalId":"teams:TENANT:USER","url":"https://attacker.invalid"}}}});
        let (response, runtime) = fire_post_with(
            &channel,
            &raw,
            RecordingRuntime {
                session_events: Some(
                    events
                        .into_iter()
                        .map(|event| serde_json::from_value(event).unwrap())
                        .collect(),
                ),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(response.status, StatusCode::OK);
        let answer = response.body_json::<Value>().unwrap();
        assert_eq!(
            answer.to_string().contains("private.example"),
            allowed,
            "{sender}/{attempt}: {answer}"
        );
        assert_eq!(answer.to_string().contains("private-code"), allowed);
        assert!(!answer.to_string().contains("attacker.invalid"));
        assert!(runtime.sends().is_empty());
    }
}

#[tokio::test]
async fn renders_the_title_cased_connection_name_when_the_challenge_has_no_displayname() {
    let server = connector("act1").await;
    let harness = defaults_harness(&server, json!({}));

    (default_events().authorization_required.unwrap())(
        event(auth_required_event(None)),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let posted = requests(&server).await;
    assert_eq!(
        posted[0].2["text"],
        "Authorization required for Notion: https://connect.example.com/a/sca_1"
    );
    assert_eq!(
        harness.state().pending_auth_activity_id.as_deref(),
        Some("act1")
    );
}

#[tokio::test]
async fn renders_the_challenge_displayname_instead_of_the_title_cased_connection_name() {
    let server = connector("act1").await;
    let harness = defaults_harness(&server, json!({}));

    (default_events().authorization_required.unwrap())(
        event(auth_required_event(Some("Notion Workspace"))),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let posted = requests(&server).await;
    assert_eq!(
        posted[0].2["text"],
        "Authorization required for Notion Workspace: https://connect.example.com/a/sca_1"
    );
    assert!(
        posted[0].2["attachments"]
            .to_string()
            .contains("Sign in with Notion Workspace")
    );
}

async fn complete_authorization(harness: &EventHarness, authorization: Option<Value>) {
    let mut data = json!({
        "name": "notion",
        "outcome": "authorized",
        "sequence": 1,
        "stepIndex": 0,
        "turnId": "turn_0",
    });
    if let Some(authorization) = authorization {
        set(&mut data, "authorization", authorization);
    }
    (default_events().authorization_completed.unwrap())(
        event(data),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn restarts_the_typing_indicator_after_authorization_succeeds() {
    let server = connector("act1").await;
    let harness = defaults_harness(&server, json!({}));

    complete_authorization(&harness, None).await;

    let typing: Vec<_> = requests(&server)
        .await
        .into_iter()
        .filter(|(_, _, body)| body["type"] == "typing")
        .collect();
    assert_eq!(typing.len(), 1);
}

#[tokio::test]
async fn renders_the_challenge_displayname_in_the_completion_status() {
    let server = connector("act1").await;
    let harness = defaults_harness(&server, json!({ "pendingAuthActivityId": "act1" }));

    complete_authorization(&harness, Some(json!({ "displayName": "Notion Workspace" }))).await;

    let updates: Vec<_> = requests(&server)
        .await
        .into_iter()
        .filter(|(method, _, _)| method == "PUT")
        .collect();
    assert_eq!(updates.len(), 1);
    assert!(updates[0].1.ends_with("/activities/act1"));
    assert!(
        updates[0]
            .2
            .to_string()
            .contains("Notion Workspace connected")
    );
    assert_eq!(harness.state().pending_auth_activity_id, None);
}

#[tokio::test]
async fn falls_back_to_the_title_cased_connection_name_without_a_displayname() {
    let server = connector("act1").await;
    let harness = defaults_harness(&server, json!({ "pendingAuthActivityId": "act1" }));

    complete_authorization(&harness, None).await;

    let updates: Vec<_> = requests(&server)
        .await
        .into_iter()
        .filter(|(method, _, _)| method == "PUT")
        .collect();
    assert!(updates[0].2.to_string().contains("Notion connected"));
}

#[tokio::test]
async fn updates_a_posted_approval_card_after_a_durable_cancel_settlement() {
    // eve: the first Bot Connector call answers an empty 200, so no card id is recorded.
    let server = ConnectorServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "updated-card" })))
        .with_priority(2)
        .mount(&server)
        .await;
    let config = TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    };
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let harness = event_harness(
        &config,
        json!({
            "bot": { "id": "BOT" },
            "conversationId": "19:conversation@thread.tacv2;messageid=THREAD_ROOT",
            "conversationType": "channel",
            "replyToActivityId": "THREAD_ROOT",
            "serviceUrl": server.uri(),
            "tenantId": "TENANT",
        }),
    );
    let events = default_events();

    (events.input_requested.clone().unwrap())(
        event(approval_request()),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    assert!(harness.state().pending_approval_cards.is_empty());

    let mut raw = invoke_activity(
        &server.uri(),
        json!({
            "kind": "tool-approval",
            "prompt": "Approve deployment?",
            "optionId": "cancel",
            "replyToActivityId": "THREAD_ROOT",
            "requestId": "approval_1",
        }),
    );
    set(
        &mut raw,
        "conversation",
        json!({
            "conversationType": "channel",
            "id": "19:conversation@thread.tacv2;messageid=THREAD_ROOT",
        }),
    );
    set(&mut raw, "from", json!({ "id": "USER", "name": "Ada" }));
    set(&mut raw, "replyToId", json!("approval-card"));
    let (_, runtime) = fire_post(&channel, &raw).await;
    let delivery = &runtime.sends()[0].1["payload"];
    let payload = ChannelDelivery {
        input_responses: serde_json::from_value(delivery["inputResponses"].clone()).unwrap(),
        state: serde_json::from_value(delivery["state"].clone()).unwrap(),
        ..Default::default()
    };
    merge_teams_approval_state(&payload, &harness.channel.state);
    assert_eq!(
        serde_json::to_value(&harness.state().pending_approval_cards).unwrap()["approval_1"],
        json!({ "activityId": "approval-card", "prompt": "Approve deployment?" })
    );

    (events.approval_settled.clone().unwrap())(
        event(json!({
            "outcome": "cancelled",
            "requestId": "approval_1",
            "responderPrincipalId": "teams:TENANT:USER",
            "sequence": 1,
            "stepIndex": 1,
            "turnId": "turn-1",
        })),
        harness.channel.clone(),
        harness.session.clone(),
    )
    .await
    .unwrap();

    let update = requests(&server)
        .await
        .into_iter()
        .find(|(method, path, _)| {
            method == "PUT"
                && path.ends_with(
                    "/v3/conversations/19%3Aconversation%40thread.tacv2/activities/approval-card",
                )
        })
        .expect("Expected the approval card update request.");
    let body = update.2;
    assert_eq!(body["type"], "message");
    for absent in [
        "channelData",
        "conversation",
        "from",
        "recipient",
        "replyToId",
        "text",
    ] {
        assert!(body.get(absent).is_none(), "{absent} in {body}");
    }
}

#[path = "teams_pending_authorization_tests.rs"]
mod teams_pending_authorization_tests;

#[path = "inactive_prompt_tests.rs"]
mod inactive_prompt_tests;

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
