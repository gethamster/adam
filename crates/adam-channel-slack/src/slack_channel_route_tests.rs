//! Transliteration of eve's `slackChannel.test.ts` inbound pipelines:
//! `slackChannel()`, `slackChannel() inbound mention pipeline`, `slackChannel() onMessage`,
//! `slackChannel() inbound direct message pipeline`, `slackChannel() generic Events API pipeline`,
//! `slackChannel() webhookVerifier credentials path` and `slackChannel().receive`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_protocol::{ChannelAudience, JsonValue, SessionAuthContext, TurnPolicy, UserContent};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::api::{SlackBotToken, SlackBotTokenContext};
use crate::slack_channel::{
    SlackChannel, SlackChannelConfig, SlackChannelCredentials, SlackChannelState,
    SlackEventSendOptions, SlackInboundMessageContext, SlackMentionOutcome, SlackReceiveTarget,
    SlackSessionTarget, slack_channel,
};
use crate::testing::{
    FiredPost, SIGNING_SECRET, fire_post, fire_post_with, fixed_clock, signed_event_request,
    signed_request_with, test_transport, with_state,
};
use crate::verify::SlackWebhookVerifierOutcome;

// ---------------------------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------------------------

/// A mock Slack that answers every Web API method the inbound pipeline touches, mirroring eve's
/// blanket `fetch` stub (`{ ok: true, ts }`, with a public `conversations.info`).
async fn slack_server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.info"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "channel": { "is_private": false } })),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "ts": "1700000001.000001" })),
        )
        .mount(&server)
        .await;
    server
}

fn credentials() -> SlackChannelCredentials {
    SlackChannelCredentials {
        bot_token: Some(SlackBotToken::from("xoxb-test")),
        signing_secret: Some(SIGNING_SECRET.into()),
        webhook_verifier: None,
    }
}

fn config(server: &MockServer) -> SlackChannelConfig {
    SlackChannelConfig {
        credentials: credentials(),
        transport: test_transport(server),
        clock: fixed_clock(),
        ..Default::default()
    }
}

static MENTION_COUNTER: AtomicUsize = AtomicUsize::new(0);

#[path = "slack_mention_upstream_route_tests.rs"]
mod slack_mention_upstream_route_tests;

#[path = "slack_message_subtypes_tests.rs"]
mod slack_message_subtypes_tests;

#[path = "raw_typed_answer_route_tests.rs"]
mod raw_typed_answer_route_tests;

#[derive(Default)]
struct MentionOverrides {
    channel: Option<&'static str>,
    thread_ts: Option<&'static str>,
    ts: Option<String>,
    text: Option<&'static str>,
    team_id: Option<&'static str>,
    user: Option<&'static str>,
}

/// `buildMentionBody(overrides)`.
fn mention_body(overrides: MentionOverrides) -> (String, String, String) {
    let counter = MENTION_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
    let channel = overrides.channel.unwrap_or("C01").to_string();
    let ts = overrides
        .ts
        .unwrap_or_else(|| format!("1700000000.{counter:06}"));
    let mut event = json!({
        "type": "app_mention",
        "user": overrides.user.unwrap_or("U01"),
        "text": overrides.text.unwrap_or("hello"),
        "channel": channel,
        "ts": ts,
        "event_ts": ts,
    });
    if let Some(thread_ts) = overrides.thread_ts {
        event["thread_ts"] = json!(thread_ts);
    }
    let body = json!({
        "type": "event_callback",
        "team_id": overrides.team_id.unwrap_or("T01"),
        "event_id": format!("Ev{counter}"),
        "event": event,
    })
    .to_string();
    (body, channel, ts)
}

#[derive(Default)]
struct DirectMessageOverrides {
    channel: Option<&'static str>,
    text: Option<&'static str>,
    bot_id: Option<&'static str>,
    subtype: Option<&'static str>,
    channel_type: Option<&'static str>,
}

/// `buildDirectMessageBody(overrides)`.
fn direct_message_body(overrides: DirectMessageOverrides) -> (String, String, String) {
    let counter = MENTION_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
    let channel = overrides.channel.unwrap_or("D01").to_string();
    let ts = format!("1700000000.{counter:06}");
    let mut event = json!({
        "type": "message",
        "channel_type": overrides.channel_type.unwrap_or("im"),
        "user": "U01",
        "text": overrides.text.unwrap_or("hello"),
        "channel": channel,
        "ts": ts,
        "event_ts": ts,
    });
    if let Some(bot_id) = overrides.bot_id {
        event["bot_id"] = json!(bot_id);
    }
    if let Some(subtype) = overrides.subtype {
        event["subtype"] = json!(subtype);
    }
    let body = json!({
        "type": "event_callback",
        "team_id": "T01",
        "event_id": format!("Ev{counter}"),
        "event": event,
    })
    .to_string();
    (body, channel, ts)
}

/// `buildEventBody(event, overrides)`.
fn event_body(event: JsonValue, authorizations: Option<JsonValue>, team_id: &str) -> String {
    let counter = MENTION_COUNTER.fetch_add(1, Ordering::SeqCst) + 1;
    let mut envelope = json!({
        "api_app_id": "A01",
        "event": event,
        "event_id": format!("Ev{counter}"),
        "event_time": 1_700_000_000,
        "team_id": team_id,
        "type": "event_callback",
    });
    if let Some(authorizations) = authorizations {
        envelope["authorizations"] = authorizations;
    }
    envelope.to_string()
}

fn on_mention<F, Fut>(handler: F) -> crate::slack_channel::SlackMessageHandler
where
    F: Fn(SlackInboundMessageContext, crate::inbound::SlackMessage) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<
            Output = Result<crate::slack_channel::SlackMentionResult, crate::BoxError>,
        > + Send
        + 'static,
{
    Arc::new(move |ctx, message| Box::pin(handler(ctx, message)))
}

fn sent_messages(fired: &FiredPost) -> Vec<(String, UserContent)> {
    fired
        .runtime
        .dispatch_calls
        .lock()
        .iter()
        .filter_map(|(token, command)| match command {
            adam_protocol::SessionCommand::Send(send) => Some((
                token.clone(),
                send.payload
                    .message
                    .clone()
                    .unwrap_or(UserContent::Text(String::new())),
            )),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn signed_messages_propagate_only_their_own_action_token_into_default_auth() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    for kind in ["app_mention", "message"] {
        for (field, expected) in [
            (
                json!({"action_token":" top-action-capability "}),
                Some("top-action-capability"),
            ),
            (
                json!({"assistant_thread":{"action_token":"nested-action-capability"}}),
                Some("nested-action-capability"),
            ),
            (json!({}), None),
            (json!({"action_token":" \t"}), None),
        ] {
            let mut event = json!({"type":kind,"channel_type":"im","channel":"C01","user":"U01","ts":"1700000000.000001","text":"hello"});
            event
                .as_object_mut()
                .unwrap()
                .extend(field.as_object().unwrap().clone());
            let body = event_body(
                event,
                Some(json!([{"is_bot":true,"team_id":"T_INSTALLATION","user_id":"U_BOT"}])),
                "T_AUTHOR",
            );
            let fired = fire_post(&channel, signed_event_request(&body)).await;
            assert_eq!(fired.response.status, http::StatusCode::OK);
            let created = fired.runtime.create_calls.lock();
            assert_eq!(created.len(), 1);
            let input = &created[0];
            let auth = input.auth.as_ref().unwrap();
            assert_eq!(auth.authenticator, "slack-webhook");
            assert_eq!(auth.issuer.as_deref(), Some("slack:T_INSTALLATION"));
            assert_eq!(auth.principal_id, "slack:T_INSTALLATION:U01");
            assert_eq!(
                auth.attributes.get("action_token"),
                expected
                    .map(|token| adam_protocol::AuthAttributeValue::One(token.into()))
                    .as_ref()
            );
            let state = SlackChannelState::from_json_object(input.adapter.state.as_ref().unwrap());
            assert_eq!(
                state.installation_team_id.as_deref(),
                Some("T_INSTALLATION")
            );
            assert_eq!(state.team_id.as_deref(), Some("T_AUTHOR"));
            assert_eq!(
                state.slack_users_by_principal,
                std::collections::BTreeMap::from([(
                    "slack:T_INSTALLATION:U01".into(),
                    "U01".into()
                )])
            );
            assert_eq!(
                input.input.state.as_ref().unwrap()["slackUsersByPrincipal"],
                json!({"slack:T_INSTALLATION:U01":"U01"})
            );
            if let Some(token) = expected {
                let model_input = (
                    &input.input.message,
                    &input.input.context,
                    &input.input.client_context,
                    &input.input.input_text,
                    &input.input.state,
                    &input.input.output_schema,
                );
                assert!(!serde_json::to_string(&model_input).unwrap().contains(token));
                assert!(
                    !serde_json::to_string(&input.adapter.state)
                        .unwrap()
                        .contains(token)
                );
            }
        }
    }
    for request in server.received_requests().await.unwrap() {
        let body = String::from_utf8_lossy(&request.body);
        assert!(!body.contains("action-capability"));
    }
}

#[tokio::test]
async fn rejects_a_tampered_action_token_before_default_auth_or_reply_effects() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(Default::default());
    let request = signed_event_request(&body);
    let mut changed: JsonValue = serde_json::from_str(&body).unwrap();
    changed["event"]["action_token"] = json!("forged-action-capability");
    let fired = fire_post(
        &channel,
        request.with_body(serde_json::to_vec(&changed).unwrap()),
    )
    .await;
    assert_eq!(fired.response.status, http::StatusCode::UNAUTHORIZED);
    assert!(fired.runtime.create_calls.lock().is_empty());
    assert!(fired.runtime.dispatch_calls.lock().is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------------------------
// describe("slackChannel()")
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn preserves_the_configured_turn_policy() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        turn_policy: Some(TurnPolicy::Queue),
        ..config(&server)
    });
    assert_eq!(channel.turn_policy, Some(TurnPolicy::Queue));
}

#[tokio::test]
async fn classifies_from_durable_state_through_the_audience_hook() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let adapter = with_state(&channel, json!({ "audience": "private" }));
    let audience = adapter
        .instrumentation()
        .audience
        .expect("slack declares an audience projector");
    let classified = audience(&adam_channel::audience::AudienceContext {
        state: adapter.state.clone(),
        auth: None,
        caller: adam_protocol::AudienceCaller::Anonymous,
        channel: adam_protocol::ConversationChannel {
            kind: adam_protocol::InstrumentationChannelKind::normalize(Some("channel:slack")),
            name: None,
        },
        mode: adam_protocol::RunMode::Conversation,
        environment: adam_protocol::ConversationEnvironment::Production,
    })
    .unwrap();
    assert_eq!(classified, ChannelAudience::Private);
}

#[tokio::test]
async fn mounts_the_default_slack_webhook_route() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let routes: Vec<String> = channel
        .routes
        .iter()
        .map(|route| format!("{} {}", route.method().as_str(), route.path()))
        .collect();
    assert_eq!(routes, vec!["POST /eve/v1/slack".to_string()]);
    assert_eq!(channel.adapter.kind, "slack");
}

#[tokio::test]
async fn mounts_a_configured_route_override() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        route: Some("/hooks/slack".to_string()),
        ..config(&server)
    });
    assert_eq!(channel.routes[0].path(), "/hooks/slack");
}

// ---------------------------------------------------------------------------------------------
// describe("slackChannel() inbound mention pipeline")
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn answers_slacks_url_verification_challenge() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let body = json!({ "type": "url_verification", "challenge": "abc123" }).to_string();
    let fired = fire_post(&channel, signed_event_request(&body)).await;
    assert_eq!(fired.response.status, http::StatusCode::OK);
    let text = fired.response.collect_body().await.unwrap();
    assert_eq!(String::from_utf8(text.to_vec()).unwrap(), "abc123");
}

#[tokio::test]
async fn dispatches_when_on_app_mention_returns_an_auth_result() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome {
                auth: Some(SessionAuthContext {
                    attributes: [(
                        "role".to_string(),
                        adam_protocol::AuthAttributeValue::One("admin".to_string()),
                    )]
                    .into_iter()
                    .collect(),
                    authenticator: "test".to_string(),
                    issuer: None,
                    principal_id: "U999".to_string(),
                    principal_type: "user".to_string(),
                    subject: None,
                }),
                ..Default::default()
            }))
        })),
        ..config(&server)
    });

    let (body, _, _) = mention_body(MentionOverrides::default());
    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let created = fired.runtime.create_calls.lock();
    assert_eq!(created.len(), 1);
    let auth = created[0].auth.as_ref().expect("auth");
    assert_eq!(auth.authenticator, "test");
    assert_eq!(auth.principal_id, "U999");
    assert_eq!(auth.principal_type, "user");
}

#[tokio::test]
async fn uses_the_app_installation_workspace_for_mention_credentials() {
    let server = slack_server().await;
    let observed: Arc<Mutex<Vec<SlackBotTokenContext>>> = Arc::new(Mutex::new(Vec::new()));
    let bot_token = {
        let observed = observed.clone();
        SlackBotToken::provider(move |context| {
            observed.lock().push(context);
            Ok("xoxb-test".to_string())
        })
    };
    let actor_team: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(bot_token),
            ..credentials()
        },
        on_app_mention: Some({
            let actor_team = actor_team.clone();
            on_mention(move |ctx, _message| {
                let actor_team = actor_team.clone();
                async move {
                    *actor_team.lock() = ctx.slack.team_id().map(str::to_string);
                    Ok(Some(SlackMentionOutcome::default()))
                }
            })
        }),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "channel": "C01",
            "event_ts": "1700000000.000001",
            "text": "hello",
            "ts": "1700000000.000001",
            "type": "app_mention",
            "user": "U01",
        }),
        Some(json!([{ "is_bot": true, "team_id": "T_INSTALLATION", "user_id": "U_BOT" }])),
        "T_ACTOR",
    );

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(actor_team.lock().as_deref(), Some("T_ACTOR"));
    assert!(
        observed
            .lock()
            .iter()
            .any(|context| context.team_id.as_deref() == Some("T_INSTALLATION")),
        "token provider should see the installation workspace"
    );
    let states = fired.runtime.created_slack_states();
    assert_eq!(states.len(), 1);
    assert_eq!(
        states[0].installation_team_id.as_deref(),
        Some("T_INSTALLATION")
    );
    assert_eq!(states[0].team_id.as_deref(), Some("T_ACTOR"));
}

#[tokio::test]
async fn exposes_private_conversation_detection_to_message_handlers() {
    let server = slack_server().await;
    let is_private: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some({
            let is_private = is_private.clone();
            on_mention(move |ctx, _message| {
                let is_private = is_private.clone();
                async move {
                    *is_private.lock() = Some(ctx.is_dm_or_private_channel().await);
                    Ok(None)
                }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides {
        channel: Some("C_PUBLIC"),
        ..Default::default()
    });

    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*is_private.lock(), Some(false));
    let requests = server.received_requests().await.unwrap();
    let info: Vec<_> = requests
        .iter()
        .filter(|request| request.url.path() == "/api/conversations.info")
        .collect();
    assert_eq!(info.len(), 1);
    assert_eq!(
        crate::api_encoding::decode_slack_api_body(
            std::str::from_utf8(&info[0].body).unwrap(),
            Some("application/x-www-form-urlencoded"),
        ),
        json!({ "channel": "C_PUBLIC" })
    );
}

#[tokio::test]
async fn binds_on_app_mention_to_flat_session_operations() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|ctx, _message| async move {
            let _ = ctx.operations.clear().await;
            Ok(Some(SlackMentionOutcome::default()))
        })),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides {
        channel: Some("C_BOUND"),
        thread_ts: Some("1700000000.000300"),
        ..Default::default()
    });

    let fired = fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C_BOUND:1700000000.000300"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    assert!(
        dispatched.iter().any(
            |(token, command)| token == "slack:C_BOUND:1700000000.000300"
                && matches!(command, adam_protocol::SessionCommand::Clear)
        ),
        "clear should target the bound thread, got {dispatched:?}"
    );
}

#[tokio::test]
async fn sends_from_the_flat_message_context_with_slack_derived_auth() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|ctx, _message| async move {
            ctx.operations
                .set_state_field("triggeringUserId", json!("U_FORGED"));
            ctx.operations.set_state_field(
                "slackUsersByPrincipal",
                json!({"other:principal":"U_FORGED", "slack:T01:U01":"U_FORGED"}),
            );
            ctx.operations
                .send("Imperative follow-up", Default::default())
                .await?;
            Ok(None)
        })),
        ..config(&server)
    });
    let (body, _, ts) = mention_body(MentionOverrides {
        channel: Some("C_BOUND"),
        thread_ts: Some("1700000000.000300"),
        ..Default::default()
    });

    let mut body: JsonValue = serde_json::from_str(&body).unwrap();
    body["event"]["action_token"] = json!("imperative-action-capability");
    let fired = fire_post(&channel, signed_event_request(&body.to_string())).await;

    let created = fired.runtime.create_calls.lock();
    assert_eq!(created.len(), 1);
    let input = &created[0];
    assert_eq!(
        input.continuation_token.as_deref(),
        Some("slack:C_BOUND:1700000000.000300")
    );
    assert_eq!(
        input.input.message,
        Some(UserContent::text("Imperative follow-up"))
    );
    let auth = input.auth.as_ref().expect("slack-derived auth");
    assert_eq!(
        auth.attributes["action_token"],
        adam_protocol::AuthAttributeValue::One("imperative-action-capability".into())
    );
    assert_eq!(auth.authenticator, "slack-webhook");
    assert_eq!(auth.principal_id, "slack:T01:U01");
    let state =
        SlackChannelState::from_json_object(input.adapter.state.as_ref().expect("adapter state"));
    assert_eq!(state.channel_id.as_deref(), Some("C_BOUND"));
    assert_eq!(state.installation_team_id, None);
    assert_eq!(state.team_id.as_deref(), Some("T01"));
    assert_eq!(state.thread_ts.as_deref(), Some("1700000000.000300"));
    assert_eq!(state.triggering_message_ts.as_deref(), Some(ts.as_str()));
    assert_eq!(state.triggering_user_id.as_deref(), Some("U01"));
    assert_eq!(
        state.slack_users_by_principal,
        std::collections::BTreeMap::from([("slack:T01:U01".into(), "U01".into())])
    );
    assert_eq!(
        input.input.state.as_ref().unwrap()["slackUsersByPrincipal"],
        json!({"slack:T01:U01":"U01"})
    );
}

#[tokio::test]
async fn lets_on_app_mention_cancel_the_active_turn_before_dispatching_its_replacement() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|ctx, _message| async move {
            let _ = ctx
                .operations
                .cancel(Some("turn_observed".to_string()))
                .await;
            Ok(Some(SlackMentionOutcome::default()))
        })),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides {
        channel: Some("C_STEER"),
        thread_ts: Some("1700000000.000100"),
        ..Default::default()
    });

    let fired = fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C_STEER:1700000000.000100"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    assert!(
        dispatched.iter().any(|(token, command)| {
            token == "slack:C_STEER:1700000000.000100"
                && matches!(
                    command,
                    adam_protocol::SessionCommand::Cancel(cancel)
                        if cancel.turn_id.as_deref() == Some("turn_observed")
                )
        }),
        "cancel should target the bound thread, got {dispatched:?}"
    );
}

#[tokio::test]
async fn lets_on_app_mention_reset_the_thread_session_before_starting_a_fresh_replacement() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|ctx, _message| async move {
            let _ = ctx.operations.end(Some("stale".to_string())).await;
            Ok(Some(SlackMentionOutcome::default()))
        })),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides {
        channel: Some("C_RESET"),
        thread_ts: Some("1700000000.000200"),
        ..Default::default()
    });

    let fired = fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C_RESET:1700000000.000200"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    assert!(
        dispatched.iter().any(
            |(token, command)| token == "slack:C_RESET:1700000000.000200"
                && matches!(
                    command,
                    adam_protocol::SessionCommand::Reset(reset)
                        if reset.reason.as_deref() == Some("stale")
                )
        ),
        "reset should target the bound thread, got {dispatched:?}"
    );
}

#[tokio::test]
async fn drops_slack_http_timeout_retries_without_dispatching() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(MentionOverrides::default());
    let request = signed_event_request(&body)
        .with_header("x-slack-retry-num", "1")
        .with_header("x-slack-retry-reason", "http_timeout");

    let fired = fire_post(&channel, request).await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn processes_the_original_slack_delivery_when_retry_num_is_zero() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(MentionOverrides::default());
    let request = signed_event_request(&body)
        .with_header("x-slack-retry-num", "0")
        .with_header("x-slack-retry-reason", "http_timeout");

    let fired = fire_post(&channel, request).await;

    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

#[tokio::test]
async fn processes_slack_retries_for_non_timeout_reasons() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(MentionOverrides::default());
    let request = signed_event_request(&body)
        .with_header("x-slack-retry-num", "2")
        .with_header("x-slack-retry-reason", "too_many_retries");

    let fired = fire_post(&channel, request).await;

    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

#[tokio::test]
async fn drops_a_redelivery_of_an_already_handled_event_id() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(MentionOverrides::default());

    let first = fire_post(&channel, signed_event_request(&body)).await;
    let second = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(first.runtime.create_calls.lock().len(), 1);
    assert!(second.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn does_not_dispatch_when_on_app_mention_resolves_to_null() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|_ctx, _message| async { Ok(None) })),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn default_on_app_mention_posts_a_thinking_typing_indicator() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(MentionOverrides {
        thread_ts: Some("1700000000.000900"),
        ..Default::default()
    });

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let requests = server.received_requests().await.unwrap();
    let status = requests
        .iter()
        .find(|request| request.url.path() == "/api/assistant.threads.setStatus")
        .expect("default mention handler should set a typing status");
    assert_eq!(
        crate::api_encoding::decode_slack_api_body(
            std::str::from_utf8(&status.body).unwrap(),
            Some("application/x-www-form-urlencoded"),
        )["status"],
        json!("Thinking...")
    );
    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

#[tokio::test]
async fn returns_200_ok_without_dispatching_for_non_app_mention_events() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let body = event_body(
        json!({ "type": "team_join", "user": { "id": "U9" } }),
        None,
        "T01",
    );

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn rejects_requests_with_a_bad_signature() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(MentionOverrides::default());
    let request = signed_request_with(
        &body,
        "application/json",
        crate::testing::FIXED_NOW_SECONDS,
        "totally-wrong-secret",
    );

    let fired = fire_post(&channel, request).await;

    assert_eq!(fired.response.status, http::StatusCode::UNAUTHORIZED);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

/// adam-only: a resolver-backed signing secret is read on every request, so rotating it takes
/// effect without rebuilding the channel, and a resolver failure answers 401.
#[tokio::test]
async fn resolves_a_lazy_signing_secret_on_every_request() {
    let server = slack_server().await;
    let current: Arc<Mutex<Result<String, String>>> =
        Arc::new(Mutex::new(Ok("first-secret".to_string())));
    let source = current.clone();
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            signing_secret: Some(crate::verify::SlackSigningSecret::provider(move || {
                let value = source.lock().clone();
                async move { value.map_err(Into::into) }
            })),
            ..credentials()
        },
        ..config(&server)
    });
    let challenge = json!({ "type": "url_verification", "challenge": "abc123" }).to_string();
    let signed = |secret: &str| {
        signed_request_with(
            &challenge,
            "application/json",
            crate::testing::FIXED_NOW_SECONDS,
            secret,
        )
    };

    let fired = fire_post(&channel, signed("first-secret")).await;
    assert_eq!(fired.response.status, http::StatusCode::OK);

    *current.lock() = Ok("rotated-secret".to_string());
    let fired = fire_post(&channel, signed("first-secret")).await;
    assert_eq!(fired.response.status, http::StatusCode::UNAUTHORIZED);
    let fired = fire_post(&channel, signed("rotated-secret")).await;
    assert_eq!(fired.response.status, http::StatusCode::OK);

    *current.lock() = Err("vault unavailable".to_string());
    let fired = fire_post(&channel, signed("rotated-secret")).await;
    assert_eq!(fired.response.status, http::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn logs_and_drops_the_mention_when_on_app_mention_throws() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|_ctx, _message| async {
            Err("handler exploded".into())
        })),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn uses_the_run_title_returned_by_on_app_mention_for_a_public_channel() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome {
                title: Some("Authored title".to_string()),
                ..Default::default()
            }))
        })),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides {
        channel: Some("C_PUBLIC"),
        ..Default::default()
    });

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(
        fired.runtime.create_calls.lock()[0].title.as_deref(),
        Some("Authored title")
    );
}

#[tokio::test]
async fn keeps_slack_attribution_in_the_message_and_authored_context_separate() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome {
                context: vec!["extra context".to_string()],
                ..Default::default()
            }))
        })),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let created = fired.runtime.create_calls.lock();
    assert_eq!(
        created[0].input.context.as_deref(),
        Some(["extra context".to_string()].as_slice())
    );
    let UserContent::Text(message) = created[0].input.message.clone().unwrap() else {
        panic!("expected a text message");
    };
    assert!(message.starts_with("<slack_message>"), "{message}");
    assert!(message.contains("sender_id: U01"), "{message}");
    assert!(!message.contains("extra context"), "{message}");
}

// ---------------------------------------------------------------------------------------------
// describe("slackChannel() inbound direct message pipeline")
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn dispatches_when_on_direct_message_returns_an_auth_result() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome::default()))
        })),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

#[tokio::test]
async fn uses_an_opaque_run_title_for_direct_messages() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome {
                title: Some("Should be ignored".to_string()),
                ..Default::default()
            }))
        })),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(
        fired.runtime.create_calls.lock()[0].title.as_deref(),
        Some(crate::slack_channel::PRIVATE_SLACK_RUN_TITLE)
    );
    assert_eq!(
        fired.runtime.created_slack_states()[0].audience,
        Some(ChannelAudience::Private)
    );
}

#[tokio::test]
async fn does_not_dispatch_when_on_direct_message_resolves_to_null() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some(on_mention(|_ctx, _message| async { Ok(None) })),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn ignores_message_events_that_are_not_im() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome::default()))
        })),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides {
        channel_type: Some("channel"),
        ..Default::default()
    });

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn filters_bot_authored_dms_so_the_bots_own_replies_do_not_retrigger() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome::default()))
        })),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides {
        bot_id: Some("B01"),
        ..Default::default()
    });

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn filters_subtype_messages() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some(on_mention(|_ctx, _message| async {
            Ok(Some(SlackMentionOutcome::default()))
        })),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides {
        subtype: Some("message_changed"),
        ..Default::default()
    });

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn default_on_direct_message_posts_a_thinking_typing_indicator_and_dispatches() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = direct_message_body(DirectMessageOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .any(|request| request.url.path() == "/api/assistant.threads.setStatus"),
        "the DM default should set a typing status"
    );
    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

// ---------------------------------------------------------------------------------------------
// describe("slackChannel() onMessage")
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn exposes_mention_and_subscription_helpers() {
    let server = slack_server().await;
    let observed: Arc<Mutex<Vec<(bool, bool)>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_message: Some({
            let observed = observed.clone();
            on_mention(move |ctx, _message| {
                let observed = observed.clone();
                async move {
                    let subscribed = ctx.is_subscribed().await.unwrap_or(false);
                    observed.lock().push((ctx.is_bot_mentioned(), subscribed));
                    Ok(None)
                }
            })
        }),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "channel": "C_SUB",
            "channel_type": "channel",
            "event_ts": "1700000000.000700",
            "text": "plain channel chatter",
            "thread_ts": "1700000000.000700",
            "ts": "1700000000.000700",
            "type": "message",
            "user": "U01",
        }),
        Some(json!([{ "is_bot": true, "team_id": "T01", "user_id": "U_BOT" }])),
        "T01",
    );

    fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C_SUB:1700000000.000700"],
    )
    .await;

    assert_eq!(*observed.lock(), vec![(false, true)]);
}

#[tokio::test]
async fn gives_specialized_message_hooks_precedence() {
    let server = slack_server().await;
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_message: Some({
            let calls = calls.clone();
            on_mention(move |_ctx, _message| {
                let calls = calls.clone();
                async move {
                    calls.lock().push("on_message");
                    Ok(None)
                }
            })
        }),
        on_app_mention: Some({
            let calls = calls.clone();
            on_mention(move |_ctx, _message| {
                let calls = calls.clone();
                async move {
                    calls.lock().push("on_app_mention");
                    Ok(None)
                }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*calls.lock(), vec!["on_app_mention"]);
}

#[tokio::test]
async fn passes_messages_from_other_bots_to_on_message() {
    let server = slack_server().await;
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_message: Some({
            let seen = seen.clone();
            on_mention(move |_ctx, message| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(message.text.clone());
                    Ok(None)
                }
            })
        }),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "bot_id": "B_OTHER",
            "channel": "C_BOTS",
            "channel_type": "channel",
            "event_ts": "1700000000.000800",
            "text": "from another bot",
            "ts": "1700000000.000800",
            "type": "message",
        }),
        Some(json!([{ "is_bot": true, "team_id": "T01", "user_id": "U_BOT" }])),
        "T01",
    );

    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*seen.lock(), vec!["from another bot".to_string()]);
}

// ---------------------------------------------------------------------------------------------
// describe("slackChannel() generic Events API pipeline")
// ---------------------------------------------------------------------------------------------

fn on_event<F, Fut>(handler: F) -> crate::slack_channel::SlackEventFallbackHandler
where
    F: Fn(crate::slack_channel::SlackInboundEventContext, crate::slack_channel::SlackEvent) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: std::future::Future<Output = Result<(), crate::BoxError>> + Send + 'static,
{
    Arc::new(move |ctx, event| Box::pin(handler(ctx, event)))
}

#[tokio::test]
async fn passes_arbitrary_events_api_payloads_with_workspace_api_access() {
    let server = slack_server().await;
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some({
            let seen = seen.clone();
            on_event(move |ctx, event| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(
                        event
                            .get("type")
                            .and_then(JsonValue::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    );
                    ctx.slack
                        .request("users.info", json!({ "user": "U9" }))
                        .await?;
                    Ok(())
                }
            })
        }),
        ..config(&server)
    });
    let body = event_body(json!({ "type": "team_join", "user": "U9" }), None, "T01");

    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*seen.lock(), vec!["team_join".to_string()]);
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .any(|request| request.url.path() == "/api/users.info")
    );
}

#[tokio::test]
async fn can_start_multiple_turns_through_ctx_send() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            for index in 0..2 {
                ctx.send(
                    format!("turn {index}"),
                    SlackEventSendOptions {
                        history: Some(receive_imported_history()),
                        context: None,
                        idempotency_key: None,
                        task_delivery_policy: None,
                        auth: None,
                        target: SlackReceiveTarget {
                            channel_id: "C_MULTI".to_string(),
                            thread_ts: Some(format!("1700000000.00{index:04}")),
                            ..Default::default()
                        },
                        title: None,
                    },
                )
                .await?;
            }
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(json!({ "type": "team_join", "user": "U9" }), None, "T01");

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let created = fired.runtime.create_calls.lock();
    assert_eq!(created.len(), 2);
    assert_eq!(
        created
            .iter()
            .map(|input| input.continuation_token.clone().unwrap_or_default())
            .collect::<Vec<_>>(),
        vec![
            "slack:C_MULTI:1700000000.000000".to_string(),
            "slack:C_MULTI:1700000000.000001".to_string(),
        ]
    );
}

#[tokio::test]
async fn keeps_detached_send_calls_alive_through_the_handler_wait_until() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            let detached = ctx.clone();
            ctx.wait_until(async move {
                let _ = detached
                    .send(
                        "detached",
                        SlackEventSendOptions {
                            history: Some(receive_imported_history()),
                            context: None,
                            idempotency_key: None,
                            task_delivery_policy: None,
                            auth: None,
                            target: SlackReceiveTarget {
                                channel_id: "C_DETACHED".to_string(),
                                thread_ts: Some("1700000000.000001".to_string()),
                                ..Default::default()
                            },
                            title: None,
                        },
                    )
                    .await;
            });
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(json!({ "type": "team_join", "user": "U9" }), None, "T01");

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

#[tokio::test]
async fn uses_on_event_instead_of_the_mention_default_when_no_on_app_mention_is_authored() {
    let server = slack_server().await;
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some({
            let seen = seen.clone();
            on_event(move |_ctx, event| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(
                        event
                            .get("type")
                            .and_then(JsonValue::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    );
                    Ok(())
                }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*seen.lock(), vec!["app_mention".to_string()]);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn gives_an_authored_on_app_mention_precedence_over_on_event() {
    let server = slack_server().await;
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some({
            let calls = calls.clone();
            on_mention(move |_ctx, _message| {
                let calls = calls.clone();
                async move {
                    calls.lock().push("on_app_mention");
                    Ok(None)
                }
            })
        }),
        on_event: Some({
            let calls = calls.clone();
            on_event(move |_ctx, _event| {
                let calls = calls.clone();
                async move {
                    calls.lock().push("on_event");
                    Ok(())
                }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*calls.lock(), vec!["on_app_mention"]);
}

#[tokio::test]
async fn deduplicates_generic_events_by_event_id() {
    let server = slack_server().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some({
            let calls = calls.clone();
            on_event(move |_ctx, _event| {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
        }),
        ..config(&server)
    });
    let body = event_body(json!({ "type": "team_join", "user": "U9" }), None, "T01");

    fire_post(&channel, signed_event_request(&body)).await;
    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn acks_and_logs_handler_failures_without_starting_a_turn() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|_ctx, _event| async { Err("boom".into()) })),
        ..config(&server)
    });
    let body = event_body(json!({ "type": "team_join", "user": "U9" }), None, "T01");

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn targets_session_operations_from_generic_slack_events() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            let target = SlackSessionTarget {
                channel_id: "C_OPS".to_string(),
                thread_ts: "1700000000.000123".to_string(),
            };
            let _ = ctx.cancel(&target, Some("turn_1".to_string())).await;
            let _ = ctx.compact(&target).await;
            let _ = ctx.clear(&target).await;
            let _ = ctx.reset(&target, Some("stale".to_string())).await;
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(json!({ "type": "team_join", "user": "U9" }), None, "T01");

    let fired = fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C_OPS:1700000000.000123"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    let kinds: Vec<&'static str> = dispatched
        .iter()
        .map(|(_, command)| match command {
            adam_protocol::SessionCommand::Send(_) => "send",
            adam_protocol::SessionCommand::Cancel(_) => "cancel",
            adam_protocol::SessionCommand::Compact => "compact",
            adam_protocol::SessionCommand::Clear => "clear",
            adam_protocol::SessionCommand::Reset(_) => "reset",
        })
        .collect();
    assert_eq!(kinds, vec!["cancel", "compact", "clear", "reset"]);
    assert!(
        dispatched
            .iter()
            .all(|(token, _)| token == "slack:C_OPS:1700000000.000123")
    );
}

// ---------------------------------------------------------------------------------------------
// describe("slackChannel() webhookVerifier credentials path")
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn uses_webhook_verifier_instead_of_hmac_when_supplied() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("xoxb-test")),
            signing_secret: None,
            webhook_verifier: Some(Arc::new(|_request, _body| {
                Box::pin(async { Ok(SlackWebhookVerifierOutcome::Accept) })
            })),
        },
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());
    // Signed with the wrong secret on purpose: the verifier wins.
    let request = signed_request_with(
        &body,
        "application/json",
        crate::testing::FIXED_NOW_SECONDS,
        "totally-wrong-secret",
    );

    let fired = fire_post(&channel, request).await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

#[tokio::test]
async fn rejects_with_401_when_webhook_verifier_throws() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("xoxb-test")),
            signing_secret: None,
            webhook_verifier: Some(Arc::new(|_request, _body| {
                Box::pin(async { Err("not authorized".into()) })
            })),
        },
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.response.status, http::StatusCode::UNAUTHORIZED);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

// ---------------------------------------------------------------------------------------------
// describe("slackChannel().receive")
// ---------------------------------------------------------------------------------------------

async fn receive(
    channel: &SlackChannel,
    target: JsonValue,
    message: &str,
) -> (
    Arc<crate::testing::FakeRuntime>,
    Result<(), crate::BoxError>,
) {
    receive_with_key(channel, target, message, None).await
}

async fn receive_with_key(
    channel: &SlackChannel,
    target: JsonValue,
    message: &str,
    idempotency_key: Option<&str>,
) -> (
    Arc<crate::testing::FakeRuntime>,
    Result<(), crate::BoxError>,
) {
    receive_with_schema(channel, target, message, idempotency_key, None).await
}

async fn receive_with_schema(
    channel: &SlackChannel,
    target: JsonValue,
    message: &str,
    idempotency_key: Option<&str>,
    output_schema: Option<adam_protocol::JsonObject>,
) -> (
    Arc<crate::testing::FakeRuntime>,
    Result<(), crate::BoxError>,
) {
    let runtime = Arc::new(crate::testing::FakeRuntime::default());
    let operations = adam_channel::channel_operations::create_channel_operations(
        adam_channel::channel_address::ChannelAddressInput {
            task_delivery_policy: None,
            adapter: channel.adapter.clone(),
            channel_name: "slack".to_string(),
            metadata: None,
            runtime: runtime.clone() as adam_channel::runtime::SharedRuntime,
            turn_policy: channel.turn_policy,
        },
    );
    let receive = channel.receive.clone().expect("slack declares receive()");
    let outcome = receive(
        adam_channel::compiled_channel::ReceiveInput {
            history: Some(receive_imported_history()),
            context: output_schema
                .as_ref()
                .map(|_| vec!["receiver caller context".into()]),
            title: output_schema
                .as_ref()
                .map(|_| "Receiver caller title".into()),
            output_schema,
            idempotency_key: idempotency_key.map(str::to_string),
            message: UserContent::text(message),
            target,
            auth: None,
        },
        operations,
    )
    .await
    .map(|_| ());
    (runtime, outcome)
}

#[tokio::test]
async fn sends_with_an_explicit_continuation_token_built_from_channel_id_and_thread_ts() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let (runtime, outcome) = receive(
        &channel,
        json!({ "channelId": "C_PROACTIVE", "threadTs": "1700000000.000042" }),
        "proactive",
    )
    .await;

    outcome.unwrap();
    let created = runtime.create_calls.lock();
    assert_eq!(
        created[0].continuation_token.as_deref(),
        Some("slack:C_PROACTIVE:1700000000.000042")
    );
}

#[tokio::test]
async fn persists_an_explicit_audience_on_the_proactive_send_state() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    for (audience, expected) in [
        ("public", ChannelAudience::Public),
        ("private", ChannelAudience::Private),
    ] {
        let (runtime, outcome) = receive(
            &channel,
            json!({ "channelId": "C1", "threadTs": "1.0", "audience": audience }),
            "proactive",
        )
        .await;
        outcome.unwrap();
        assert_eq!(runtime.created_slack_states()[0].audience, Some(expected));
    }
}

#[tokio::test]
async fn omits_audience_from_proactive_send_state_when_the_target_does_not_supply_one() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let (runtime, outcome) = receive(
        &channel,
        json!({ "channelId": "C1", "threadTs": "1.0" }),
        "proactive",
    )
    .await;

    outcome.unwrap();
    assert!(
        !runtime.created_states()[0].contains_key("audience"),
        "state should not carry an audience key"
    );
}

#[tokio::test]
async fn selects_and_persists_the_installation_workspace_for_proactive_sends() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let (runtime, outcome) = receive(
        &channel,
        json!({
            "channelId": "C1",
            "threadTs": "1.0",
            "installationTeamId": "T_INSTALLATION",
        }),
        "proactive",
    )
    .await;

    outcome.unwrap();
    assert_eq!(
        runtime.created_slack_states()[0]
            .installation_team_id
            .as_deref(),
        Some("T_INSTALLATION")
    );
}

#[tokio::test]
async fn gives_each_threadless_proactive_session_a_unique_temporary_continuation_token() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let (first, first_outcome) = receive(&channel, json!({ "channelId": "C_NEW" }), "one").await;
    let (second, second_outcome) = receive(&channel, json!({ "channelId": "C_NEW" }), "two").await;

    first_outcome.unwrap();
    second_outcome.unwrap();
    let first_token = first.create_calls.lock()[0]
        .continuation_token
        .clone()
        .unwrap();
    let second_token = second.create_calls.lock()[0]
        .continuation_token
        .clone()
        .unwrap();
    assert_ne!(first_token, second_token);
    assert!(first_token.starts_with("slack:C_NEW:"), "{first_token}");
    assert!(second_token.starts_with("slack:C_NEW:"), "{second_token}");
}

#[tokio::test]
async fn requires_channel_id() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let (_runtime, outcome) = receive(&channel, json!({ "threadTs": "1.0" }), "proactive").await;

    let error = outcome.unwrap_err().to_string();
    assert!(error.contains("target.channel_id"), "{error}");
}

#[tokio::test]
async fn rejects_passing_both_thread_ts_and_initial_message() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let (_runtime, outcome) = receive(
        &channel,
        json!({
            "channelId": "C1",
            "threadTs": "1.0",
            "initialMessage": { "card": { "children": [] } },
        }),
        "proactive",
    )
    .await;

    let error = outcome.unwrap_err().to_string();
    assert!(error.contains("mutually exclusive"), "{error}");
}

#[tokio::test]
async fn posts_the_initial_card_before_send_and_threads_under_its_ts() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "ts": "1700000009.000001" })),
        )
        .mount(&server)
        .await;
    let channel = slack_channel(config(&server));

    let (runtime, outcome) = receive(
        &channel,
        json!({
            "channelId": "C_CARD",
            "initialMessage": {
                "card": { "children": [{ "type": "text", "content": "Kickoff", "style": "plain" }] },
                "fallbackText": "Kickoff",
            },
        }),
        "proactive",
    )
    .await;

    outcome.unwrap();
    let created = runtime.create_calls.lock();
    assert_eq!(
        created[0].continuation_token.as_deref(),
        Some("slack:C_CARD:1700000009.000001")
    );
    let state = crate::slack_channel::SlackChannelState::from_json_object(
        created[0].adapter.state.as_ref().unwrap(),
    );
    assert_eq!(state.thread_ts.as_deref(), Some("1700000009.000001"));
}

#[tokio::test]
async fn surfaces_a_slack_post_failure_as_an_error_and_does_not_call_send() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let channel = slack_channel(SlackChannelConfig {
        transport: test_transport(&server).with_retry(
            crate::chat_adapter_slack::api::SlackRetryPolicy {
                max_attempts: 1,
                ..Default::default()
            },
        ),
        ..config(&server)
    });

    let (runtime, outcome) = receive(
        &channel,
        json!({
            "channelId": "C_CARD",
            "initialMessage": { "card": { "children": [] } },
        }),
        "proactive",
    )
    .await;

    assert!(outcome.is_err());
    assert!(runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn uses_the_same_continuation_token_on_receive_and_on_a_follow_up_inbound_mention() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let (proactive, outcome) = receive(
        &channel,
        json!({ "channelId": "C_SHARED", "threadTs": "1700000000.000500" }),
        "proactive",
    )
    .await;
    outcome.unwrap();

    let (body, _, _) = mention_body(MentionOverrides {
        channel: Some("C_SHARED"),
        thread_ts: Some("1700000000.000500"),
        ..Default::default()
    });
    let inbound = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(
        proactive.create_calls.lock()[0].continuation_token,
        inbound.create_calls_token()
    );
}

impl FiredPost {
    fn create_calls_token(&self) -> Option<String> {
        self.runtime.create_calls.lock()[0]
            .continuation_token
            .clone()
    }
}

#[tokio::test]
async fn records_every_delivery_it_routed() {
    // Guards the harness itself: `sent_messages` is what several assertions above read.
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let (body, _, _) = mention_body(MentionOverrides {
        channel: Some("C_HARNESS"),
        thread_ts: Some("1700000000.000600"),
        ..Default::default()
    });

    let fired = fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C_HARNESS:1700000000.000600"],
    )
    .await;

    let sent = sent_messages(&fired);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "slack:C_HARNESS:1700000000.000600");
}

// ---------------------------------------------------------------------------------------------
// Remaining `slackChannel() inbound mention pipeline`, `onMessage`, `generic Events API pipeline`
// and `inbound direct message pipeline` cases.
// ---------------------------------------------------------------------------------------------

fn created_message(fired: &FiredPost, index: usize) -> String {
    match fired.runtime.create_calls.lock()[index]
        .input
        .message
        .clone()
    {
        Some(UserContent::Text(message)) => message,
        other => panic!("expected a text message, got {other:?}"),
    }
}

fn requests_to_path(requests: &[wiremock::Request], operation: &str) -> usize {
    requests
        .iter()
        .filter(|request| request.url.path() == format!("/api/{operation}"))
        .count()
}

fn on_mention_auth_null() -> crate::slack_channel::SlackMessageHandler {
    on_mention(|_ctx, _message| async { Ok(Some(SlackMentionOutcome::default())) })
}

#[tokio::test]
async fn attributes_the_inbound_message_without_adding_a_separate_context_entry() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention_auth_null()),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
    assert_eq!(fired.runtime.create_calls.lock()[0].input.context, None);
    let message = created_message(&fired, 0);
    assert!(message.contains("sender_id: U01"), "{message}");
    assert!(message.contains("message_ts:"), "{message}");
    assert_eq!(
        fired.runtime.create_calls.lock()[0].title.as_deref(),
        Some("hello")
    );
}

#[tokio::test]
async fn includes_the_receiving_bot_user_id_in_the_inbound_model_message() {
    let server = slack_server().await;
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some({
            let seen = seen.clone();
            on_mention(move |_ctx, message| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(message.text.clone());
                    Ok(Some(SlackMentionOutcome::default()))
                }
            })
        }),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "channel": "C01",
            "event_ts": "1700000000.000001",
            "text": "<@U_BOT> Could you investigate?",
            "ts": "1700000000.000001",
            "type": "app_mention",
            "user": "U_REQUESTER",
        }),
        Some(json!([{ "user_id": "U_BOT" }])),
        "T01",
    );

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
    assert_eq!(
        *seen.lock(),
        vec!["<@U_BOT> Could you investigate?".to_string()]
    );
    let message = created_message(&fired, 0);
    let expected = [
        "<slack_message>",
        "sender_type: user",
        "sender_id: U_REQUESTER",
        "bot_user_id: U_BOT",
        "is_mentioned: true",
        "channel_id: C01",
        "thread_ts: 1700000000.000001",
        "message_ts: 1700000000.000001",
        "team_id: T01",
        "<content>",
        "<@U_BOT> Could you investigate?",
        "</content>",
        "</slack_message>",
    ]
    .join("\n");
    assert!(message.contains(&expected), "{message}");
}

#[tokio::test]
async fn marks_an_accepted_unmentioned_direct_message_as_not_mentioned() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some(on_mention_auth_null()),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "channel": "D01",
            "channel_type": "im",
            "event_ts": "1700000000.000002",
            "text": "Could you investigate?",
            "ts": "1700000000.000002",
            "type": "message",
            "user": "U_REQUESTER",
        }),
        Some(json!([{ "is_bot": true, "user_id": "U_BOT" }])),
        "T01",
    );

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
    let message = created_message(&fired, 0);
    assert!(message.contains("bot_user_id: U_BOT"), "{message}");
    assert!(message.contains("is_mentioned: false"), "{message}");
}

#[tokio::test]
async fn uses_an_opaque_run_title_for_private_channel_mentions() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.info"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "channel": { "is_private": true } })),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "ok": true, "messages": [] })),
        )
        .mount(&server)
        .await;
    let is_private: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some({
            let is_private = is_private.clone();
            on_mention(move |ctx, _message| {
                let is_private = is_private.clone();
                async move {
                    *is_private.lock() = Some(ctx.is_dm_or_private_channel().await);
                    Ok(Some(SlackMentionOutcome {
                        title: Some("sensitive message".to_string()),
                        ..Default::default()
                    }))
                }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides {
        text: Some("sensitive message"),
        ..Default::default()
    });

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*is_private.lock(), Some(true));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests_to_path(&requests, "conversations.info"), 1);
    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
    let title = fired.runtime.create_calls.lock()[0].title.clone();
    assert_eq!(
        title.as_deref(),
        Some(crate::slack_channel::PRIVATE_SLACK_RUN_TITLE)
    );
    assert_eq!(
        fired.runtime.created_slack_states()[0].audience,
        Some(ChannelAudience::Private)
    );
    assert!(!title.unwrap_or_default().contains("sensitive message"));
    let message = created_message(&fired, 0);
    assert!(
        message.contains("<content>\nsensitive message\n</content>"),
        "{message}"
    );
}

#[tokio::test]
async fn uses_only_this_apps_reply_as_the_incremental_thread_context_boundary() {
    let thread_ts = "1700000000.000001";
    let current_ts = "1700000000.000006";
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/conversations.replies"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true,
            "messages": [
                { "user": "U_ROOT", "text": "root", "ts": thread_ts, "thread_ts": thread_ts },
                {
                    "app_id": "A01",
                    "bot_id": "B_AGENT",
                    "text": "What changed?",
                    "ts": "1700000000.000002",
                    "thread_ts": thread_ts,
                    "user": "U_BOT",
                },
                {
                    "user": "U_BACKEND",
                    "text": "I changed the API.",
                    "ts": "1700000000.000003",
                    "thread_ts": thread_ts,
                },
                {
                    "app_id": "A_OTHER",
                    "bot_id": "B_OTHER",
                    "text": "Other bot follow-up.",
                    "ts": "1700000000.000004",
                    "thread_ts": thread_ts,
                    "user": "U_OTHER_BOT",
                },
                {
                    "user": "U_FRONTEND",
                    "text": "I changed the UI.",
                    "ts": "1700000000.000005",
                    "thread_ts": thread_ts,
                },
                {
                    "user": "U_CURRENT",
                    "text": "Summarize ownership.",
                    "ts": current_ts,
                    "thread_ts": thread_ts,
                },
            ],
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "ok": true, "ts": "1700000001.000001" })),
        )
        .mount(&server)
        .await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(on_mention_auth_null()),
        thread_context: Some(crate::thread::LoadThreadContextMessagesOptions {
            since: Some(crate::thread::ThreadContextSince::LastAgentReply),
        }),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "channel": "C01",
            "event_ts": current_ts,
            "text": "Summarize ownership.",
            "thread_ts": thread_ts,
            "ts": current_ts,
            "type": "app_mention",
            "user": "U_CURRENT",
        }),
        Some(json!([{ "is_bot": true, "user_id": "U_BOT" }])),
        "T01",
    );

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let message = created_message(&fired, 0);
    assert!(message.contains("<slack_thread_context>"), "{message}");
    assert!(message.contains("sender_id: U_BACKEND"), "{message}");
    assert!(message.contains("sender_id: U_OTHER_BOT"), "{message}");
    assert!(message.contains("sender_id: U_FRONTEND"), "{message}");
    assert!(message.contains("sender_id: U_CURRENT"), "{message}");
    assert!(!message.contains("sender_id: U_ROOT"), "{message}");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests_to_path(&requests, "conversations.replies"), 1);
    assert_eq!(requests_to_path(&requests, "users.info"), 0);
}

#[tokio::test]
async fn awaits_an_async_on_app_mention_before_deciding_whether_to_dispatch() {
    let server = slack_server().await;
    let run_order: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some({
            let run_order = run_order.clone();
            on_mention(move |_ctx, _message| {
                let run_order = run_order.clone();
                async move {
                    run_order.lock().push("onAppMention:start");
                    tokio::task::yield_now().await;
                    run_order.lock().push("onAppMention:end");
                    Ok(Some(SlackMentionOutcome::default()))
                }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = mention_body(MentionOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(
        *run_order.lock(),
        vec!["onAppMention:start", "onAppMention:end"]
    );
    assert_eq!(fired.runtime.create_calls.lock().len(), 1);
}

#[tokio::test]
async fn allows_a_simple_mention_or_subscription_policy() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_message: Some(on_mention(|ctx, _message| async move {
            let accepted = ctx.is_bot_mentioned() || ctx.is_subscribed().await.unwrap_or(false);
            Ok(accepted.then(SlackMentionOutcome::default))
        })),
        ..config(&server)
    });
    let reply = event_body(
        json!({
            "channel": "C01",
            "channel_type": "channel",
            "text": "continue",
            "thread_ts": "1700000000.000100",
            "ts": "1700000000.000200",
            "type": "message",
            "user": "U01",
        }),
        Some(json!([{ "is_bot": true, "user_id": "U_BOT" }])),
        "T01",
    );

    // eve's `firePost` resolves every address to a live session, so the thread is subscribed.
    let fired = fire_post_with(
        &channel,
        signed_event_request(&reply),
        &["C01:1700000000.000100"],
    )
    .await;

    let sent = sent_messages(&fired);
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "slack:C01:1700000000.000100");
    assert!(matches!(sent[0].1, UserContent::Text(_)));
}

/// eve's `it.each` "drops the app's own message identified by %s": bot user id, app id when
/// user is absent, and bot user id in a direct message.
#[tokio::test]
async fn drops_the_apps_own_message_identified_by_bot_user_or_app_id() {
    let cases = [
        json!({
            "bot_id": "B01",
            "channel": "C01",
            "text": "agent reply",
            "ts": "1700000000.000200",
            "type": "message",
            "user": "U_BOT",
        }),
        json!({
            "app_id": "A01",
            "bot_id": "B01",
            "channel": "C01",
            "text": "agent reply",
            "ts": "1700000000.000200",
            "type": "message",
        }),
        json!({
            "bot_id": "B01",
            "channel": "D01",
            "channel_type": "im",
            "text": "agent reply",
            "ts": "1700000000.000200",
            "type": "message",
            "user": "U_BOT",
        }),
    ];
    for event in cases {
        let server = slack_server().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let channel = slack_channel(SlackChannelConfig {
            on_message: Some({
                let calls = calls.clone();
                on_mention(move |_ctx, _message| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    async { Ok(Some(SlackMentionOutcome::default())) }
                })
            }),
            ..config(&server)
        });
        let body = event_body(
            event.clone(),
            Some(json!([{ "is_bot": true, "user_id": "U_BOT" }])),
            "T01",
        );

        let fired = fire_post(&channel, signed_event_request(&body)).await;

        assert_eq!(calls.load(Ordering::SeqCst), 0, "{event}");
        assert!(fired.runtime.create_calls.lock().is_empty(), "{event}");
        assert!(sent_messages(&fired).is_empty(), "{event}");
    }
}

#[tokio::test]
async fn cancels_a_targeted_slack_thread_from_on_event() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            ctx.cancel(
                &SlackSessionTarget {
                    channel_id: "C01".to_string(),
                    thread_ts: "1700000000.000001".to_string(),
                },
                Some("turn_observed".to_string()),
            )
            .await?;
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(
        json!({ "type": "reaction_added", "user": "U01" }),
        None,
        "T01",
    );

    let fired = fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C01:1700000000.000001"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    assert_eq!(dispatched.len(), 1);
    assert_eq!(dispatched[0].0, "slack:C01:1700000000.000001");
    let adam_protocol::SessionCommand::Cancel(cancel) = &dispatched[0].1 else {
        panic!("expected a cancel command, got {:?}", dispatched[0].1);
    };
    assert_eq!(cancel.turn_id.as_deref(), Some("turn_observed"));
}

#[tokio::test]
async fn forwards_generic_event_context_title_state_and_policy_through_receive() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            ctx.send(
                "follow up",
                SlackEventSendOptions {
                    history: Some(receive_imported_history()),
                    context: Some(vec!["event caller context".into()]),
                    idempotency_key: None,
                    auth: None,
                    target: SlackReceiveTarget {
                        channel_id: "C01".to_string(),
                        thread_ts: Some("1700000000.000001".to_string()),
                        ..Default::default()
                    },
                    title: Some("Reaction follow-up".to_string()),
                    task_delivery_policy: Some(adam_protocol::TaskDeliveryPolicy::Cohort),
                },
            )
            .await?;
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(
        json!({ "type": "reaction_added", "user": "U01" }),
        None,
        "T_WORKSPACE",
    );

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let created = fired.runtime.create_calls.lock();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0].input.context,
        Some(vec!["event caller context".into()])
    );
    assert_eq!(
        created[0].continuation_token.as_deref(),
        Some("slack:C01:1700000000.000001")
    );
    assert_eq!(created[0].auth, None);
    assert_eq!(created[0].title.as_deref(), Some("Reaction follow-up"));
    assert_eq!(created[0].input.history, Some(receive_imported_history()));
    assert_eq!(
        created[0].task_delivery_policy,
        Some(adam_protocol::TaskDeliveryPolicy::Cohort)
    );
    assert_eq!(
        created[0].input.message,
        Some(UserContent::Text("follow up".to_string()))
    );
    drop(created);
    let state = fired.runtime.created_states()[0].clone();
    assert_eq!(state.get("channelId"), Some(&json!("C01")));
    assert_eq!(
        state
            .get("installationTeamId")
            .cloned()
            .unwrap_or(JsonValue::Null),
        JsonValue::Null
    );
    assert_eq!(state.get("teamId"), Some(&json!("T_WORKSPACE")));
    assert_eq!(state.get("threadTs"), Some(&json!("1700000000.000001")));
    assert_eq!(state.get("triggeringUserId"), Some(&json!("U01")));
}

#[tokio::test]
async fn ends_a_targeted_slack_thread_from_on_event() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            ctx.end(
                &SlackSessionTarget {
                    channel_id: "C01".to_string(),
                    thread_ts: "1700000000.000001".to_string(),
                },
                Some("Reaction requested a fresh conversation".to_string()),
            )
            .await?;
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(
        json!({ "type": "reaction_added", "user": "U01" }),
        None,
        "T01",
    );

    let fired = fire_post_with(
        &channel,
        signed_event_request(&body),
        &["C01:1700000000.000001"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    assert_eq!(dispatched.len(), 1);
    assert_eq!(dispatched[0].0, "slack:C01:1700000000.000001");
    let adam_protocol::SessionCommand::Reset(reset) = &dispatched[0].1 else {
        panic!("expected a reset command, got {:?}", dispatched[0].1);
    };
    assert_eq!(
        reset.reason.as_deref(),
        Some("Reaction requested a fresh conversation")
    );
}

fn recording_on_event(
    seen: Arc<Mutex<Vec<JsonValue>>>,
) -> crate::slack_channel::SlackEventFallbackHandler {
    on_event(move |_ctx, event| {
        let seen = seen.clone();
        async move {
            seen.lock().push(serde_json::to_value(&event)?);
            Ok(())
        }
    })
}

#[tokio::test]
async fn uses_on_event_instead_of_the_dm_default_when_no_on_direct_message_is_authored() {
    let server = slack_server().await;
    let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(recording_on_event(seen.clone())),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    let seen = seen.lock().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0]["channel_type"], "im");
    assert_eq!(seen[0]["type"], "message");
    assert!(fired.runtime.create_calls.lock().is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn gives_an_authored_on_direct_message_precedence_over_on_event() {
    let server = slack_server().await;
    let calls: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some({
            let calls = calls.clone();
            on_mention(move |_ctx, _message| {
                calls.lock().push("on_direct_message");
                async { Ok(None) }
            })
        }),
        on_event: Some({
            let calls = calls.clone();
            on_event(move |_ctx, _event| {
                calls.lock().push("on_event");
                async { Ok(()) }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides::default());

    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(*calls.lock(), vec!["on_direct_message"]);
}

#[tokio::test]
async fn routes_dms_rejected_by_the_specialized_filter_to_on_event() {
    let server = slack_server().await;
    let direct_messages = Arc::new(AtomicUsize::new(0));
    let seen: Arc<Mutex<Vec<JsonValue>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some({
            let direct_messages = direct_messages.clone();
            on_mention(move |_ctx, _message| {
                direct_messages.fetch_add(1, Ordering::SeqCst);
                async { Ok(None) }
            })
        }),
        on_event: Some(recording_on_event(seen.clone())),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides {
        bot_id: Some("B01"),
        ..Default::default()
    });

    fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(direct_messages.load(Ordering::SeqCst), 0);
    let seen = seen.lock();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0]["bot_id"], "B01");
    assert_eq!(seen[0]["type"], "message");
}

#[tokio::test]
async fn filters_the_apps_own_dm_by_its_authorized_bot_user_id() {
    let server = slack_server().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some({
            let calls = calls.clone();
            on_mention(move |_ctx, _message| {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Ok(Some(SlackMentionOutcome::default())) }
            })
        }),
        ..config(&server)
    });
    let body = event_body(
        json!({
            "channel": "D01",
            "channel_type": "im",
            "text": "agent reply",
            "ts": "1700000000.000200",
            "type": "message",
            "user": "U_BOT",
        }),
        Some(json!([{ "is_bot": true, "user_id": "U_BOT" }])),
        "T01",
    );

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn logs_and_drops_the_dm_when_on_direct_message_throws() {
    let server = slack_server().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let channel = slack_channel(SlackChannelConfig {
        on_direct_message: Some({
            let calls = calls.clone();
            on_mention(move |_ctx, _message| {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Err("bad handler".into()) }
            })
        }),
        ..config(&server)
    });
    let (body, _, _) = direct_message_body(DirectMessageOverrides::default());

    let fired = fire_post(&channel, signed_event_request(&body)).await;

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn bound_responses_stamp_only_the_admitted_principal_and_original_signed_user() {
    let server = slack_server().await;
    for mode in ["default", "custom", "anonymous"] {
        let channel = slack_channel(SlackChannelConfig {
            on_app_mention: Some(on_mention(move |ctx, _| async move {
                ctx.operations
                    .set_state_field("triggeringUserId", json!("U_FORGED"));
                let auth = match mode {
                    "custom" => {
                        let mut auth = crate::auth::build_slack_auth_context(Default::default());
                        auth.principal_id = "okta|alice".into();
                        Some(Some(auth))
                    }
                    "anonymous" => Some(None),
                    _ => None,
                };
                ctx.operations.respond(vec![adam_protocol::InputResponse {request_id: "question-1".into(), option_id: None, text: Some("answer".into())}], crate::session_operations::SlackRespondOptions {
                    auth,
                    state: Some(json!({"triggeringUserId":"U_FORGED","slackUsersByPrincipal":{"other:principal":"U_FORGED"}}).as_object().unwrap().clone()),
                    ..Default::default()
                }).await?;
                Ok(None)
            })),
            ..config(&server)
        });
        let (body, _, _) = mention_body(MentionOverrides {
            thread_ts: Some("1700000000.000001"),
            ..Default::default()
        });
        let fired = fire_post_with(
            &channel,
            signed_event_request(&body),
            &["C01:1700000000.000001"],
        )
        .await;
        let commands = fired.runtime.dispatch_calls.lock();
        let send = commands
            .iter()
            .find_map(|(_, command)| {
                if let adam_protocol::SessionCommand::Send(send) = command {
                    Some(send)
                } else {
                    None
                }
            })
            .unwrap();
        let state = send.payload.state.as_ref().unwrap();
        assert_eq!(state["triggeringUserId"], "U01", "{mode}");
        let expected = match mode {
            "custom" => Some(json!({"okta|alice":"U01"})),
            "anonymous" => None,
            _ => Some(json!({"slack:T01:U01":"U01"})),
        };
        assert_eq!(
            state.get("slackUsersByPrincipal"),
            expected.as_ref(),
            "{mode}"
        );
        assert_eq!(
            send.payload.input_responses.as_ref().unwrap()[0]
                .text
                .as_deref(),
            Some("answer")
        );
        if mode == "anonymous" {
            assert_eq!(send.auth, Some(None));
        }
    }
}

#[tokio::test]
async fn generic_event_sends_and_responses_map_only_a_present_signed_platform_user() {
    let server = slack_server().await;
    for user in [Some("U_SIGNED"), None] {
        let channel = slack_channel(SlackChannelConfig {
            on_event: Some(on_event(|ctx, _| async move {
                let mut auth = crate::auth::build_slack_auth_context(Default::default());
                auth.principal_id = "okta|alice".into();
                let target = SlackReceiveTarget {
                    channel_id: "C01".into(),
                    thread_ts: Some("1700000000.000001".into()),
                    ..Default::default()
                };
                ctx.send(
                    "generic",
                    SlackEventSendOptions {
                        context: None,
                        idempotency_key: None,
                        auth: Some(auth.clone()),
                        target,
                        ..Default::default()
                    },
                )
                .await?;
                ctx.respond(
                    vec![adam_protocol::InputResponse {
                        request_id: "question-1".into(),
                        option_id: None,
                        text: Some("generic answer".into()),
                    }],
                    crate::slack_channel::SlackEventRespondOptions {
                        auth: Some(auth),
                        target: SlackSessionTarget {
                            channel_id: "C01".into(),
                            thread_ts: "1700000000.000001".into(),
                        },
                    },
                )
                .await?;
                Ok(())
            })),
            ..config(&server)
        });
        let body = event_body(json!({"type":"reaction_added","user":user}), None, "T01");
        let fired = fire_post_with(
            &channel,
            signed_event_request(&body),
            &["C01:1700000000.000001"],
        )
        .await;
        let commands = fired.runtime.dispatch_calls.lock();
        let sends: Vec<_> = commands
            .iter()
            .filter_map(|(_, command)| {
                if let adam_protocol::SessionCommand::Send(send) = command {
                    Some(send)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(sends.len(), 2);
        for send in sends {
            let expected = user.map(|user| json!({"okta|alice":user}));
            assert_eq!(
                send.payload
                    .state
                    .as_ref()
                    .unwrap()
                    .get("slackUsersByPrincipal"),
                expected.as_ref()
            );
            assert_eq!(
                send.auth.as_ref().unwrap().as_ref().unwrap().principal_id,
                "okta|alice"
            );
        }
    }
}

#[tokio::test]
async fn keyed_threadless_receive_stabilizes_only_the_unanchored_recipient_and_forwards_the_key() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let expected = "slack:C_KEY:key-89c23917b952649d1bb8297f0dc0abe2";
    for text in ["first", "changed content under explicit key"] {
        let (runtime, result) = receive_with_key(
            &channel,
            json!({"channelId":"C_KEY"}),
            text,
            Some("stable-key"),
        )
        .await;
        result.unwrap();
        let inputs = runtime.create_calls.lock();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].continuation_token.as_deref(), Some(expected));
        assert_eq!(inputs[0].idempotency_key.as_deref(), Some("stable-key"));
        let conflict = inputs[0].continuation_conflict_command.as_ref().unwrap();
        assert_eq!(conflict.idempotency_key.as_deref(), Some("stable-key"));
        drop(inputs);
        assert!(runtime.created_slack_states()[0].thread_ts.is_none());
    }
    let (other, result) = receive_with_key(
        &channel,
        json!({"channelId":"C_KEY"}),
        "first",
        Some("other-key"),
    )
    .await;
    result.unwrap();
    assert_ne!(
        other.create_calls.lock()[0].continuation_token.as_deref(),
        Some(expected)
    );
    let (anchored, result) = receive_with_key(
        &channel,
        json!({"channelId":"C_KEY","threadTs":"1700000000.001"}),
        "anchored",
        Some("stable-key"),
    )
    .await;
    result.unwrap();
    assert_eq!(
        anchored.create_calls.lock()[0]
            .continuation_token
            .as_deref(),
        Some("slack:C_KEY:1700000000.001")
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn invalid_receive_key_prevents_initial_slack_post_and_session_dispatch() {
    let server = MockServer::start().await;
    let channel = slack_channel(config(&server));
    for key in [String::new(), "🦀".repeat(129)] {
        let (runtime, result) = receive_with_key(
            &channel,
            json!({"channelId":"C_KEY","initialMessage":{"card":{"children":[]}}}),
            "work",
            Some(&key),
        )
        .await;
        let error = result.unwrap_err();
        assert!(error.to_string().contains("idempotencyKey"), "{error}");
        assert!(runtime.create_calls.lock().is_empty());
        assert!(runtime.dispatch_calls.lock().is_empty());
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn keyed_receive_preserves_the_actual_initial_message_thread_and_its_external_effect() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postMessage"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"ok":true,"ts":"1700000009.000001"})),
        )
        .mount(&server)
        .await;
    let channel = slack_channel(config(&server));
    for _ in 0..2 {
        let (runtime, result) = receive_with_key(
            &channel,
            json!({"channelId":"C_KEY","initialMessage":{"card":{"children":[]}}}),
            "work",
            Some("stable-key"),
        )
        .await;
        result.unwrap();
        assert_eq!(
            runtime.create_calls.lock()[0].continuation_token.as_deref(),
            Some("slack:C_KEY:1700000009.000001")
        );
        assert_eq!(
            runtime.create_calls.lock()[0].idempotency_key.as_deref(),
            Some("stable-key")
        );
    }
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        2,
        "the key does not deduplicate pre-admission external initial messages"
    );
}

#[tokio::test]
async fn generic_event_send_keys_reach_the_existing_threadless_receiver_unchanged() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            for (index, key) in [
                Some("stable-key"),
                Some("stable-key"),
                Some("other-key"),
                None,
                None,
            ]
            .into_iter()
            .enumerate()
            {
                ctx.send(
                    format!("message {index}"),
                    SlackEventSendOptions {
                        context: None,
                        idempotency_key: key.map(str::to_owned),
                        target: SlackReceiveTarget {
                            channel_id: "C_GENERIC_KEY".into(),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await?;
            }
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(json!({"type":"team_join","user":"U9"}), None, "T01");
    let fired = fire_post(&channel, signed_event_request(&body)).await;
    // This owning route fixture records normalization; real native admission/races are
    // exercised by the composed SQLite fixture rather than a recording runtime.
    let created = fired.runtime.create_calls.lock();
    assert_eq!(created.len(), 5);
    assert_eq!(created[0].idempotency_key.as_deref(), Some("stable-key"));
    assert_eq!(created[1].idempotency_key, created[0].idempotency_key);
    assert_eq!(created[1].continuation_token, created[0].continuation_token);
    assert_ne!(created[2].continuation_token, created[0].continuation_token);
    assert_ne!(created[3].continuation_token, created[4].continuation_token);
    assert!(created[3].idempotency_key.is_none());
    assert!(created[4].idempotency_key.is_none());
}

#[tokio::test]
async fn invalid_generic_event_key_refuses_before_initial_post_or_native_dispatch() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_event: Some(on_event(|ctx, _event| async move {
            let target: SlackReceiveTarget = serde_json::from_value(json!({
                "channelId":"C_GENERIC_KEY", "initialMessage":{"card":{"children":[]}}
            }))?;
            let result = ctx
                .send(
                    "must not post",
                    SlackEventSendOptions {
                        context: None,
                        idempotency_key: Some(String::new()),
                        target,
                        ..Default::default()
                    },
                )
                .await;
            assert!(result.is_err());
            assert!(result.unwrap_err().to_string().contains("idempotencyKey"));
            Ok(())
        })),
        ..config(&server)
    });
    let body = event_body(json!({"type":"team_join","user":"U9"}), None, "T01");
    let fired = fire_post(&channel, signed_event_request(&body)).await;
    assert!(fired.runtime.create_calls.lock().is_empty());
    assert!(fired.runtime.dispatch_calls.lock().is_empty());
    assert!(
        !server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .any(|request| request.url.path() == "/api/chat.postMessage")
    );
}

#[tokio::test]
async fn proactive_receive_preserves_an_explicit_turn_schema() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let schema = json!({"type":"object","properties":{"ok":{"type":"boolean"}}});
    for expected in [schema.clone(), serde_json::Value::Null] {
        let (runtime, outcome) = receive_with_schema(
            &channel,
            json!({"channelId":"C1","threadTs":"1.0"}),
            "work",
            None,
            expected.as_object().cloned(),
        )
        .await;
        outcome.unwrap();
        assert_eq!(
            runtime.create_calls.lock()[0].input.context,
            expected
                .as_object()
                .map(|_| vec!["receiver caller context".into()])
        );
        assert_eq!(
            runtime.create_calls.lock()[0].title,
            expected.as_object().map(|_| "Receiver caller title".into())
        );
        assert_eq!(
            runtime.create_calls.lock()[0].input.output_schema,
            expected.as_object().cloned()
        );
        assert_eq!(
            runtime.create_calls.lock()[0].input.history,
            Some(receive_imported_history())
        );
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

#[tokio::test]
async fn receive_rejects_invalid_history_before_address_lookup_or_initial_message_post() {
    let server = MockServer::start().await;
    let history = vec![adam_protocol::SessionHistoryMessage {
        id: None,
        role: adam_protocol::SessionHistoryRole::User,
        text: " ".into(),
    }];
    let result = crate::slack_channel::receive_on_slack(
        crate::slack_channel::ReceiveOnSlackInput {
            history: Some(history),
            context: None,
            idempotency_key: None,
            auth: None,
            message: "work".into(),
            target: serde_json::from_value(
                json!({"channelId":"C_BAD","initialMessage":{"card":{"children":[]}}}),
            )
            .unwrap(),
            title: None,
            task_delivery_policy: None,
        },
        crate::slack_channel::ReceiveOnSlackDeps {
            credentials: credentials(),
            from: Arc::new(|_| panic!("invalid imported history reached address lookup")),
            installation_team_id: None,
            team_id: None,
            transport: test_transport(&server),
            triggering_user_id: None,
        },
    )
    .await
    .expect_err("invalid history");
    assert!(result.to_string().contains("history["));
    assert!(server.received_requests().await.unwrap().is_empty());
}
