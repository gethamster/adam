//! Transliteration of eve's `slackChannel.test.ts` "HITL interaction pipeline" and
//! "constrainAuthorizationRequired" describes: slash commands, shortcuts, `on_interaction`,
//! HITL button answers, the freeform modal, and the private-delivery authorization surface.

use std::sync::Arc;

use adam_protocol::{JsonValue, SessionAuthContext, SessionCommand};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::api::{SlackBotToken, SlackBotTokenContext};
use crate::hitl::{HITL_ACTION_PREFIX, HITL_FREEFORM_ACTION_PREFIX};
use crate::slack_channel::{
    SlackChannelConfig, SlackChannelCredentials, SlackInputResponseAdmission,
    SlackInputResponseSubmission, SlackInteractionAction, SlackInteractionContext,
    SlackInteractionUser, SlackShortcut, SlackShortcutContext, SlackSlashCommand,
    SlackSlashCommandContext, slack_channel,
};
use crate::testing::{
    SIGNING_SECRET, fire_post, fire_post_with, fixed_clock, signed_interaction_request,
    signed_slash_command_request, test_transport,
};

async fn slack_server() -> MockServer {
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

fn config(server: &MockServer) -> SlackChannelConfig {
    SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("xoxb-test")),
            signing_secret: Some(SIGNING_SECRET.into()),
            webhook_verifier: None,
        },
        transport: test_transport(server),
        clock: fixed_clock(),
        ..Default::default()
    }
}

fn recording_token(observed: Arc<Mutex<Vec<SlackBotTokenContext>>>) -> SlackBotToken {
    SlackBotToken::provider(move |context| {
        observed.lock().push(context);
        Ok("xoxb-test".to_string())
    })
}

fn hitl_button_payload(user_id: &str) -> JsonValue {
    json!({
        "type": "block_actions",
        "team": { "id": "T01" },
        "user": { "id": user_id, "username": "ada", "name": "ada", "team_id": "T01" },
        "channel": { "id": "C01" },
        "message": {
            "ts": "1700000000.000010",
            "thread_ts": "1700000000.000001",
            "blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": "Approve?" } }],
        },
        "actions": [{
            "action_id": format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
            "text": { "type": "plain_text", "text": "Approve" },
            "value": "approve",
        }],
    })
}

fn slash_command_fields() -> Vec<(&'static str, &'static str)> {
    vec![
        ("command", "/ask"),
        ("text", "summarize this channel"),
        ("user_id", "U01"),
        ("user_name", "ada"),
        ("team_id", "T01"),
        ("channel_id", "C01"),
        ("channel_name", "general"),
        ("enterprise_id", "E01"),
        ("is_enterprise_install", "true"),
        ("trigger_id", "trigger-123"),
        ("response_url", "https://hooks.slack.com/commands/example"),
    ]
}

fn on_slash_command<F, Fut>(handler: F) -> crate::slack_channel::SlackSlashCommandHandler
where
    F: Fn(SlackSlashCommand, SlackSlashCommandContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), crate::BoxError>> + Send + 'static,
{
    Arc::new(move |command, ctx| Box::pin(handler(command, ctx)))
}

fn on_shortcut<F, Fut>(handler: F) -> crate::slack_channel::SlackShortcutHandler
where
    F: Fn(SlackShortcut, SlackShortcutContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), crate::BoxError>> + Send + 'static,
{
    Arc::new(move |shortcut, ctx| Box::pin(handler(shortcut, ctx)))
}

fn on_interaction<F, Fut>(handler: F) -> crate::slack_channel::SlackInteractionHandler
where
    F: Fn(SlackInteractionAction, SlackInteractionContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), crate::BoxError>> + Send + 'static,
{
    Arc::new(move |action, ctx| Box::pin(handler(action, ctx)))
}

async fn request_paths(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|request| request.url.path().to_string())
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Slash commands
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn delivers_slash_commands_with_workspace_scoped_slack_api_access() {
    let server = slack_server().await;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let seen: Arc<Mutex<Vec<SlackSlashCommand>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(recording_token(observed.clone())),
            ..config(&server).credentials
        },
        on_slash_command: Some({
            let seen = seen.clone();
            on_slash_command(move |command, ctx| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(command);
                    ctx.slack.request("auth.test", json!({})).await?;
                    Ok(())
                }
            })
        }),
        ..config(&server)
    });

    let fired = fire_post(
        &channel,
        signed_slash_command_request(&slash_command_fields()),
    )
    .await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.response.collect_body().await.unwrap().is_empty());
    let commands = seen.lock().clone();
    assert_eq!(commands.len(), 1);
    assert_eq!(
        commands[0],
        SlackSlashCommand {
            command: "/ask".to_string(),
            text: "summarize this channel".to_string(),
            user: SlackInteractionUser {
                id: "U01".to_string(),
                username: Some("ada".to_string()),
                name: None,
            },
            team_id: Some("T01".to_string()),
            channel_id: "C01".to_string(),
            channel_name: Some("general".to_string()),
            enterprise_id: Some("E01".to_string()),
            is_enterprise_install: true,
            trigger_id: Some("trigger-123".to_string()),
            response_url: Some("https://hooks.slack.com/commands/example".to_string()),
        }
    );
    assert!(
        observed
            .lock()
            .iter()
            .any(|context| context.team_id.as_deref() == Some("T01"))
    );
    assert!(
        request_paths(&server)
            .await
            .contains(&"/api/auth.test".to_string())
    );
}

#[tokio::test]
async fn acknowledges_slash_commands_without_a_configured_handler() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let fired = fire_post(
        &channel,
        signed_slash_command_request(&slash_command_fields()),
    )
    .await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.response.collect_body().await.unwrap().is_empty());
    assert!(request_paths(&server).await.is_empty());
}

// ---------------------------------------------------------------------------------------------
// Shortcuts
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn delivers_message_shortcuts_with_workspace_scoped_slack_api_access() {
    let server = slack_server().await;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let seen: Arc<Mutex<Vec<SlackShortcut>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(recording_token(observed.clone())),
            ..config(&server).credentials
        },
        on_shortcut: Some({
            let seen = seen.clone();
            on_shortcut(move |shortcut, ctx| {
                let seen = seen.clone();
                async move {
                    assert_eq!(ctx.slack.team_id.as_deref(), Some("T_ACTOR"));
                    seen.lock().push(shortcut);
                    ctx.slack.request("auth.test", json!({})).await?;
                    Ok(())
                }
            })
        }),
        ..config(&server)
    });

    let fired = fire_post(
        &channel,
        signed_interaction_request(&json!({
            "type": "message_action",
            "callback_id": "summarize_message",
            "trigger_id": "trigger-123",
            "team": { "id": "T_INSTALLATION" },
            "user": { "id": "U01", "username": "ada", "team_id": "T_ACTOR" },
            "channel": { "id": "C01" },
            "message": {
                "text": "Please summarize this",
                "ts": "1700000000.000010",
                "thread_ts": "1700000000.000001",
                "user": "U02",
            },
        })),
    )
    .await;

    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.response.collect_body().await.unwrap().is_empty());
    let shortcuts = seen.lock().clone();
    assert_eq!(shortcuts.len(), 1);
    let SlackShortcut::MessageAction {
        callback_id,
        trigger_id,
        channel_id,
        message,
        team_id,
        user,
        ..
    } = &shortcuts[0]
    else {
        panic!("expected a message shortcut");
    };
    assert_eq!(callback_id, "summarize_message");
    assert_eq!(trigger_id, "trigger-123");
    assert_eq!(channel_id, "C01");
    assert_eq!(team_id.as_deref(), Some("T_ACTOR"));
    assert_eq!(user.id, "U01");
    assert_eq!(message.text, "Please summarize this");
    assert_eq!(message.ts, "1700000000.000010");
    assert_eq!(message.thread_ts.as_deref(), Some("1700000000.000001"));
    assert_eq!(message.user_id.as_deref(), Some("U02"));
    assert!(
        observed
            .lock()
            .iter()
            .any(|context| context.team_id.as_deref() == Some("T_INSTALLATION"))
    );
    assert!(
        request_paths(&server)
            .await
            .contains(&"/api/auth.test".to_string())
    );
}

#[tokio::test]
async fn delivers_global_shortcuts_without_channel_or_message_fields() {
    let server = slack_server().await;
    let seen: Arc<Mutex<Vec<SlackShortcut>>> = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_shortcut: Some({
            let seen = seen.clone();
            on_shortcut(move |shortcut, _ctx| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(shortcut);
                    Ok(())
                }
            })
        }),
        ..config(&server)
    });

    fire_post(
        &channel,
        signed_interaction_request(&json!({
            "type": "shortcut",
            "callback_id": "new_request",
            "trigger_id": "trigger-456",
            "team": { "id": "T01" },
            "user": { "id": "U01", "name": "ada" },
        })),
    )
    .await;

    assert_eq!(
        *seen.lock(),
        vec![SlackShortcut::Shortcut {
            callback_id: "new_request".to_string(),
            trigger_id: "trigger-456".to_string(),
            team_id: Some("T01".to_string()),
            user: SlackInteractionUser {
                id: "U01".to_string(),
                username: None,
                name: Some("ada".to_string()),
            },
        }]
    );
}

// ---------------------------------------------------------------------------------------------
// on_interaction
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn cancels_the_interactions_slack_thread_from_on_interaction() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_interaction: Some(on_interaction(|action, ctx| async move {
            assert_eq!(action.action_id, "stop");
            let _ = ctx
                .operations
                .cancel(Some("turn_observed".to_string()))
                .await;
            Ok(())
        })),
        ..config(&server)
    });

    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&json!({
            "type": "block_actions",
            "team": { "id": "T01" },
            "user": { "id": "U01", "username": "ada" },
            "channel": { "id": "C01" },
            "message": { "ts": "1700000000.000010", "thread_ts": "1700000000.000001", "blocks": [] },
            "actions": [{ "action_id": "stop", "text": { "type": "plain_text", "text": "Stop" } }],
        })),
        &["C01:1700000000.000001"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    assert!(dispatched.iter().any(|(token, command)| {
        token == "slack:C01:1700000000.000001"
            && matches!(command, SessionCommand::Cancel(cancel)
                if cancel.turn_id.as_deref() == Some("turn_observed"))
    }));
    assert!(fired.runtime.create_calls.lock().is_empty());
}

#[tokio::test]
async fn keys_interaction_auth_and_credentials_to_the_installation_with_actor_metadata_preserved() {
    let server = slack_server().await;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(recording_token(observed.clone())),
            ..config(&server).credentials
        },
        on_interaction: Some(on_interaction(|_action, ctx| async move {
            assert_eq!(ctx.slack.team_id(), Some("T_ACTOR"));
            ctx.slack.request("auth.test", json!({})).await?;
            ctx.operations
                .send("inspect result", Default::default())
                .await?;
            Ok(())
        })),
        ..config(&server)
    });

    let fired = fire_post(
        &channel,
        signed_interaction_request(&json!({
            "type": "block_actions",
            "team": { "id": "T_INSTALLATION" },
            "user": { "id": "U01", "username": "ada", "team_id": "T_ACTOR" },
            "channel": { "id": "C01" },
            "message": { "ts": "1700000000.000010", "thread_ts": "1700000000.000001", "blocks": [] },
            "actions": [{ "action_id": "inspect", "text": { "type": "plain_text", "text": "Inspect" } }],
        })),
    )
    .await;

    assert!(
        observed
            .lock()
            .iter()
            .any(|context| context.team_id.as_deref() == Some("T_INSTALLATION"))
    );
    // `created_slack_states()` takes the same lock, and `parking_lot::Mutex` is not reentrant.
    let principals: Vec<Option<String>> = fired
        .runtime
        .create_calls
        .lock()
        .iter()
        .map(|input| input.auth.as_ref().map(|auth| auth.principal_id.clone()))
        .collect();
    assert_eq!(principals.len(), 1);
    assert_eq!(principals[0], Some("slack:T_INSTALLATION:U01".to_string()));
    let state = fired.runtime.created_slack_states();
    assert_eq!(
        state[0].installation_team_id.as_deref(),
        Some("T_INSTALLATION")
    );
    assert_eq!(state[0].team_id.as_deref(), Some("T_ACTOR"));
}

#[tokio::test]
async fn resets_the_interactions_slack_thread_from_on_interaction() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_interaction: Some(on_interaction(|action, ctx| async move {
            assert_eq!(action.action_id, "new-conversation");
            let _ = ctx
                .operations
                .reset(Some("New conversation button clicked".to_string()))
                .await;
            Ok(())
        })),
        ..config(&server)
    });

    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&json!({
            "type": "block_actions",
            "team": { "id": "T01" },
            "user": { "id": "U01", "username": "ada" },
            "channel": { "id": "C01" },
            "message": { "ts": "1700000000.000010", "thread_ts": "1700000000.000001", "blocks": [] },
            "actions": [{
                "action_id": "new-conversation",
                "text": { "type": "plain_text", "text": "New conversation" },
            }],
        })),
        &["C01:1700000000.000001"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    assert!(dispatched.iter().any(|(token, command)| {
        token == "slack:C01:1700000000.000001"
            && matches!(command, SessionCommand::Reset(reset)
                if reset.reason.as_deref() == Some("New conversation button clicked"))
    }));
    assert!(fired.runtime.create_calls.lock().is_empty());
}

// ---------------------------------------------------------------------------------------------
// HITL answers
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn resumes_hitl_button_answers_with_the_approving_slack_user_auth() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&json!({
            "type": "block_actions",
            "team": { "id": "T_INSTALLATION" },
            "user": { "id": "U_APPROVER", "username": "ada", "name": "ada", "team_id": "T_ACTOR" },
            "channel": { "id": "C01" },
            "message": {
                "ts": "1700000000.000010",
                "thread_ts": "1700000000.000001",
                "blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": "Approve?" } }],
            },
            "actions": [{
                "action_id": format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
                "text": { "type": "plain_text", "text": "Approve" },
                "value": "approve",
            }],
        })),
        &["C01:1700000000.000001"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    let sends: Vec<_> = dispatched
        .iter()
        .filter_map(|(token, command)| match command {
            SessionCommand::Send(send) => Some((token.clone(), send.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].0, "slack:C01:1700000000.000001");
    let send = &sends[0].1;
    let auth = send.auth.clone().flatten().expect("slack-derived auth");
    assert_eq!(auth.authenticator, "slack-webhook");
    assert_eq!(auth.issuer.as_deref(), Some("slack:T_INSTALLATION"));
    assert_eq!(auth.principal_id, "slack:T_INSTALLATION:U_APPROVER");
    assert_eq!(auth.principal_type, "user");
    assert_eq!(
        auth.attributes["user_id"],
        adam_protocol::AuthAttributeValue::One("U_APPROVER".to_string())
    );
    assert_eq!(
        send.payload
            .input_responses
            .as_ref()
            .map(|responses| responses
                .iter()
                .map(|response| (response.request_id.clone(), response.option_id.clone()))
                .collect::<Vec<_>>()),
        Some(vec![(
            "approval_abc123".to_string(),
            Some("approve".to_string())
        )])
    );
    let responders = send
        .payload
        .state
        .as_ref()
        .and_then(|state| state.get("slackUsersByPrincipal"))
        .cloned()
        .unwrap_or(JsonValue::Null);
    assert_eq!(
        responders,
        json!({ "slack:T_INSTALLATION:U_APPROVER": "U_APPROVER" })
    );
}

#[tokio::test]
async fn authorizes_hitl_button_answers_before_resuming_with_the_returned_auth() {
    let server = slack_server().await;
    let observed: Arc<Mutex<Vec<SlackInputResponseSubmission>>> = Arc::new(Mutex::new(Vec::new()));
    let custom_auth = SessionAuthContext {
        attributes: [(
            "role".to_string(),
            adam_protocol::AuthAttributeValue::One("deployer".to_string()),
        )]
        .into_iter()
        .collect(),
        authenticator: "secure-slack".to_string(),
        issuer: None,
        principal_id: "employee:ada".to_string(),
        principal_type: "user".to_string(),
        subject: None,
    };
    let channel = slack_channel(SlackChannelConfig {
        on_input_response: Some({
            let observed = observed.clone();
            let custom_auth = custom_auth.clone();
            Arc::new(move |ctx, submission| {
                let observed = observed.clone();
                let custom_auth = custom_auth.clone();
                Box::pin(async move {
                    assert_eq!(
                        ctx.default_auth.principal_id,
                        "slack:T_INSTALLATION:U_APPROVER"
                    );
                    observed.lock().push(submission);
                    Ok(Some(SlackInputResponseAdmission {
                        auth: Some(custom_auth),
                    }))
                })
            })
        }),
        ..config(&server)
    });

    let mut payload = hitl_button_payload("U_APPROVER");
    payload["app_installed_team_id"] = json!("T_INSTALLATION");
    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&payload),
        &["C01:1700000000.000001"],
    )
    .await;

    assert_eq!(observed.lock().len(), 1);
    let SlackInputResponseSubmission::BlockActions {
        input_responses,
        message_ts,
        user,
        ..
    } = &observed.lock()[0]
    else {
        panic!("expected a block_actions submission");
    };
    assert_eq!(input_responses[0].request_id, "approval_abc123");
    assert_eq!(input_responses[0].option_id.as_deref(), Some("approve"));
    assert_eq!(message_ts.as_deref(), Some("1700000000.000010"));
    assert_eq!(user.id, "U_APPROVER");

    let dispatched = fired.runtime.dispatch_calls.lock();
    let send = dispatched
        .iter()
        .find_map(|(_, command)| match command {
            SessionCommand::Send(send) => Some(send.clone()),
            _ => None,
        })
        .expect("a resume send");
    assert_eq!(
        send.auth.clone().flatten().map(|auth| auth.principal_id),
        Some("employee:ada".to_string())
    );
    assert_eq!(
        send.payload
            .state
            .as_ref()
            .and_then(|state| state.get("slackUsersByPrincipal"))
            .cloned(),
        Some(json!({ "employee:ada": "U_APPROVER" }))
    );
}

#[tokio::test]
async fn keeps_hitl_pending_when_the_input_response_hook_rejects_or_throws() {
    for reject in [true, false] {
        let server = slack_server().await;
        let channel = slack_channel(SlackChannelConfig {
            on_input_response: Some(Arc::new(move |_ctx, _submission| {
                Box::pin(async move {
                    if reject {
                        Ok(None)
                    } else {
                        Err("policy unavailable".into())
                    }
                })
            })),
            ..config(&server)
        });

        let fired = fire_post_with(
            &channel,
            signed_interaction_request(&hitl_button_payload("U_APPROVER")),
            &["C01:1700000000.000001"],
        )
        .await;

        assert!(
            fired
                .runtime
                .dispatch_calls
                .lock()
                .iter()
                .all(|(_, command)| !matches!(command, SessionCommand::Send(_))),
            "rejected HITL answers must not resume the session"
        );
        assert!(
            !request_paths(&server)
                .await
                .contains(&"/api/chat.update".to_string()),
            "a rejected answer must not update the card"
        );
    }
}

#[tokio::test]
async fn uses_default_hitl_auth_when_on_app_mention_is_authored() {
    let server = slack_server().await;
    let channel = slack_channel(SlackChannelConfig {
        on_app_mention: Some(Arc::new(|_ctx, _message| {
            Box::pin(async { Ok(Some(crate::slack_channel::SlackMentionOutcome::default())) })
        })),
        ..config(&server)
    });

    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&hitl_button_payload("U_APPROVER")),
        &["C01:1700000000.000001"],
    )
    .await;

    let dispatched = fired.runtime.dispatch_calls.lock();
    let send = dispatched
        .iter()
        .find_map(|(_, command)| match command {
            SessionCommand::Send(send) => Some(send.clone()),
            _ => None,
        })
        .expect("a resume send");
    assert_eq!(
        send.auth.clone().flatten().map(|auth| auth.principal_id),
        Some("slack:T01:U_APPROVER".to_string())
    );
}

#[tokio::test]
async fn waits_for_approval_settlement_before_updating_a_tool_approval_card() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    fire_post_with(
        &channel,
        signed_interaction_request(&hitl_button_payload("U_APPROVER")),
        &["C01:1700000000.000001"],
    )
    .await;

    assert!(
        !request_paths(&server)
            .await
            .contains(&"/api/chat.update".to_string()),
        "a tool approval settles through approval.settled, not the interaction path"
    );
}

#[tokio::test]
async fn updates_the_answered_card_for_a_non_approval_hitl_click() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));

    fire_post_with(
        &channel,
        signed_interaction_request(&json!({
            "type": "block_actions",
            "team": { "id": "T01" },
            "user": { "id": "U_ANSWERER", "username": "ada", "team_id": "T01" },
            "channel": { "id": "C01" },
            "message": {
                "ts": "1700000000.000010",
                "thread_ts": "1700000000.000001",
                "blocks": [
                    { "type": "section", "text": { "type": "mrkdwn", "text": "Pick one" } },
                    {
                        "type": "actions",
                        "elements": [{
                            "type": "radio_buttons",
                            "action_id": format!("{HITL_ACTION_PREFIX}question_1"),
                            "options": [],
                        }],
                    },
                ],
            },
            "actions": [{
                "action_id": format!("{HITL_ACTION_PREFIX}question_1"),
                "selected_option": {
                    "text": { "type": "plain_text", "text": "<!channel> & <@U1>" },
                    "value": "a",
                },
            }],
        })),
        &["C01:1700000000.000001"],
    )
    .await;

    let requests = server.received_requests().await.unwrap();
    let update = requests
        .iter()
        .find(|request| request.url.path() == "/api/chat.update")
        .expect("a non-approval answer updates its card");
    let body: JsonValue = serde_json::from_slice(&update.body).unwrap();
    assert_eq!(body["channel"], json!("C01"));
    assert_eq!(body["ts"], json!("1700000000.000010"));
    assert_eq!(
        body["text"],
        json!("Answered: &lt;!channel&gt; &amp; &lt;@U1&gt;")
    );
    let blocks = body["blocks"].as_array().expect("answered blocks");
    assert!(
        blocks
            .iter()
            .any(|block| block["text"]["text"].as_str().is_some_and(
                |text| text.contains(":white_check_mark: *&lt;!channel&gt; &amp; &lt;@U1&gt;*")
            )),
        "{blocks:?}"
    );
}

#[tokio::test]
async fn opens_routed_freeform_modals_with_installation_scoped_credentials_and_metadata() {
    let server = slack_server().await;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(recording_token(observed.clone())),
            ..config(&server).credentials
        },
        ..config(&server)
    });

    fire_post(
        &channel,
        signed_interaction_request(&json!({
            "type": "block_actions",
            "trigger_id": "trigger-123",
            "team": { "id": "T_INSTALLATION" },
            "user": { "id": "U01", "username": "ada", "team_id": "T_ACTOR" },
            "channel": { "id": "C01" },
            "message": {
                "ts": "1700000000.000010",
                "thread_ts": "1700000000.000001",
                "blocks": [{ "type": "section", "text": { "type": "mrkdwn", "text": "Ship A &amp; B &lt;now&gt;?" } }],
            },
            "actions": [{
                "action_id": format!(
                    "{HITL_FREEFORM_ACTION_PREFIX}route:C_ORIGINAL:1700000000.000001:call_abc123"
                ),
                "text": { "type": "plain_text", "text": "Type your answer" },
                "value": "call_abc123",
            }],
        })),
    )
    .await;

    assert!(
        observed
            .lock()
            .iter()
            .any(|context| context.team_id.as_deref() == Some("T_INSTALLATION"))
    );
    let requests = server.received_requests().await.unwrap();
    let open = requests
        .iter()
        .find(|request| request.url.path() == "/api/views.open")
        .expect("a freeform click opens a modal");
    let body: JsonValue = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["trigger_id"], json!("trigger-123"));
    assert_eq!(body["view"]["title"]["text"], "Ship A & B <now>?");
    assert_eq!(
        body["view"]["blocks"][0]["text"]["text"],
        "Ship A &amp; B &lt;now&gt;?"
    );
    let metadata: JsonValue =
        serde_json::from_str(body["view"]["private_metadata"].as_str().unwrap()).unwrap();
    assert_eq!(metadata["channelId"], json!("C_ORIGINAL"));
    assert_eq!(
        metadata["continuationToken"],
        json!("C_ORIGINAL:1700000000.000001")
    );
    assert_eq!(metadata["installationTeamId"], json!("T_INSTALLATION"));
    assert_eq!(metadata["messageChannelId"], json!("C01"));
    assert_eq!(metadata["requestId"], json!("call_abc123"));
    assert_eq!(metadata["threadTs"], json!("1700000000.000001"));
}

#[tokio::test]
async fn resumes_freeform_modal_answers_with_the_submitting_slack_user_auth() {
    let server = slack_server().await;
    for mode in ["default", "custom", "anonymous"] {
        let channel = slack_channel(SlackChannelConfig {
            on_input_response: if mode == "default" {
                None
            } else {
                Some(Arc::new(move |ctx, _| {
                    Box::pin(async move {
                        let auth = (mode == "custom").then(|| {
                            let mut auth = ctx.default_auth;
                            auth.principal_id = "okta|answerer".into();
                            auth
                        });
                        Ok(Some(SlackInputResponseAdmission { auth }))
                    })
                }))
            },
            ..config(&server)
        });
        let metadata = json!({
            "continuationToken": "C01:1700000000.000001",
            "channelId": "C01",
            "installationTeamId": "T01",
            "messageChannelId": "C01",
            "threadTs": "1700000000.000001",
            "messageTs": "1700000000.000010",
            "requestId": "call_abc123",
        })
        .to_string();

        let fired = fire_post_with(
            &channel,
            signed_interaction_request(&json!({
                "type": "view_submission",
                "team": { "id": "T01" },
                "user": { "id": "U_ANSWERER", "username": "ada", "team_id": "T01" },
                "view": {
                    "callback_id": crate::hitl::HITL_FREEFORM_MODAL_CALLBACK_ID,
                    "private_metadata": metadata,
                    "state": {
                        "values": {
                            crate::hitl::HITL_FREEFORM_MODAL_BLOCK_ID: {
                                crate::hitl::HITL_FREEFORM_MODAL_ACTION_ID: {
                                    "type": "plain_text_input",
                                    "value": "<!channel> & <@U1>",
                                },
                            },
                        },
                    },
                },
            })),
            &["C01:1700000000.000001"],
        )
        .await;

        assert_eq!(fired.response.status, http::StatusCode::OK);
        assert!(fired.response.collect_body().await.unwrap().is_empty());
        let send = {
            let dispatched = fired.runtime.dispatch_calls.lock();
            dispatched
                .iter()
                .find_map(|(_, command)| match command {
                    SessionCommand::Send(send) => Some(send.clone()),
                    _ => None,
                })
                .expect("a resume send")
        };
        let principal = match mode {
            "custom" => Some("okta|answerer"),
            "anonymous" => None,
            _ => Some("slack:T01:U_ANSWERER"),
        };
        assert_eq!(
            send.auth.clone().flatten().map(|auth| auth.principal_id),
            principal.map(str::to_string)
        );
        let expected = principal.map(|principal| {
            let mut map = serde_json::Map::new();
            map.insert(principal.into(), json!("U_ANSWERER"));
            JsonValue::Object(map)
        });
        assert_eq!(
            send.payload
                .state
                .as_ref()
                .unwrap()
                .get("slackUsersByPrincipal"),
            expected.as_ref()
        );
        if mode == "anonymous" {
            assert_eq!(send.auth, Some(None));
        }
        let responses = send.payload.input_responses.clone().unwrap();
        assert_eq!(responses[0].request_id, "call_abc123");
        assert_eq!(responses[0].text.as_deref(), Some("<!channel> & <@U1>"));
        let requests = server.received_requests().await.unwrap();
        let update = requests
            .iter()
            .find(|request| request.url.path() == "/api/chat.update")
            .expect("answered modal updates its card");
        let body: JsonValue = serde_json::from_slice(&update.body).unwrap();
        assert_eq!(body["channel"], "C01");
        assert_eq!(body["ts"], "1700000000.000010");
        assert_eq!(body["text"], "Answered: &lt;!channel&gt; &amp; &lt;@U1&gt;");
        assert_eq!(
            body["blocks"][0]["text"]["text"],
            ":white_check_mark: *&lt;!channel&gt; &amp; &lt;@U1&gt;*"
        );
        assert_eq!(
            body["blocks"][1]["elements"][0]["text"],
            "Answered by <@U_ANSWERER>"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// describe("constrainAuthorizationRequired")
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn hands_the_override_only_the_private_delivery_surface() {
    let server = slack_server().await;
    let observed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let handler: crate::slack_channel::SlackAuthorizationRequiredHandler = {
        let observed = observed.clone();
        Arc::new(move |data, channel, _ctx| {
            let observed = observed.clone();
            Box::pin(async move {
                observed.lock().push(data.name.clone());
                observed
                    .lock()
                    .push(channel.state.triggering_user_id.clone().unwrap_or_default());
                channel
                    .post_ephemeral("U_TRIGGER", "Sign in here".to_string())
                    .await?;
                Ok(())
            })
        })
    };
    let constrained = crate::slack_channel::constrain_authorization_required(handler);

    let (channel_ctx, session_ctx) = crate::testing::test_channel_context(
        json!({
            "channelId": "C01",
            "threadTs": "1700000000.000001",
            "teamId": "T01",
            "triggeringUserId": "U_TRIGGER",
        }),
        test_transport(&server),
        "slack:C01:1700000000.000001",
    );

    constrained(
        adam_protocol::AuthorizationRequiredData {
            description: "Linear".to_string(),
            name: "linear".to_string(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn-1".to_string(),
            attempt_id: None,
            principal_id: None,
            principal_identity: None,
            authorization: None,
            candidate_id: None,
            webhook_url: None,
        },
        channel_ctx,
        session_ctx,
    )
    .await
    .unwrap();

    assert_eq!(
        *observed.lock(),
        vec!["linear".to_string(), "U_TRIGGER".to_string()]
    );
    let requests = server.received_requests().await.unwrap();
    let ephemeral = requests
        .iter()
        .find(|request| request.url.path() == "/api/chat.postEphemeral")
        .expect("the override delivers privately");
    let body = crate::api_encoding::decode_slack_api_body(
        std::str::from_utf8(&ephemeral.body).unwrap(),
        Some("application/x-www-form-urlencoded"),
    );
    assert_eq!(body["user"], json!("U_TRIGGER"));
    assert_eq!(body["channel"], json!("C01"));
    assert_eq!(body["markdown_text"], json!("Sign in here"));
}

#[tokio::test]
async fn authorizes_freeform_modal_answers_before_resuming() {
    let server = slack_server().await;
    let observed: Arc<Mutex<Vec<(String, SlackInputResponseSubmission)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let channel = slack_channel(SlackChannelConfig {
        on_input_response: Some({
            let observed = observed.clone();
            Arc::new(move |ctx, submission| {
                observed
                    .lock()
                    .push((ctx.default_auth.principal_id.clone(), submission));
                Box::pin(async { Ok(None) })
            })
        }),
        ..config(&server)
    });
    let metadata = json!({
        "channelId": "C01",
        "continuationToken": "C01:1700000000.000001",
        "messageTs": "1700000000.000010",
        "requestId": "call_abc123",
        "threadTs": "1700000000.000001",
    })
    .to_string();

    let fired = fire_post_with(
        &channel,
        signed_interaction_request(&json!({
            "type": "view_submission",
            "team": { "id": "T01" },
            "user": { "id": "U_SUBMITTER", "username": "grace", "team_id": "T01" },
            "view": {
                "callback_id": crate::hitl::HITL_FREEFORM_MODAL_CALLBACK_ID,
                "private_metadata": metadata,
                "state": {
                    "values": {
                        crate::hitl::HITL_FREEFORM_MODAL_BLOCK_ID: {
                            crate::hitl::HITL_FREEFORM_MODAL_ACTION_ID: {
                                "value": "approved with context",
                            },
                        },
                    },
                },
            },
        })),
        &["C01:1700000000.000001"],
    )
    .await;

    let observed = observed.lock().clone();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].0, "slack:T01:U_SUBMITTER");
    let SlackInputResponseSubmission::ViewSubmission {
        input_responses,
        user,
        ..
    } = &observed[0].1
    else {
        panic!("expected a view_submission, got {:?}", observed[0].1);
    };
    assert_eq!(input_responses.len(), 1);
    assert_eq!(input_responses[0].request_id, "call_abc123");
    assert_eq!(
        input_responses[0].text.as_deref(),
        Some("approved with context")
    );
    assert_eq!(user.id, "U_SUBMITTER");
    assert!(
        fired
            .runtime
            .dispatch_calls
            .lock()
            .iter()
            .all(|(_, command)| !matches!(command, SessionCommand::Send(_)))
    );
    assert!(
        !request_paths(&server)
            .await
            .contains(&"/api/chat.update".to_string())
    );
}

#[path = "inactive_prompt_tests.rs"]
mod inactive_prompt_tests;
