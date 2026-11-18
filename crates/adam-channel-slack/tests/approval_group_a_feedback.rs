//! Eve #3954: the existing private Slack feedback handles Approve and Cancel equally.
//! Production handlers/renderers send actual loopback HTTP requests; no message stub formats copy.

use std::sync::Arc;

use adam_channel::adapter_context::SharedAdapterState;
use adam_channel::define_channel::ChannelContext;
use adam_channel_slack::api::SlackTransport;
use adam_channel_slack::api_encoding::decode_slack_api_body;
use adam_channel_slack::clock::FixedClock;
use adam_channel_slack::defaults::default_events;
use adam_channel_slack::env::{MapEnv, map_env};
use adam_channel_slack::slack_channel::{
    SlackChannelCredentials, SlackEventContext, rebuild_slack_context,
};
use adam_context::keys::{AUTH_KEY, CONTINUATION_TOKEN_KEY, SESSION_ID_KEY, SESSION_KEY, Session};
use adam_definitions::context::SessionContext;
use adam_protocol::{
    ApprovalCandidateData, ApprovalCandidateOutcome, SessionAuth, SessionAuthContext, SessionTurn,
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn event(outcome: ApprovalCandidateOutcome) -> ApprovalCandidateData {
    ApprovalCandidateData {
        candidate_id: "candidate-1".into(),
        outcome,
        request_id: "approval-1".into(),
        responder_principal_id: "slack:T1:U_APPROVER".into(),
        reason: None,
        sequence: 1,
        step_index: 0,
        turn_id: "turn-1".into(),
    }
}

async fn fixture() -> (MockServer, SlackEventContext, Arc<dyn SessionContext>) {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat.postEphemeral"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
        .mount(&server)
        .await;
    let transport = SlackTransport::default()
        .with_base_url(format!("{}/api", server.uri()))
        .with_env(map_env(MapEnv::new()));
    let mut container = adam_context::ContextContainer::default();
    container.set(&SESSION_ID_KEY, "group-a-slack".into());
    container.set(&CONTINUATION_TOKEN_KEY, "C123:111.222".into());
    let wrong_ambient: SessionAuthContext = serde_json::from_value(json!({
        "attributes":{"user_id":"U_OTHER"}, "authenticator":"fixture",
        "principalType":"user", "principalId":"slack:T1:U_OTHER"
    }))
    .unwrap();
    container.set(&AUTH_KEY, Some(wrong_ambient.clone()));
    container.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: SessionAuth {
                current: Some(wrong_ambient),
                initiator: None,
            },
            parent: None,
            session_id: "group-a-slack".into(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
        },
    );
    let ctx = adam_context::share(container);
    let session = adam_channel::session::build_session_handle(ctx.clone());
    let state: SharedAdapterState = Arc::new(Mutex::new(json!({
        "channelId":"C123", "threadTs":"111.222", "teamId":"T1",
        "slackUsersByPrincipal":{"slack:T1:U_APPROVER":"U_APPROVER"},
        "pendingApprovalCards":{"approval-1":{
            "messageChannelId":"C123", "messageTs":"111.333",
            "messageBlocks":[{"type":"section", "text":{"type":"mrkdwn", "text":"Approve publish?"}}]
        }}
    }).as_object().unwrap().clone()));
    let channel = rebuild_slack_context(
        state.clone(),
        session.clone(),
        &SlackChannelCredentials {
            bot_token: Some("xoxb-test".into()),
            signing_secret: None,
            webhook_verifier: None,
        },
        &transport,
    );
    let callback = Arc::new(
        adam_context::callback_context::build_callback_context_from(&*ctx.lock()).unwrap(),
    ) as Arc<dyn SessionContext>;
    (
        server,
        ChannelContext {
            channel: Arc::new(channel),
            state,
            ctx,
            session,
        },
        callback,
    )
}

async fn feedback(outcome: ApprovalCandidateOutcome) -> Vec<Value> {
    let (server, channel, session) = fixture().await;
    let before = serde_json::to_value(channel.channel.state()).unwrap();
    assert_eq!(
        before["pendingApprovalCards"]["approval-1"]["messageTs"],
        "111.333"
    );
    let events = default_events(Arc::new(FixedClock(
        chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
    )));
    events.approval_candidate.unwrap()(event(outcome), channel.clone(), session)
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests.len(),
        1,
        "private candidate feedback must not edit/post another card"
    );
    assert_eq!(requests[0].url.path(), "/api/chat.postEphemeral");
    let bodies = requests
        .iter()
        .map(|request| {
            decode_slack_api_body(
                std::str::from_utf8(&request.body).unwrap(),
                Some("application/x-www-form-urlencoded"),
            )
        })
        .collect();
    assert_eq!(
        serde_json::to_value(channel.channel.state()).unwrap(),
        before
    );
    bodies
}

#[tokio::test]
async fn candidate_progress_uses_response_copy_and_only_the_original_slack_user() {
    let bodies = feedback(ApprovalCandidateOutcome::Pending).await;
    assert_eq!(bodies[0]["user"], "U_APPROVER");
    assert_eq!(bodies[0]["channel"], "C123");
    assert_eq!(
        bodies[0]["markdown_text"],
        "Checking whether you can respond to this approval…"
    );
}

#[tokio::test]
async fn candidate_failure_uses_response_fallback_without_changing_the_existing_card() {
    let bodies = feedback(ApprovalCandidateOutcome::Failed).await;
    assert_eq!(bodies[0]["user"], "U_APPROVER");
    assert_eq!(
        bodies[0]["markdown_text"],
        "We couldn’t verify your response. Please try again."
    );
}
