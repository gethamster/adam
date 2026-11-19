//! Signed approval callbacks retire controls only after native inactive admission.
use super::*;
use crate::testing::{FakeRuntime, fire_post_with_runtime};
use adam_channel::adapter::ChannelBoundaryError;
use adam_channel::inactive_prompt::{INACTIVE_PROMPT_LABEL, INACTIVE_REQUEST_NOTICE};
use adam_protocol::SessionSendCommandResult;
use pretty_assertions::assert_eq;
use wiremock::matchers::path;

type Outcome = fn() -> Result<SessionSendCommandResult, crate::BoxError>;

fn card_payload() -> JsonValue {
    let mut payload = hitl_button_payload("U_APPROVER");
    payload["app_installed_team_id"] = json!("T_INSTALLATION");
    payload["user"]["team_id"] = json!("T_ACTOR");
    payload["message"]["blocks"] = json!([
        {"type":"card", "title":{"type":"plain_text","text":"Ship release?"},
         "actions":[{"type":"button", "action_id":format!("{HITL_ACTION_PREFIX}tool-approval:approval_abc123:button:0"),
            "text":{"type":"plain_text","text":"Approve"},"value":"approve"}]},
        {"type":"card", "title":{"type":"plain_text","text":"Other request"},
         "actions":[{"type":"button","action_id":"other","text":{"type":"plain_text","text":"Keep"}}]}
    ]);
    payload
}

#[tokio::test]
async fn inactive_slack_button_retires_only_clicked_controls_and_notifies_actual_presser_privately()
{
    let server = slack_server().await;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let mut cfg = config(&server);
    cfg.credentials.bot_token = Some(recording_token(observed.clone()));
    let channel = slack_channel(cfg);
    let payload = card_payload();
    let fired = fire_post(&channel, signed_interaction_request(&payload)).await;
    assert_eq!(fired.response.status, http::StatusCode::OK);
    assert!(fired.runtime.create_calls.lock().is_empty());
    {
        let sends = fired.runtime.dispatch_calls.lock();
        assert_eq!(sends.len(), 1);
        let SessionCommand::Send(send) = &sends[0].1 else {
            panic!("send")
        };
        assert_eq!(
            send.auth.clone().flatten().unwrap().principal_id,
            "slack:T_INSTALLATION:U_APPROVER"
        );
        assert_eq!(
            send.payload.state.as_ref().unwrap()["slackUsersByPrincipal"],
            json!({"slack:T_INSTALLATION:U_APPROVER":"U_APPROVER"})
        );
    }
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    let update = requests
        .iter()
        .find(|r| r.url.path() == "/api/chat.update")
        .unwrap();
    let update: JsonValue = serde_json::from_slice(&update.body).unwrap();
    assert_eq!(update["channel"], "C01");
    assert_eq!(update["ts"], "1700000000.000010");
    assert_eq!(update["text"], INACTIVE_PROMPT_LABEL);
    assert!(update["blocks"][0].get("actions").is_none());
    assert_eq!(update["blocks"][1], payload["message"]["blocks"][1]);
    let rendered = update["blocks"][0].to_string();
    assert!(rendered.contains("Ship release?"));
    assert!(rendered.contains(INACTIVE_PROMPT_LABEL));
    assert!(!rendered.contains("U_APPROVER"));
    assert!(!rendered.contains("Answered:"));
    let notice = requests
        .iter()
        .find(|r| r.url.path() == "/api/chat.postEphemeral")
        .unwrap();
    let notice = crate::api_encoding::decode_slack_api_body(
        std::str::from_utf8(&notice.body).unwrap(),
        Some("application/x-www-form-urlencoded"),
    );
    assert_eq!(notice["user"], "U_APPROVER");
    assert_eq!(notice["channel"], "C01");
    assert_eq!(notice["thread_ts"], "1700000000.000001");
    assert_eq!(notice["markdown_text"], INACTIVE_REQUEST_NOTICE);
    assert_eq!(observed.lock().len(), 2);
    assert!(
        observed
            .lock()
            .iter()
            .all(|context| context.team_id.as_deref() == Some("T_INSTALLATION"))
    );
}

#[tokio::test]
async fn inactive_slack_freeform_retires_physical_card_and_keeps_attempted_answer_private() {
    let server = slack_server().await;
    let channel = slack_channel(config(&server));
    let metadata = json!({
        "channelId":"C_TARGET", "continuationToken":"C_TARGET:1700000000.000001",
        "installationTeamId":"T_INSTALLATION", "messageChannelId":"C_PRIVATE",
        "messageTs":"CARD", "threadTs":"1700000000.000001", "requestId":"REQ"
    });
    let fired = fire_post(&channel, signed_interaction_request(&json!({
        "type":"view_submission", "team":{"id":"T_ACTOR"},
        "user":{"id":"U_ANSWERER", "team_id":"T_ACTOR"},
        "view":{"callback_id":crate::hitl::HITL_FREEFORM_MODAL_CALLBACK_ID,
            "private_metadata":metadata.to_string(), "state":{"values":{
                crate::hitl::HITL_FREEFORM_MODAL_BLOCK_ID:{crate::hitl::HITL_FREEFORM_MODAL_ACTION_ID:{"value":"private draft"}}
            }}}
    }))).await;
    assert!(fired.runtime.create_calls.lock().is_empty());
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    let update = requests
        .iter()
        .find(|r| r.url.path() == "/api/chat.update")
        .unwrap();
    let update: JsonValue = serde_json::from_slice(&update.body).unwrap();
    assert_eq!(update["channel"], "C_PRIVATE");
    assert_eq!(update["ts"], "CARD");
    assert_eq!(update["text"], INACTIVE_PROMPT_LABEL);
    assert!(!update.to_string().contains("private draft"));
    let notice = requests
        .iter()
        .find(|r| r.url.path() == "/api/chat.postEphemeral")
        .unwrap();
    let notice = crate::api_encoding::decode_slack_api_body(
        std::str::from_utf8(&notice.body).unwrap(),
        Some("application/x-www-form-urlencoded"),
    );
    assert_eq!(notice["channel"], "C_PRIVATE");
    assert_eq!(notice["user"], "U_ANSWERER");
    assert!(notice["thread_ts"].as_str().unwrap_or_default().is_empty());
    assert_eq!(notice["markdown_text"], INACTIVE_REQUEST_NOTICE);
}

#[tokio::test]
async fn inactive_slack_controls_are_preserved_for_retryable_unknown_and_critical_failures() {
    let cases: [Outcome; 5] = [
        || {
            Ok(SessionSendCommandResult::SessionNotActive {
                retryable: Some(true),
            })
        },
        || {
            Err("Cannot deliver inputResponses — the target session was not found via continuation token.".into())
        },
        || Err(r#"{"name":"SessionNotActiveError","retryable":false}"#.into()),
        || {
            Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "session storage unavailable",
            )))
        },
        || {
            Err(Box::new(ChannelBoundaryError::new(
                "Required cleanup failed.",
            )))
        },
    ];
    for outcome in cases {
        let server = slack_server().await;
        let channel = slack_channel(config(&server));
        let fired = fire_post_with_runtime(
            &channel,
            signed_interaction_request(&card_payload()),
            Arc::new(FakeRuntime::with_send_outcome(outcome)),
        )
        .await;
        assert_eq!(fired.runtime.dispatch_calls.lock().len(), 1);
        assert!(fired.runtime.create_calls.lock().is_empty());
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "unknown admission must not retire or attribute an answer"
        );
    }
}

#[tokio::test]
async fn inactive_slack_edit_or_notice_failure_does_not_suppress_the_other_or_retry_the_answer() {
    for failed in ["/api/chat.update", "/api/chat.postEphemeral"] {
        let server = slack_server().await;
        Mock::given(path(failed))
            .respond_with(ResponseTemplate::new(500))
            .with_priority(1)
            .mount(&server)
            .await;
        let channel = slack_channel(config(&server));
        let fired = fire_post(&channel, signed_interaction_request(&card_payload())).await;
        assert_eq!(fired.runtime.dispatch_calls.lock().len(), 1);
        assert!(fired.runtime.create_calls.lock().is_empty());
        let requests = server.received_requests().await.unwrap();
        assert!(requests.iter().any(|r| r.url.path() == "/api/chat.update"));
        assert!(
            requests
                .iter()
                .any(|r| r.url.path() == "/api/chat.postEphemeral")
        );
    }
}
