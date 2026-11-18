//! Behavioral evidence for Chat #1052's installation-bound credential use. These tests drive
//! overlapping signed webhook handlers, not a simulated credential context. Durable runtime
//! admission and cancellation remain a separate qualification surface.

use std::sync::Arc;

use serde_json::json;
use tokio::sync::Barrier;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::api::SlackBotToken;
use crate::slack_channel::{SlackChannelConfig, SlackChannelCredentials, slack_channel};
use crate::testing::{
    SIGNING_SECRET, fire_post, fixed_clock, signed_event_request, test_transport,
};

#[tokio::test]
async fn overlapping_signed_installations_retain_their_own_credentials_after_await() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "ok": true, "ts": "1800000000.000999", "channel": "C_SHARED"
        })))
        .mount(&server)
        .await;
    let gate = Arc::new(Barrier::new(2));
    let channel = slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::provider(|context| {
                match context.team_id.as_deref() {
                    Some("T_A") => Ok("xoxb-local-A".to_string()),
                    Some("T_B") => Ok("xoxb-local-B".to_string()),
                    _ => Err("missing verified installation".into()),
                }
            })),
            signing_secret: Some(SIGNING_SECRET.into()),
            webhook_verifier: None,
        },
        transport: test_transport(&server),
        clock: fixed_clock(),
        on_message: Some(Arc::new(move |ctx, message| {
            let gate = gate.clone();
            Box::pin(async move {
                // Both credential bindings must exist before either performs HTTP. In
                // upstream's former ALS queue path this was where A could drain B with A's
                // credentials; native handles must keep the original immutable binding.
                gate.wait().await;
                assert_eq!(ctx.slack.team_id(), Some("T_A"));
                assert_eq!(
                    message.installation_team_id.as_deref(),
                    Some(message.text.as_str())
                );
                let expected_token = format!("action-{}", message.text);
                assert_eq!(
                    message.action_token.as_deref(),
                    Some(expected_token.as_str())
                );
                ctx.slack
                    .request("users.info", json!({"user": message.text}))
                    .await?;
                tokio::task::yield_now().await;
                ctx.thread.post(message.text).await?;
                Ok(None)
            })
        })),
        ..Default::default()
    });
    let body = |installation: &str| {
        json!({
            "type": "event_callback",
            "team_id": "T_A",
            "event_id": format!("event-{installation}"),
            "authorizations": [{"is_bot": true, "team_id": installation, "user_id": "U_BOT"}],
            "event": {
                "type": "message", "team": "T_A", "channel": "C_SHARED",
                "channel_type": "channel", "user": "U_ACTOR", "text": installation,
                "action_token": format!("action-{installation}"),
                "thread_ts": "1800000000.000100", "ts": "1800000000.000200"
            }
        })
        .to_string()
    };
    let (a, b) = tokio::join!(
        fire_post(&channel, signed_event_request(&body("T_A"))),
        fire_post(&channel, signed_event_request(&body("T_B")))
    );
    assert_eq!(a.response.status, 200);
    assert_eq!(b.response.status, 200);
    let requests = server.received_requests().await.unwrap();
    for operation in ["users.info", "chat.postMessage"] {
        let matches: Vec<_> = requests
            .iter()
            .filter(|request| request.url.path() == format!("/api/{operation}"))
            .collect();
        assert_eq!(matches.len(), 2, "{operation}");
        for request in matches {
            assert!(!String::from_utf8_lossy(&request.body).contains("action-T_"));
            let payload: std::collections::HashMap<_, _> =
                url::form_urlencoded::parse(&request.body)
                    .into_owned()
                    .collect();
            let installation = payload
                .get("user")
                .or_else(|| payload.get("text"))
                .or_else(|| payload.get("markdown_text"))
                .expect("user or posted message text")
                .as_str();
            let expected = match installation {
                "T_A" => "Bearer xoxb-local-A",
                "T_B" => "Bearer xoxb-local-B",
                _ => panic!("unexpected installation payload"),
            };
            assert_eq!(request.headers.get("authorization").unwrap(), expected);
        }
    }
}
