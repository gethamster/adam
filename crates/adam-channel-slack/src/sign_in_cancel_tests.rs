//! Signed private controls keep cancellation admission separate from prompt retirement.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use adam_channel::adapter::ChannelBoundaryError;
use adam_channel::inactive_prompt::SessionNotActiveError;
use adam_protocol::{CancelTurnResult, JsonValue, SessionCommand};
use serde_json::json;
use tracing::instrument::WithSubscriber;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

use crate::sign_in_cancel::{ACTION_ID, Target};
use crate::slack_channel::{SlackChannelConfig, SlackChannelCredentials, slack_channel};
use crate::testing::{
    FakeRuntime, SIGNING_SECRET, fire_post_with_runtime, fixed_clock, signed_interaction_request,
    test_transport,
};

type Outcome = fn() -> Result<CancelTurnResult, crate::BoxError>;

struct Warnings(Arc<AtomicUsize>);
impl tracing::Subscriber for Warnings {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::WARN {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn payload(response_url: Option<String>) -> JsonValue {
    // A private prompt's payload need not contain the original public thread metadata.
    json!({"type":"block_actions", "user":{"id":"U_OWNER"},
        "actions":[{"action_id":ACTION_ID, "value":json!({"channelId":"C_ORIGINAL", "threadTs":"1.2", "turnId":"held-original"}).to_string()}],
        "response_url":response_url})
}

fn config(server: &MockServer, custom: Arc<AtomicUsize>) -> SlackChannelConfig {
    let mut transport = test_transport(server);
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::AUTHORIZATION,
        http::HeaderValue::from_static("Bearer private-default-token"),
    );
    transport.client = reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap();
    SlackChannelConfig {
        credentials: SlackChannelCredentials {
            bot_token: Some("private-test-bot-token".into()),
            signing_secret: Some(SIGNING_SECRET.into()),
            ..Default::default()
        },
        transport,
        clock: fixed_clock(),
        on_interaction: Some(Arc::new(move |_, _| {
            custom.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })),
        ..Default::default()
    }
}

#[tokio::test]
async fn signed_signin_cancel_deletes_only_after_accepted_or_authoritative_inactive_admission() {
    let cases: [(Outcome, bool); 7] = [
        (
            || {
                Ok(CancelTurnResult::Accepted {
                    session_id: "original-session".into(),
                })
            },
            true,
        ),
        (|| Ok(CancelTurnResult::NoActiveTurn), true),
        (|| Err(Box::new(SessionNotActiveError::new(false))), true),
        (|| Err(Box::new(SessionNotActiveError::new(true))), false),
        (|| Err("runtime unavailable".into()), false),
        (
            || {
                Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "storage unavailable",
                )))
            },
            false,
        ),
        (
            || {
                Err(Box::new(ChannelBoundaryError::new(
                    "Required cleanup failed.",
                )))
            },
            false,
        ),
    ];
    for (outcome, deletes) in cases {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/private-response"))
            .respond_with(ResponseTemplate::new(200).set_body_string("ok"))
            .mount(&server)
            .await;
        let custom = Arc::new(AtomicUsize::new(0));
        let channel = slack_channel(config(&server, custom.clone()));
        let runtime = Arc::new(FakeRuntime::with_cancel_outcome(outcome));
        let mut click = payload(Some(format!("{}/private-response", server.uri())));
        click["channel"] = json!({"id":"D_OUTER_PRIVATE_PROMPT"});
        click["message"] = json!({"ts":"9.9"});
        let fired = fire_post_with_runtime(
            &channel,
            signed_interaction_request(&click),
            runtime.clone(),
        )
        .await;
        assert_eq!(fired.response.status, http::StatusCode::OK);
        assert!(runtime.create_calls.lock().is_empty());
        assert_eq!(custom.load(Ordering::SeqCst), 0);
        {
            let dispatch = runtime.dispatch_calls.lock();
            assert_eq!(dispatch.len(), 1);
            assert_eq!(dispatch[0].0, "slack:C_ORIGINAL:1.2");
            let SessionCommand::Cancel(command) = &dispatch[0].1 else {
                panic!("exact cancel command")
            };
            assert_eq!(command.turn_id.as_deref(), Some("held-original"));
            assert_ne!(command.tasks, Some(true));
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), usize::from(deletes));
        for request in requests {
            assert_eq!(
                serde_json::from_slice::<JsonValue>(&request.body).unwrap(),
                json!({"delete_original":true})
            );
            assert!(request.headers.get("authorization").is_none());
            assert!(
                request
                    .headers
                    .get("content-type")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("application/json")
            );
        }
        // Dispatch acknowledgement is intentionally not a Session retirement assertion.
    }
}

#[tokio::test]
async fn absent_response_url_still_cancels_and_delete_refusal_does_not_redispatch() {
    for status in [None, Some(404), Some(503)] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status.unwrap_or(200)))
            .mount(&server)
            .await;
        let custom = Arc::new(AtomicUsize::new(0));
        let channel = slack_channel(config(&server, custom));
        let runtime = Arc::new(FakeRuntime::with_cancel_outcome(|| {
            Ok(CancelTurnResult::NoActiveTurn)
        }));
        let warnings = Arc::new(AtomicUsize::new(0));
        fire_post_with_runtime(
            &channel,
            signed_interaction_request(&payload(
                status.map(|_| format!("{}/private-response", server.uri())),
            )),
            runtime.clone(),
        )
        .with_subscriber(Warnings(warnings.clone()))
        .await;
        assert_eq!(runtime.dispatch_calls.lock().len(), 1);
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            usize::from(status.is_some())
        );
        assert_eq!(
            warnings.load(Ordering::SeqCst),
            usize::from(status.is_some())
        );
    }
}

#[tokio::test]
async fn malformed_or_unsupported_reserved_targets_never_cancel_or_reach_authored_hooks() {
    let server = MockServer::start().await;
    let custom = Arc::new(AtomicUsize::new(0));
    let channel = slack_channel(config(&server, custom.clone()));
    for value in [
        JsonValue::Null,
        json!("{"),
        json!(json!({"channelId":"C", "threadTs":"1", "turnId":""}).to_string()),
        json!(json!({"channelId":"C", "codeChannel":true,"turnId":"held"}).to_string()),
    ] {
        let runtime = Arc::new(FakeRuntime::default());
        let mut click = payload(Some(format!("{}/private-response", server.uri())));
        click["actions"][0]["value"] = value;
        click["channel"] = json!({"id":"C"});
        click["message"] = json!({"ts":"1"});
        fire_post_with_runtime(
            &channel,
            signed_interaction_request(&click),
            runtime.clone(),
        )
        .await;
        assert!(runtime.dispatch_calls.lock().is_empty());
        assert!(runtime.create_calls.lock().is_empty());
    }
    assert_eq!(custom.load(Ordering::SeqCst), 0);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn signed_malformed_target_components_cannot_alias_another_continuation_pair() {
    let server = MockServer::start().await;
    let custom = Arc::new(AtomicUsize::new(0));
    let channel = slack_channel(config(&server, custom.clone()));
    let targets = [
        json!({"channelId":"C_ORIGINAL:1","threadTs":"2","turnId":"held-original"}),
        json!({"channelId":"C_ORIGINAL","threadTs":"1:2","turnId":"held-original"}),
        json!({"channelId":"C_ORIGINAL\n","threadTs":"1.2","turnId":"held-original"}),
        json!({"channelId":"C_ORIGINAL","threadTs":"1.2\u{7f}","turnId":"held-original"}),
        json!({"channelId":"C_ORIGINAL","threadTs":"1.2","turnId":"held\u{0}original"}),
        json!({"channelId":" ","threadTs":"1.2","turnId":"held-original"}),
        json!({"channelId":"C".repeat(257),"threadTs":"1.2","turnId":"held-original"}),
        json!({"channelId":"C_ORIGINAL","threadTs":"1".repeat(65),"turnId":"held-original"}),
        json!({"channelId":"C_ORIGINAL","threadTs":"1.2","turnId":"t".repeat(257)}),
        json!({"channelId":"C_ORIGINAL","threadTs":"1.2","turnId":"held-original","extra":"x".repeat(1025)}),
    ];
    for target in targets {
        let runtime = Arc::new(FakeRuntime::default());
        let mut click = payload(Some(format!("{}/must-not-delete", server.uri())));
        click["actions"][0]["value"] = json!(target.to_string());
        click["channel"] = json!({"id":"D_OTHER"});
        click["message"] = json!({"ts":"9.9"});
        fire_post_with_runtime(
            &channel,
            signed_interaction_request(&click),
            runtime.clone(),
        )
        .await;
        assert!(runtime.dispatch_calls.lock().is_empty());
        assert!(runtime.create_calls.lock().is_empty());
    }
    assert_eq!(custom.load(Ordering::SeqCst), 0);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[test]
fn private_renderer_adds_exact_thread_and_turn_without_changing_signin_link_or_code() {
    let blocks = crate::connections::build_auth_ephemeral_blocks_for_turn(
        "Example",
        "https://idp.example/signin",
        Some("PRIVATE-CODE"),
        Target {
            channel_id: "C_ORIGINAL".into(),
            thread_ts: "1.2".into(),
            turn_id: "held-original".into(),
        },
    );
    assert!(blocks[0].to_string().contains("PRIVATE-CODE"));
    let buttons = blocks[1]["elements"].as_array().unwrap();
    assert_eq!(buttons[0]["url"], "https://idp.example/signin");
    assert_eq!(buttons[1]["action_id"], ACTION_ID);
    assert_eq!(
        serde_json::from_str::<JsonValue>(buttons[1]["value"].as_str().unwrap()).unwrap(),
        json!({"channelId":"C_ORIGINAL","threadTs":"1.2","turnId":"held-original"})
    );
}

#[tokio::test]
async fn unsigned_cancel_cannot_dispatch_or_delete_private_prompt() {
    let server = MockServer::start().await;
    let channel = slack_channel(config(&server, Arc::new(AtomicUsize::new(0))));
    let runtime = Arc::new(FakeRuntime::with_cancel_outcome(|| {
        Ok(CancelTurnResult::NoActiveTurn)
    }));
    let mut request =
        signed_interaction_request(&payload(Some(format!("{}/private-response", server.uri()))));
    request.headers.insert(
        "x-slack-signature",
        http::HeaderValue::from_static("v0=invalid"),
    );
    fire_post_with_runtime(&channel, request, runtime.clone()).await;
    assert!(runtime.dispatch_calls.lock().is_empty());
    assert!(runtime.create_calls.lock().is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn private_delete_rejects_url_userinfo_and_does_not_follow_redirects() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/redirect"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("location", format!("{}/must-not-follow", server.uri())),
        )
        .mount(&server)
        .await;
    let channel = slack_channel(config(&server, Arc::new(AtomicUsize::new(0))));
    for suffix in ["userinfo", "redirect"] {
        let response_url = if suffix == "userinfo" {
            server
                .uri()
                .replacen("http://", "http://private-user:private-password@", 1)
        } else {
            format!("{}/redirect", server.uri())
        };
        let warnings = Arc::new(AtomicUsize::new(0));
        let runtime = Arc::new(FakeRuntime::with_cancel_outcome(|| {
            Ok(CancelTurnResult::NoActiveTurn)
        }));
        fire_post_with_runtime(
            &channel,
            signed_interaction_request(&payload(Some(response_url))),
            runtime.clone(),
        )
        .with_subscriber(Warnings(warnings.clone()))
        .await;
        assert_eq!(runtime.dispatch_calls.lock().len(), 1);
        assert_eq!(warnings.load(Ordering::SeqCst), 1);
    }
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].url.path(), "/redirect");
    assert!(requests[0].headers.get("authorization").is_none());
}
