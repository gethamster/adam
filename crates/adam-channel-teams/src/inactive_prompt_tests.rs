//! Native Teams message/invoke admission and Connector retirement controls.
use super::*;
use adam_channel::adapter::ChannelBoundaryError;
use adam_channel::inactive_prompt::{INACTIVE_PROMPT_LABEL, INACTIVE_REQUEST_NOTICE};
use adam_channel::testing::{SendOutcome, WaitUntilCollector, route_args};
use adam_protocol::SessionSendCommandResult;

fn inactive_activity(service_url: &str, invoke: bool, prompt: bool) -> Value {
    let mut input = json!({
        "kind":"tool-approval", "requestId":"REQ", "optionId":"approve", "replyToActivityId":"THREAD_ROOT"
    });
    if prompt {
        input["prompt"] = json!("Ship release?");
    }
    let mut raw = if invoke {
        invoke_activity(service_url, input)
    } else {
        let mut raw = message_activity(service_url, "channel");
        set(&mut raw, "entities", json!([]));
        set(&mut raw, "text", json!(""));
        set(&mut raw, "value", json!({"eve_input":input}));
        raw
    };
    set(&mut raw, "replyToId", json!("APPROVAL_CARD"));
    set(
        &mut raw,
        "from",
        json!({"aadObjectId":"AAD_APPROVER", "id":"APPROVER", "name":"Ada"}),
    );
    raw
}

#[tokio::test]
async fn inactive_teams_message_and_invoke_retire_controls_without_attributing_an_answer() {
    for invoke in [false, true] {
        for prompt in [false, true] {
            let server = connector("APPROVAL_CARD").await;
            let channel = teams_channel(TeamsChannelConfig {
                credentials: Some(credentials()),
                ..Default::default()
            });
            let raw = inactive_activity(&server.uri(), invoke, prompt);
            let (response, runtime) =
                fire_post_with(&channel, &raw, RecordingRuntime::unowned()).await;
            if invoke {
                let body: Value = response.body_json().unwrap();
                assert_eq!(body["statusCode"], 200);
                assert_eq!(body["value"], INACTIVE_REQUEST_NOTICE);
            } else {
                assert_eq!(response.status, StatusCode::OK);
            }
            assert!(runtime.created.lock().is_empty());
            let sends = runtime.sends();
            assert_eq!(sends.len(), 1);
            assert_eq!(sends[0].0, "teams:TENANT:CONV:THREAD_ROOT");
            assert_eq!(sends[0].1["auth"]["subject"], "AAD_APPROVER");
            assert_eq!(
                sends[0].1["payload"]["state"]["approvalResponderAccounts"]["teams:TENANT:APPROVER"]
                    ["id"],
                "APPROVER"
            );
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].method, Method::PUT);
            assert!(
                requests[0]
                    .url
                    .path()
                    .ends_with("/activities/APPROVAL_CARD")
            );
            let update: Value = serde_json::from_slice(&requests[0].body).unwrap();
            assert_eq!(update["text"], INACTIVE_PROMPT_LABEL);
            let card = &update["attachments"][0]["content"];
            assert!(card.get("actions").is_none());
            let rendered = card.to_string();
            assert_eq!(rendered.contains("Ship release?"), prompt);
            assert!(!rendered.contains("Answered:"));
            assert!(!rendered.contains("APPROVER"));
            assert!(!rendered.contains("optionId"));
        }
    }
}

#[tokio::test]
async fn inactive_teams_invoke_feedback_does_not_wait_for_card_retirement() {
    let server = connector("APPROVAL_CARD").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let runtime = Arc::new(RecordingRuntime::unowned());
    let collector = WaitUntilCollector::default();
    let request = ChannelRequest::new(
        Method::POST,
        url::Url::parse("https://eve.test/eve/v1/teams").unwrap(),
    )
    .with_body(serde_json::to_vec(&inactive_activity(&server.uri(), true, true)).unwrap());
    let route = channel
        .routes
        .iter()
        .find_map(|route| match route {
            adam_channel::routes::RouteDefinition::Http(route)
                if route.method == adam_channel::ChannelMethod::Post =>
            {
                Some(route)
            }
            _ => None,
        })
        .unwrap();
    let response = (route.handler)(
        request,
        route_args(&channel, "teams", runtime.clone(), &collector),
    )
    .await
    .unwrap();
    let body: Value = response.body_json().unwrap();
    assert_eq!(body["value"], INACTIVE_REQUEST_NOTICE);
    assert_eq!(
        runtime.sends().len(),
        1,
        "native admission must settle before feedback"
    );
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "retirement was scheduled, not awaited by invoke"
    );
    collector.drain().await;
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn inactive_teams_controls_remain_for_retryable_unknown_critical_and_unauthorized_answers() {
    let cases: [SendOutcome; 5] = [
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
        let server = connector("APPROVAL_CARD").await;
        let channel = teams_channel(TeamsChannelConfig {
            credentials: Some(credentials()),
            ..Default::default()
        });
        let (response, runtime) = fire_post_with(
            &channel,
            &inactive_activity(&server.uri(), true, true),
            RecordingRuntime {
                send_outcome: Some(outcome),
                ..Default::default()
            },
        )
        .await;
        let body: Value = response.body_json().unwrap();
        assert_eq!(body["value"], "Answer received.");
        assert_eq!(runtime.sends().len(), 1);
        assert!(runtime.created.lock().is_empty());
        assert!(server.received_requests().await.unwrap().is_empty());
    }
    let server = connector("APPROVAL_CARD").await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        on_input_response: Some(Arc::new(|_, _| Box::pin(async { Ok(None) }))),
        ..Default::default()
    });
    let (_, runtime) = fire_post_with(
        &channel,
        &inactive_activity(&server.uri(), true, true),
        RecordingRuntime::unowned(),
    )
    .await;
    assert!(runtime.sends().is_empty());
    assert!(runtime.created.lock().is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn inactive_teams_invoke_still_reports_inactive_when_the_card_edit_fails() {
    let server = ConnectorServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let channel = teams_channel(TeamsChannelConfig {
        credentials: Some(credentials()),
        ..Default::default()
    });
    let (response, runtime) = fire_post_with(
        &channel,
        &inactive_activity(&server.uri(), true, true),
        RecordingRuntime::unowned(),
    )
    .await;
    let body: Value = response.body_json().unwrap();
    assert_eq!(body["value"], INACTIVE_REQUEST_NOTICE);
    assert_eq!(runtime.sends().len(), 1);
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
