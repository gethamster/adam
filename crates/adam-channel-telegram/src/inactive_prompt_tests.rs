//! Verified Telegram callbacks keep the presser's identity and native admission outcome.
use super::*;
use adam_channel::adapter::ChannelBoundaryError;
use adam_channel::inactive_prompt::{INACTIVE_PROMPT_LABEL, INACTIVE_REQUEST_NOTICE};
use wiremock::matchers::path;

fn inactive_callback(with_text: bool) -> JsonValue {
    let mut body = json!({"callback_query":{
        "id":"CB_APPROVE", "data":"eve:0", "from":{"id":42,"is_bot":false,"username":"approver"},
        "message":{"message_id":55, "message_thread_id":7,
            "from":{"id":99,"is_bot":true}, "chat":{"id":-1001,"type":"supergroup","title":"Release"},
            "reply_markup":{"inline_keyboard":[[{"text":"Approve","callback_data":"eve:0"}]]}}
    }});
    if with_text {
        body["callback_query"]["message"]["text"] = json!("Ship release?");
    }
    body
}

#[tokio::test]
async fn inactive_telegram_callback_retires_keyboard_and_acknowledges_only_once_as_inactive() {
    for with_text in [false, true] {
        let server = fake_telegram().await;
        let channel = telegram_channel(config(&server));
        let fired = fire_request_with(
            &channel,
            signed_request(&inactive_callback(with_text), SECRET),
            RecordingRuntime {
                unowned: true,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(fired.status, StatusCode::OK);
        assert!(fired.created.is_empty());
        assert_eq!(fired.sends.len(), 1);
        let send = &fired.sends[0].1;
        assert_eq!(send["auth"]["principalId"], "telegram:-1001:42");
        assert_eq!(send["auth"]["issuer"], "telegram:-1001");
        assert_eq!(send["auth"]["attributes"]["user_id"], "42");
        assert_eq!(send["auth"]["attributes"]["message_thread_id"], "7");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        let acknowledgements: Vec<_> = requests
            .iter()
            .filter(|r| r.url.path().ends_with("/answerCallbackQuery"))
            .collect();
        assert_eq!(acknowledgements.len(), 1);
        let ack: JsonValue = serde_json::from_slice(&acknowledgements[0].body).unwrap();
        assert_eq!(ack["callback_query_id"], "CB_APPROVE");
        assert_eq!(ack["text"], INACTIVE_REQUEST_NOTICE);
        let edit = requests
            .iter()
            .find(|r| {
                r.url.path().ends_with(if with_text {
                    "/editMessageText"
                } else {
                    "/editMessageReplyMarkup"
                })
            })
            .unwrap();
        let edit: JsonValue = serde_json::from_slice(&edit.body).unwrap();
        assert_eq!(edit["chat_id"], "-1001");
        assert_eq!(edit["message_id"], 55);
        assert_eq!(edit["reply_markup"], json!({"inline_keyboard":[]}));
        if with_text {
            assert_eq!(
                edit["text"],
                format!("Ship release?\n\n{INACTIVE_PROMPT_LABEL}")
            );
        }
    }
}

#[tokio::test]
async fn inactive_telegram_controls_remain_for_retryable_unknown_and_critical_delivery_errors() {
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
        let server = fake_telegram().await;
        let channel = telegram_channel(config(&server));
        let fired = fire_request_with(
            &channel,
            signed_request(&inactive_callback(true), SECRET),
            RecordingRuntime {
                send_outcome: Some(outcome),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(fired.sends.len(), 1);
        assert!(fired.created.is_empty());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].url.path().ends_with("/answerCallbackQuery"));
        let ack: JsonValue = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(ack["text"], "Answer received.");
    }
}

#[tokio::test]
async fn inactive_telegram_edit_and_ack_failures_do_not_retry_the_answer_or_skip_the_other_call() {
    for failed in [
        "/botbot-token/editMessageText",
        "/botbot-token/answerCallbackQuery",
    ] {
        let server = fake_telegram().await;
        Mock::given(path(failed))
            .respond_with(ResponseTemplate::new(500))
            .with_priority(1)
            .mount(&server)
            .await;
        let channel = telegram_channel(config(&server));
        let fired = fire_request_with(
            &channel,
            signed_request(&inactive_callback(true), SECRET),
            RecordingRuntime {
                unowned: true,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(fired.sends.len(), 1);
        assert!(fired.created.is_empty());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests
                .iter()
                .any(|r| r.url.path().ends_with("/answerCallbackQuery"))
        );
        assert!(
            requests
                .iter()
                .any(|r| r.url.path().ends_with("/editMessageText"))
        );
    }
}

#[tokio::test]
async fn inactive_telegram_unverified_callback_cannot_deliver_or_retire_controls() {
    let server = fake_telegram().await;
    let channel = telegram_channel(config(&server));
    let fired = fire_request_with(
        &channel,
        signed_request(&inactive_callback(true), "wrong-secret"),
        RecordingRuntime {
            unowned: true,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(fired.status, StatusCode::UNAUTHORIZED);
    assert!(fired.sends.is_empty());
    assert!(fired.created.is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
}
