//! `describe("eveChannel — onMessage")`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel_eve::{EveChannelInput, EveMessageResult, default_eve_auth};
use adam_protocol::{SessionCommandResult, SessionSendCommandResult, UserContent};
use http::StatusCode;
use serde_json::json;

use crate::support::{
    Harness, Scripted, accepted_auth, assert_matches, body_json, error_of, none_input,
    override_auth, returning,
};

fn imported_history() -> Vec<adam_protocol::SessionHistoryMessage> {
    vec![adam_protocol::SessionHistoryMessage {
        id: Some("app-history".into()),
        role: adam_protocol::SessionHistoryRole::User,
        text: "authorized history".into(),
    }]
}

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn client_context(payload: &serde_json::Value) -> Option<Vec<String>> {
    adam_protocol::read_client_context(payload.as_object().unwrap())
}

/// "runs after auth on create requests and keeps returned context durable"
#[tokio::test]
async fn runs_after_auth_on_create_requests_and_keeps_returned_context_durable() {
    let calls = counter();
    let input = EveChannelInput::new(vec![returning(accepted_auth())]).on_message({
        let calls = calls.clone();
        move |ctx, message| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                assert_eq!(ctx.eve.caller, Some(accepted_auth()));
                assert_eq!(default_eve_auth(&ctx), Some(accepted_auth()));
                assert_eq!(ctx.eve.session_id, None);
                assert_eq!(
                    ctx.eve.request.url.as_str(),
                    "https://example.com/eve/v1/session"
                );
                assert_eq!(message, UserContent::text("What word is selected?"));
                Ok(EveMessageResult {
                    history: Some(imported_history()),
                    auth: default_eve_auth(&ctx),
                    context: Some(vec!["Authenticated caller profile: enterprise".into()]),
                    title: Some("HTTP run".into()),
                })
            }
        }
    });
    let harness = Harness::new(input);
    let response = harness
        .create(json!({ "clientContext": "selection: jazz", "message": "What word is selected?" }))
        .await;

    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let created = harness.created();
    assert_eq!(created.len(), 1);
    let run = &created[0];
    assert_eq!(run.input.history, Some(imported_history()));
    assert_eq!(
        run.input.message,
        Some(UserContent::text("What word is selected?"))
    );
    assert_eq!(
        run.input.context,
        Some(vec!["Authenticated caller profile: enterprise".to_string()])
    );
    assert_eq!(
        run.input.client_context,
        Some(vec!["Client context:\nselection: jazz".to_string()])
    );
    assert_eq!(run.auth, Some(accepted_auth()));
    assert_eq!(run.title.as_deref(), Some("HTTP run"));
}

/// "passes first-message auth, context, and title to a prewarmed session"
#[tokio::test]
async fn passes_first_message_auth_context_and_title_to_a_prewarmed_session() {
    let input = EveChannelInput::new(vec![returning(accepted_auth())]).on_message(|_, _| async {
        Ok(EveMessageResult {
            history: Some(imported_history()),
            auth: Some(override_auth()),
            context: Some(vec!["first context".into()]),
            title: Some("First chat".into()),
        })
    });
    let harness = Harness::new(input);
    let response = harness
        .continue_session(json!({ "message": "Hello" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.send_json();
    assert_eq!(sends.len(), 1);
    assert_matches(
        &sends[0],
        &json!({
            "auth": serde_json::to_value(override_auth()).unwrap(),
            "payload": { "message": "Hello", "context": ["first context"], "history": serde_json::to_value(imported_history()).unwrap() },
            "title": "First chat",
        }),
    );
}

/// "uses auth returned from onMessage for create requests"
#[tokio::test]
async fn uses_auth_returned_from_onmessage_for_create_requests() {
    let input = EveChannelInput::new(vec![returning(accepted_auth())]).on_message(|_, _| async {
        Ok(EveMessageResult {
            history: None,
            auth: Some(override_auth()),
            context: Some(vec!["override context".into()]),
            title: None,
        })
    });
    let harness = Harness::new(input);
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let created = harness.created();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].input.message, Some(UserContent::text("hi")));
    assert_eq!(
        created[0].input.context,
        Some(vec!["override context".to_string()])
    );
    assert_eq!(created[0].input.client_context, None);
    assert_eq!(created[0].input.output_schema, None);
    assert_eq!(created[0].auth, Some(override_auth()));
}

/// "keeps route authentication separate from onMessage session auth"
#[tokio::test]
async fn keeps_route_authentication_separate_from_onmessage_session_auth() {
    let input = EveChannelInput::new(vec![returning(accepted_auth())]).on_message(|_, _| async {
        Ok(EveMessageResult {
            history: None,
            auth: None,
            context: Some(vec!["anonymous session projection".into()]),
            title: None,
        })
    });
    let harness = Harness::new(input);
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_eq!(run.auth, None);
    assert_eq!(run.audience_auth, Some(Some(accepted_auth())));
}

/// "does not run onMessage when auth rejects"
#[tokio::test]
async fn does_not_run_onmessage_when_auth_rejects() {
    let calls = counter();
    let input = EveChannelInput::new(Vec::new()).on_message({
        let calls = calls.clone();
        move |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(EveMessageResult {
                    history: None,
                    context: Some(vec!["never".into()]),
                    ..Default::default()
                })
            }
        }
    });
    let harness = Harness::new(input);
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(harness.created().is_empty());
}

// "rejects an invalid null onMessage result instead of returning an empty success" is
// unrepresentable: `on_message` must return an `EveMessageResult`, so a `null` result cannot be
// produced. The failure path it guards is covered by the throwing-handler case below.

/// "allows onMessage to dispatch with an empty context array"
#[tokio::test]
async fn allows_onmessage_to_dispatch_with_an_empty_context_array() {
    let input = none_input().on_message(|_, _| async {
        Ok(EveMessageResult {
            history: None,
            auth: None,
            context: Some(Vec::new()),
            title: None,
        })
    });
    let harness = Harness::new(input);
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let created = harness.created();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].input.message, Some(UserContent::text("hi")));
    assert_eq!(created[0].input.context, Some(Vec::new()));
    assert_eq!(created[0].auth, None);
}

/// "returns 500 without dispatching when onMessage throws"
#[tokio::test]
async fn returns_500_without_dispatching_when_onmessage_throws() {
    let input = none_input().on_message(|_, _| async { Err("lookup failed".into()) });
    let harness = Harness::new(input);
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(harness.created().is_empty());
    assert_matches(
        &body_json(&response),
        &json!({ "error": "onMessage handler failed.", "ok": false }),
    );
}

/// "rejects combined messages and input responses on continue requests"
#[tokio::test]
async fn rejects_combined_messages_and_input_responses_on_continue_requests() {
    let calls = counter();
    let input = EveChannelInput::new(vec![returning(accepted_auth())]).on_message({
        let calls = calls.clone();
        move |ctx, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                Ok(EveMessageResult {
                    history: None,
                    auth: default_eve_auth(&ctx),
                    context: Some(vec!["Authenticated continuation context".into()]),
                    title: None,
                })
            }
        }
    });
    let harness = Harness::new(input);
    let response = harness
        .continue_session(json!({
            "clientContext": "approval modal open",
            "inputResponses": [{ "requestId": "req-1", "optionId": "approve" }],
            "message": "yes please",
        }))
        .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(harness.runtime.commands().is_empty());
}

/// "does not run onMessage for inputResponses-only continue requests"
#[tokio::test]
async fn does_not_run_onmessage_for_inputresponses_only_continue_requests() {
    let calls = counter();
    let input = EveChannelInput::new(vec![returning(accepted_auth())]).on_message({
        let calls = calls.clone();
        move |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(EveMessageResult {
                    history: None,
                    auth: Some(override_auth()),
                    context: Some(vec!["never".into()]),
                    title: None,
                })
            }
        }
    });
    let harness = Harness::new(input);
    let response = harness
        .continue_session(json!({
            "inputResponses": [{ "requestId": "req-1", "optionId": "cancel" }],
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let sends = harness.runtime.send_json();
    assert_eq!(sends.len(), 1);
    assert_matches(
        &sends[0],
        &json!({
            "auth": serde_json::to_value(accepted_auth()).unwrap(),
            "payload": { "inputResponses": [{ "requestId": "req-1", "optionId": "cancel" }] },
        }),
    );
    assert!(sends[0]["payload"].get("message").is_none());
}

/// "passes validated continuation callback metadata through the public session API"
#[tokio::test]
async fn passes_validated_continuation_callback_metadata_through_the_public_session_api() {
    let harness = Harness::new(none_input());
    let response = harness
        .continue_session(json!({
            "callback": {
                "callId": "call-2",
                "subagentName": "research",
                "taskId": "task-2",
                "token": "tok123",
                "url": "https://caller.example.com/eve/v1/callback/tok123",
            },
            "message": "follow up",
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(
        sends[0].payload.message,
        Some(UserContent::text("follow up"))
    );
    let caller = serde_json::to_value(sends[0].caller.as_ref().expect("callback caller")).unwrap();
    assert_matches(
        &caller,
        &json!({
            "callId": "call-2",
            "subagentName": "research",
            "taskId": "task-2",
            "replyTo": {
                "token": "tok123",
                "url": "https://caller.example.com/eve/v1/callback/tok123",
            },
        }),
    );
}

/// "rejects invalid callback metadata on continuation requests"
#[tokio::test]
async fn rejects_invalid_callback_metadata_on_continuation_requests() {
    let harness = Harness::new(none_input());
    let response = harness
        .continue_session(json!({
            "callback": {
                "callId": "call-2",
                "subagentName": "research",
                "token": "tok123",
                "url": "https://caller.example.com/eve/v1/callback/other",
            },
            "message": "follow up",
        }))
        .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(harness.runtime.commands().is_empty());
}

/// "exposes a retryable code while the session inbox is starting"
#[tokio::test]
async fn exposes_a_retryable_code_while_the_session_inbox_is_starting() {
    let harness = Harness::new(none_input());
    harness
        .runtime
        .script(Scripted::Result(SessionCommandResult::Send(
            SessionSendCommandResult::SessionNotActive {
                retryable: Some(true),
            },
        )));
    let response = harness
        .continue_session(json!({ "message": "Hello" }))
        .await;
    assert_eq!(response.status, StatusCode::CONFLICT);
    assert_eq!(
        body_json(&response),
        json!({
            "code": "session_not_ready",
            "error": "The session is not ready to accept messages yet.",
            "ok": false,
        })
    );
}

/// "returns session_not_active instead of starting a replacement session"
#[tokio::test]
async fn returns_session_not_active_instead_of_starting_a_replacement_session() {
    let harness = Harness::new(none_input());
    harness
        .runtime
        .script(Scripted::Result(SessionCommandResult::Send(
            SessionSendCommandResult::SessionNotActive { retryable: None },
        )));
    let response = harness
        .continue_session(json!({ "message": "follow up" }))
        .await;
    assert_eq!(response.status, StatusCode::CONFLICT);
    assert_eq!(
        body_json(&response),
        json!({
            "code": "session_not_active",
            "error": "The session is no longer active.",
            "ok": false,
        })
    );
    assert!(harness.created().is_empty());
    let _ = error_of(&response);
}

/// Continuation payload helpers shared with the HITL cases.
pub(crate) fn payload_client_context(send: &serde_json::Value) -> Option<Vec<String>> {
    client_context(&send["payload"])
}

#[tokio::test]
async fn invalid_server_history_refuses_before_creating_or_dispatching_work() {
    let input =
        EveChannelInput::new(vec![returning(accepted_auth())]).on_message(|ctx, _| async move {
            Ok(EveMessageResult {
                auth: default_eve_auth(&ctx),
                history: Some(vec![adam_protocol::SessionHistoryMessage {
                    id: None,
                    role: adam_protocol::SessionHistoryRole::User,
                    text: " ".into(),
                }]),
                ..Default::default()
            })
        });
    let h = Harness::new(input);
    assert_eq!(
        h.create(json!({"message":"hello"})).await.status,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert!(h.created().is_empty());
    assert_eq!(
        h.continue_session(json!({"message":"hello"})).await.status,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert!(h.runtime.send_json().is_empty());
}
