//! `describe("eveChannel — continue session HITL (inputResponses)")`, `"… cancel turn"`,
//! `"… reset session"`, `"… compact session"`, and `"… clear session context"`.

use adam_channel_eve::EveChannelInput;
use adam_protocol::{
    CancelTurnResult, ResetSessionResult, SessionCommand, SessionCommandResult,
    SessionMaintenanceResult, SessionSendCommandResult, TurnPolicy, UserContent,
};
use http::StatusCode;
use serde_json::json;

use crate::on_message::payload_client_context;
use crate::support::{Harness, SESSION_ID, Scripted, assert_matches, body_json, none_input};

// ---------------------------------------------------------------------------------------------
// continue session HITL (inputResponses)

/// "returns the server-issued delivery id in an accepted message acknowledgement"
#[tokio::test]
async fn returns_the_server_issued_delivery_id_in_an_accepted_message_acknowledgement() {
    let harness = Harness::new(none_input());
    harness
        .runtime
        .script(Scripted::Result(SessionCommandResult::Send(
            SessionSendCommandResult::Accepted {
                receipt: None,
                session_id: SESSION_ID.into(),
                delivery_id: Some("accepted-delivery".into()),
            },
        )));
    let response = harness
        .continue_session(json!({ "message": "follow-up" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(response.header("x-eve-session-id"), Some(SESSION_ID));
    assert_eq!(
        body_json(&response),
        json!({
            "ok": true,
            "sessionId": SESSION_ID,
            "status": "accepted",
            "deliveryId": "accepted-delivery",
        })
    );
}

#[tokio::test]
async fn accepted_message_receipt_is_independent_of_the_submitted_delivery_id() {
    for (receipt_session, expected) in [(SESSION_ID, true), ("other-child", false)] {
        let harness = Harness::new(EveChannelInput::new(vec![crate::support::returning(
            crate::support::accepted_auth(),
        )]));
        harness
            .runtime
            .script(Scripted::Result(SessionCommandResult::Send(
                SessionSendCommandResult::Accepted {
                    session_id: SESSION_ID.into(),
                    delivery_id: Some("server-delivery".into()),
                    receipt: adam_protocol::AcceptedDeliveryReceipt::new(
                        receipt_session.into(),
                        "committed-inbox-event".into(),
                    ),
                },
            )));
        let response = harness
            .continue_session(json!({
                "inputResponses":[{"requestId":"approval","optionId":"approve"}],
                "deliveryId":"submitted-unadmitted-label",
                "receipt":{"sessionId":SESSION_ID,"receiptId":"forged"},
                "forwardingId":"guessed-private-operation",
                "task":{"authorizationEvents":[{"taskId":"guessed-task","answerReceipts":[{
                    "forwardingId":"guessed-private-operation","receipt":{"sessionId":SESSION_ID,"receiptId":"forged"}
                }]}]}
            }))
            .await;
        assert_eq!(
            response.status,
            StatusCode::ACCEPTED,
            "{:?}",
            body_json(&response)
        );
        let body = body_json(&response);
        assert_eq!(body["deliveryId"], "submitted-unadmitted-label");
        if expected {
            assert_eq!(
                body["receipt"],
                json!({
                    "sessionId":SESSION_ID,"receiptId":"committed-inbox-event"
                })
            );
        } else {
            assert!(body.get("receipt").is_none());
        }
        let sends = harness.runtime.send_json();
        assert_eq!(sends.len(), 1);
        assert!(sends[0]["payload"].get("task").is_none());
        assert!(sends[0].get("forwardingId").is_none());
        assert!(sends[0].get("receipt").is_none());
    }
}

/// "returns a structured 500 when fixed-session delivery fails"
#[tokio::test]
async fn returns_a_structured_500_when_fixed_session_delivery_fails() {
    let harness = Harness::new(none_input());
    harness
        .runtime
        .script(Scripted::Fail("backing store outage"));
    let response = harness
        .continue_session(json!({ "message": "follow-up" }))
        .await;
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_matches(
        &body_json(&response),
        &json!({ "error": "Failed to send the session message.", "ok": false }),
    );
}

/// "converts clientContext on continue-session requests"
#[tokio::test]
async fn converts_clientcontext_on_continue_session_requests() {
    let harness = Harness::new(none_input());
    let response = harness
        .continue_session(
            json!({ "clientContext": "approval modal open", "message": "yes please" }),
        )
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.send_json();
    assert_eq!(sends[0]["payload"]["message"], "yes please");
    assert_eq!(
        payload_client_context(&sends[0]),
        Some(vec!["Client context:\napproval modal open".to_string()])
    );
}

/// "forwards outputSchema with a continue-session message"
#[tokio::test]
async fn forwards_outputschema_with_a_continue_session_message() {
    let harness = Harness::new(none_input());
    let output_schema = json!({
        "properties": { "title": { "type": "string" } },
        "required": ["title"],
        "type": "object",
    });
    let response = harness
        .continue_session(json!({ "message": "Summarize", "outputSchema": output_schema }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.send_json();
    assert_eq!(sends[0]["payload"]["message"], "Summarize");
    assert_eq!(sends[0]["payload"]["outputSchema"], output_schema);
    assert_eq!(sends[0]["auth"]["authenticator"], "none");
}

/// "forwards turnPolicy with a continue-session message"
#[tokio::test]
async fn forwards_turnpolicy_with_a_continue_session_message() {
    let harness = Harness::new(none_input());
    let response = harness
        .continue_session(json!({ "message": "Wait your turn", "turnPolicy": "queue" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.sends();
    assert_eq!(
        sends[0].payload.message,
        Some(UserContent::text("Wait your turn"))
    );
    assert_eq!(sends[0].turn_policy, Some(TurnPolicy::Queue));
}

/// "rejects invalid continue-session clientContext"
#[tokio::test]
async fn rejects_invalid_continue_session_clientcontext() {
    let harness = Harness::new(none_input());
    let response = harness
        .continue_session(json!({ "clientContext": 123, "message": "hi" }))
        .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(harness.runtime.commands().is_empty());
    assert!(
        crate::support::error_of(&response).contains("clientContext"),
        "{}",
        crate::support::error_of(&response)
    );
}

/// "forwards inputResponses without a message"
#[tokio::test]
async fn forwards_inputresponses_without_a_message() {
    let harness = Harness::new(none_input());
    let response = harness
        .continue_session(
            json!({ "inputResponses": [{ "requestId": "req-1", "optionId": "cancel" }] }),
        )
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.send_json();
    assert_eq!(sends.len(), 1);
    assert_eq!(
        sends[0]["payload"]["inputResponses"],
        json!([{ "requestId": "req-1", "optionId": "cancel" }])
    );
    assert!(sends[0]["payload"].get("message").is_none());
}

// ---------------------------------------------------------------------------------------------
// cancel turn

fn cancel_commands(harness: &Harness) -> Vec<(String, Option<String>)> {
    harness
        .runtime
        .commands()
        .into_iter()
        .filter_map(|(session_id, command)| match command {
            SessionCommand::Cancel(cancel) => Some((session_id, cancel.turn_id)),
            _ => None,
        })
        .collect()
}

/// "cancels the current turn with no body and reports 'accepted'"
#[tokio::test]
async fn cancels_the_current_turn_with_no_body_and_reports_accepted() {
    let harness = Harness::new(none_input());
    let response = harness.control("cancel", None).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(response.header("cache-control"), Some("no-store"));
    assert_eq!(
        body_json(&response),
        json!({ "ok": true, "sessionId": SESSION_ID, "status": "accepted" })
    );
    assert_eq!(
        cancel_commands(&harness),
        vec![(SESSION_ID.to_string(), None)]
    );
}

/// "accepts an empty JSON object body"
#[tokio::test]
async fn accepts_an_empty_json_object_body() {
    let harness = Harness::new(none_input());
    let response = harness.control("cancel", Some("{}")).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        cancel_commands(&harness),
        vec![(SESSION_ID.to_string(), None)]
    );
}

/// "forwards the optional turnId guard"
#[tokio::test]
async fn forwards_the_optional_turnid_guard() {
    let harness = Harness::new(none_input());
    let response = harness
        .control("cancel", Some(r#"{"turnId":"turn_2"}"#))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        cancel_commands(&harness),
        vec![(SESSION_ID.to_string(), Some("turn_2".to_string()))]
    );
}

/// "reports 'no_active_turn' as success when nothing is cancellable"
#[tokio::test]
async fn reports_no_active_turn_as_success_when_nothing_is_cancellable() {
    let harness = Harness::new(none_input());
    harness
        .runtime
        .script(Scripted::Result(SessionCommandResult::Cancel(
            CancelTurnResult::NoActiveTurn,
        )));
    let response = harness.control("cancel", None).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        body_json(&response),
        json!({ "ok": true, "status": "no_active_turn" })
    );
}

/// "rejects unauthenticated requests before requesting cancellation"
#[tokio::test]
async fn rejects_unauthenticated_requests_before_requesting_cancellation() {
    let harness = Harness::new(EveChannelInput::new(Vec::new()));
    let response = harness.control("cancel", None).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert!(harness.runtime.commands().is_empty());
}

/// "rejects %s with 400" (cancel)
#[tokio::test]
async fn rejects_malformed_cancel_bodies_with_400() {
    for (description, body) in [
        ("malformed JSON", "not-json"),
        ("a non-object body", "[1,2]"),
        ("a non-string turnId", r#"{"turnId":7}"#),
        ("an empty turnId", r#"{"turnId":""}"#),
    ] {
        let harness = Harness::new(none_input());
        let response = harness.control("cancel", Some(body)).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{description}");
        assert!(harness.runtime.commands().is_empty(), "{description}");
    }
}

/// "returns 500 when the cancellation request fails unexpectedly"
#[tokio::test]
async fn returns_500_when_the_cancellation_request_fails_unexpectedly() {
    let harness = Harness::new(none_input());
    harness
        .runtime
        .script(Scripted::Fail("backing store outage"));
    let response = harness.control("cancel", None).await;
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_matches(
        &body_json(&response),
        &json!({ "error": "Failed to cancel the turn.", "ok": false }),
    );
}

// ---------------------------------------------------------------------------------------------
// reset session

/// "retires the exact session ID and forwards an optional reason"
#[tokio::test]
async fn retires_the_exact_session_id_and_forwards_an_optional_reason() {
    for control in ["end", "reset"] {
        let harness = Harness::new(none_input());
        let response = harness
            .control(control, Some(r#"{"reason":"Start over"}"#))
            .await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.header("cache-control"), Some("no-store"));
        assert_eq!(
            body_json(&response),
            json!({ "ok": true, "previousSessionId": SESSION_ID, "status": "reset" })
        );
        let commands = harness.runtime.commands();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0].0, SESSION_ID);
        assert_eq!(
            serde_json::to_value(&commands[0].1).unwrap()["reason"],
            "Start over"
        );
    }
}

/// "reports an inactive session ID as a successful no-op"
#[tokio::test]
async fn reports_an_inactive_session_id_as_a_successful_no_op() {
    for control in ["end", "reset"] {
        let harness = Harness::new(none_input());
        harness
            .runtime
            .script(Scripted::Result(SessionCommandResult::Reset(
                ResetSessionResult::NoActiveSession,
            )));
        let response = harness.control(control, Some("{}")).await;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            body_json(&response),
            json!({ "ok": true, "status": "no_active_session" })
        );
    }
}

/// Both retirement names authenticate before dispatch.
#[tokio::test]
async fn rejects_unauthenticated_reset_requests() {
    for control in ["end", "reset"] {
        let harness = Harness::new(EveChannelInput::new(Vec::new()));
        let response = harness.control(control, Some("{}")).await;
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        assert!(harness.runtime.commands().is_empty());
    }
}

#[tokio::test]
async fn rejects_malformed_reset_bodies_with_400() {
    for control in ["end", "reset"] {
        for (description, body) in [
            ("an empty reason", r#"{"reason":""}"#),
            ("a non-string reason", r#"{"reason":7}"#),
            ("a continuation token", r#"{"continuationToken":"other"}"#),
            ("an unknown turn", r#"{"turnId":"other-turn"}"#),
            ("a claimed caller", r#"{"auth":{"principalId":"alice"}}"#),
            ("an unknown field", r#"{"extra":true}"#),
            ("a non-object body", r#"["Start over"]"#),
        ] {
            let harness = Harness::new(none_input());
            let response = harness.control(control, Some(body)).await;
            assert_eq!(
                response.status,
                StatusCode::BAD_REQUEST,
                "{control}: {description}"
            );
            assert!(harness.runtime.commands().is_empty(), "{description}");
        }
    }
}

#[tokio::test]
async fn returns_500_when_reset_fails_unexpectedly() {
    for control in ["end", "reset"] {
        let harness = Harness::new(none_input());
        harness
            .runtime
            .script(Scripted::Fail("backing store outage"));
        let response = harness.control(control, Some("{}")).await;
        assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_matches(
            &body_json(&response),
            &json!({ "error": format!("Failed to {control} the session."), "ok": false }),
        );
    }
}

// ---------------------------------------------------------------------------------------------
// compact session / clear session context

async fn queues(control: &str, expected: SessionCommand) {
    let harness = Harness::new(none_input());
    let response = harness.control(control, Some("{}")).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(response.header("cache-control"), Some("no-store"));
    assert_eq!(
        body_json(&response),
        json!({ "ok": true, "sessionId": SESSION_ID, "status": "accepted" })
    );
    let commands = harness.runtime.commands();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].0, SESSION_ID);
    assert_eq!(
        serde_json::to_value(&commands[0].1).unwrap(),
        serde_json::to_value(&expected).unwrap()
    );
}

async fn reports_inactive(control: &str, scripted: SessionCommandResult) {
    let harness = Harness::new(none_input());
    harness.runtime.script(Scripted::Result(scripted));
    let response = harness.control(control, Some("{}")).await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        body_json(&response),
        json!({ "ok": true, "status": "no_active_session" })
    );
}

/// "queues compaction for the exact session ID"
#[tokio::test]
async fn queues_compaction_for_the_exact_session_id() {
    queues("compact", SessionCommand::Compact).await;
}

/// "reports an inactive session ID" (compact)
#[tokio::test]
async fn compact_reports_an_inactive_session_id() {
    reports_inactive(
        "compact",
        SessionCommandResult::Compact(SessionMaintenanceResult::NoActiveSession),
    )
    .await;
}

/// "queues a clear for the exact session ID"
#[tokio::test]
async fn queues_a_clear_for_the_exact_session_id() {
    queues("clear", SessionCommand::Clear).await;
}

/// "reports an inactive session ID" (clear)
#[tokio::test]
async fn clear_reports_an_inactive_session_id() {
    reports_inactive(
        "clear",
        SessionCommandResult::Clear(SessionMaintenanceResult::NoActiveSession),
    )
    .await;
}
