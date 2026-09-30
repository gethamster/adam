//! Port of eve's `public/channels/eve-session-routes.test.ts`: `describe("eve ID-addressed
//! session routes")`, on the same [`Harness`] as the `eve.test.ts` port (the recording
//! `RouteSessionCreator` stands in for eve's `createSession` mock, [`MockRuntime`] for the
//! fixed `Session` handle). Each test's doc comment quotes the eve title it ports; `it.each`
//! rows run as a loop inside one test.
//!
//! eve's `parentTraceContext` carries `isRemote: true`; adam's `SessionTraceContext` has no such
//! field because every route-supplied parent context is remote by construction, so those
//! assertions compare the trace id, span id and flags.
//!
//! [`MockRuntime`]: crate::support::MockRuntime

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::forwarded_principal::trusted_forwarders;
use adam_channel::http::ChannelRequest;
use adam_channel_eve::EveMessageResult;
use adam_protocol::baggage::write_forwarded_parent_session_baggage;
use adam_protocol::{
    CancelCommand, CancelTurnResult, RunMode, SessionCommand, SessionCommandResult, SessionParent,
    SessionSendCommandResult, SessionTraceContext, SessionTurn,
};
use http::{Method, StatusCode};
use serde_json::{Value as JsonValue, json};

use crate::support::{Harness, SESSION_ID, Scripted, body_json, json_request, none_input};

const CREATE_URL: &str = "https://eve.test/eve/v1/session";

fn traceparent(span: char) -> String {
    format!("00-{}-{}-01", "1".repeat(32), span.to_string().repeat(16))
}

fn callback() -> JsonValue {
    json!({
        "callId": "call-1",
        "subagentName": "research",
        "token": "tok123",
        "url": "https://caller.example.com/eve/v1/callback/tok123",
    })
}

fn create_request(body: &JsonValue, headers: &[(&'static str, &str)]) -> ChannelRequest {
    headers.iter().fold(
        json_request(CREATE_URL, &body.to_string()),
        |request, (name, value)| request.with_header(name, value),
    )
}

async fn post_create(
    harness: &Harness,
    request: ChannelRequest,
) -> adam_channel::http::ChannelResponse {
    harness.fire(Method::POST, "/eve/v1/session", request).await
}

/// The trace id / span id / flags of a created session's parent trace context.
fn trace_of(context: &Option<SessionTraceContext>) -> Option<(String, String, u32)> {
    context
        .as_ref()
        .map(|c| (c.trace_id.clone(), c.span_id.clone(), c.trace_flags))
}

fn remote(span: char) -> Option<(String, String, u32)> {
    Some(("1".repeat(32), span.to_string().repeat(16), 1))
}

fn accepted() -> JsonValue {
    json!({ "ok": true, "sessionId": SESSION_ID, "status": "accepted" })
}

/// "creates and parks a conversation %s" (without a request body; with an empty JSON object)
#[tokio::test]
async fn creates_and_parks_a_conversation() {
    for body in [None, Some("{}")] {
        let calls = Arc::new(AtomicUsize::new(0));
        let input = none_input().on_message({
            let calls = calls.clone();
            move |_, _message| {
                calls.fetch_add(1, Ordering::SeqCst);
                async move { Ok(EveMessageResult::default()) }
            }
        });
        let harness = Harness::new(input);
        let request = match body {
            None => ChannelRequest::new(Method::POST, CREATE_URL.parse().unwrap()),
            Some(body) => json_request(CREATE_URL, body),
        };
        let response = post_create(&harness, request).await;
        assert_eq!(response.status, StatusCode::ACCEPTED, "{body:?}");
        assert_eq!(body_json(&response), accepted());
        assert_eq!(calls.load(Ordering::SeqCst), 0, "{body:?}");
        let created = harness.created();
        assert_eq!(created.len(), 1);
        let created = &created[0];
        assert_eq!(
            created.capabilities.as_ref().map(|c| c.request_input),
            Some(Some(true))
        );
        assert_eq!(created.input.context, None);
        assert_eq!(created.input.message, None);
        assert_eq!(created.input.output_schema, None);
        assert_eq!(created.mode, RunMode::Conversation);
    }
}

/// "rejects %s when creating a session" (malformed JSON; a non-object JSON value)
#[tokio::test]
async fn rejects_malformed_bodies_when_creating_a_session() {
    for body in ["{", "[]"] {
        let harness = Harness::new(none_input());
        let response = post_create(&harness, json_request(CREATE_URL, body)).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{body}");
        assert!(harness.created().is_empty());
    }
}

/// "creates a session without a continuation token"
#[tokio::test]
async fn creates_a_session_without_a_continuation_token() {
    let harness = Harness::new(none_input());
    let response = post_create(
        &harness,
        create_request(
            &json!({ "message": "hello" }),
            &[("traceparent", &traceparent('2'))],
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(body_json(&response), accepted());
    let created = harness.created();
    assert_eq!(created[0].parent_trace_context, None);
    assert_eq!(created[0].continuation_token, None);

    let rejected = post_create(
        &harness,
        create_request(
            &json!({ "continuationToken": "wrun_B", "message": "redirect" }),
            &[],
        ),
    )
    .await;
    assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
    assert_eq!(harness.created().len(), 1);
}

/// "continues a remote-agent trace for callback sessions"
#[tokio::test]
async fn continues_a_remote_agent_trace_for_callback_sessions() {
    let harness = Harness::new(none_input());
    let response = post_create(
        &harness,
        create_request(
            &json!({ "callback": callback(), "message": "hello", "mode": "conversation" }),
            &[("traceparent", &traceparent('2'))],
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        trace_of(&harness.created()[0].parent_trace_context),
        remote('2')
    );
}

/// "preserves the dispatch caller when the transport trace advances through ingress"
#[tokio::test]
async fn preserves_the_dispatch_caller_when_the_transport_trace_advances_through_ingress() {
    let harness = Harness::new(none_input());
    let tracestate = format!("eve={}", "2".repeat(16));
    let response = post_create(
        &harness,
        create_request(
            &json!({ "callback": callback(), "message": "hello", "mode": "conversation" }),
            &[
                ("tracestate", &tracestate),
                ("traceparent", &traceparent('3')),
            ],
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        trace_of(&harness.created()[0].parent_trace_context),
        remote('2')
    );
}

/// "falls back to transport correlation when the dispatch tracestate entry is malformed"
#[tokio::test]
async fn falls_back_to_transport_correlation_when_the_dispatch_tracestate_entry_is_malformed() {
    let harness = Harness::new(none_input());
    let response = post_create(
        &harness,
        create_request(
            &json!({ "callback": callback(), "message": "hello" }),
            &[
                ("tracestate", "eve=malformed"),
                ("traceparent", &traceparent('3')),
            ],
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        trace_of(&harness.created()[0].parent_trace_context),
        remote('3')
    );
}

/// "accepts trace correlation only with a callback (%s)"
#[tokio::test]
async fn accepts_trace_correlation_only_with_a_callback() {
    for with_callback in [true, false] {
        let forwarder_calls = Arc::new(AtomicUsize::new(0));
        let input = none_input().trusted_forwarders(trusted_forwarders({
            let forwarder_calls = forwarder_calls.clone();
            move |_, _| {
                forwarder_calls.fetch_add(1, Ordering::SeqCst);
                async { Ok(false) }
            }
        }));
        let harness = Harness::new(input);
        let mut body = json!({ "message": "hello" });
        if with_callback {
            body["callback"] = callback();
        }
        let tracestate = format!("eve={}", "3".repeat(16));
        let response = post_create(
            &harness,
            create_request(
                &body,
                &[
                    ("baggage", "eve.conversation.id=original-conversation"),
                    ("tracestate", &tracestate),
                    ("traceparent", &traceparent('2')),
                ],
            ),
        )
        .await;
        assert_eq!(response.status, StatusCode::ACCEPTED, "{with_callback}");
        assert_eq!(body_json(&response), accepted());
        let created = &harness.created()[0];
        assert_eq!(
            created.conversation_id.as_deref(),
            with_callback.then_some("original-conversation"),
        );
        assert_eq!(
            trace_of(&created.parent_trace_context),
            if with_callback { remote('3') } else { None },
        );
        assert_eq!(forwarder_calls.load(Ordering::SeqCst), 0);
    }
}

/// "promotes remote parent lineage only from a trusted forwarder (%s)"
#[tokio::test]
async fn promotes_remote_parent_lineage_only_from_a_trusted_forwarder() {
    let parent = SessionParent {
        call_id: "call-1".into(),
        root_session_id: "root-session".into(),
        session_id: "parent-session".into(),
        turn: SessionTurn {
            id: "turn-1".into(),
            sequence: 2,
        },
    };
    let baggage = write_forwarded_parent_session_baggage(None, Some(&parent))
        .expect("baggage fits")
        .expect("baggage written");
    for trusted in [true, false] {
        let forwarder_calls = Arc::new(AtomicUsize::new(0));
        let input = none_input().trusted_forwarders(trusted_forwarders({
            let forwarder_calls = forwarder_calls.clone();
            move |_, _| {
                forwarder_calls.fetch_add(1, Ordering::SeqCst);
                async move { Ok(trusted) }
            }
        }));
        let harness = Harness::new(input);
        let response = post_create(
            &harness,
            create_request(
                &json!({ "callback": callback(), "message": "hello" }),
                &[("baggage", &baggage)],
            ),
        )
        .await;
        assert_eq!(response.status, StatusCode::ACCEPTED, "{trusted}");
        assert_eq!(forwarder_calls.load(Ordering::SeqCst), 1, "{trusted}");
        assert_eq!(
            harness.created()[0].parent,
            trusted.then(|| parent.clone()),
            "{trusted}"
        );
    }
}

/// "rejects input responses on session creation"
#[tokio::test]
async fn rejects_input_responses_on_session_creation() {
    let harness = Harness::new(none_input());
    let response = post_create(
        &harness,
        create_request(
            &json!({ "inputResponses": [{ "optionId": "approve", "requestId": "request_1" }] }),
            &[],
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body_json(&response),
        json!({
            "error": "'inputResponses' is only accepted for an existing session.",
            "ok": false,
        })
    );
    assert!(harness.created().is_empty());
}

/// "sends directly to the path session ID and rejects token-bearing bodies"
#[tokio::test]
async fn sends_directly_to_the_path_session_id_and_rejects_token_bearing_bodies() {
    let harness = Harness::new(none_input());
    let response = harness
        .continue_session(json!({ "message": "follow-up" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.send_json();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["payload"]["message"], "follow-up");
    assert_eq!(sends[0]["auth"]["authenticator"], "none");
    assert_eq!(harness.runtime.commands()[0].0, SESSION_ID);

    let rejected = harness
        .continue_session(json!({ "continuationToken": "wrun_B", "message": "redirect" }))
        .await;
    assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
    assert_eq!(harness.runtime.sends().len(), 1);
}

/// "returns conflict instead of creating when an exact session is inactive"
#[tokio::test]
async fn returns_conflict_instead_of_creating_when_an_exact_session_is_inactive() {
    let harness = Harness::new(none_input());
    harness
        .runtime
        .script(Scripted::Result(SessionCommandResult::Send(
            SessionSendCommandResult::SessionNotActive { retryable: None },
        )));
    let response = harness.continue_session(json!({ "message": "late" })).await;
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
}

fn command_kind(command: &SessionCommand) -> &'static str {
    match command {
        SessionCommand::Send(_) => "send",
        SessionCommand::Cancel(_) => "cancel",
        SessionCommand::Compact => "compact",
        SessionCommand::Clear => "clear",
        SessionCommand::Reset(_) => "reset",
    }
}

const OPERATIONS: [&str; 4] = ["cancel", "compact", "clear", "reset"];

/// "dispatches %s through the fixed session handle"
#[tokio::test]
async fn dispatches_operations_through_the_fixed_session_handle() {
    for operation in OPERATIONS {
        let harness = Harness::new(none_input());
        let response = harness.control(operation, None).await;
        assert!(
            response.status.is_success(),
            "{operation}: {}",
            response.status
        );
        if operation == "cancel" {
            assert_eq!(response.status, StatusCode::ACCEPTED);
        }
        let commands = harness.runtime.commands();
        assert_eq!(commands.len(), 1, "{operation}");
        assert_eq!(commands[0].0, SESSION_ID);
        assert_eq!(command_kind(&commands[0].1), operation);
    }
}

/// "forwards owned-task cancellation without changing the response"
#[tokio::test]
async fn forwards_owned_task_cancellation_without_changing_the_response() {
    let harness = Harness::new(none_input());
    let request = ChannelRequest::new(
        Method::POST,
        format!("https://eve.test/eve/v1/session/{SESSION_ID}/cancel")
            .parse()
            .unwrap(),
    )
    .with_body(json!({ "tasks": true, "turnId": "turn_1" }).to_string());
    let response = harness
        .fire(Method::POST, "/eve/v1/session/:sessionId/cancel", request)
        .await;
    assert_eq!(
        harness.runtime.commands()[0].1,
        SessionCommand::Cancel(CancelCommand {
            task_id: None,
            tasks: Some(true),
            turn_id: Some("turn_1".into()),
        })
    );
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(body_json(&response), accepted());
}

/// "returns a synchronous inactive cancellation result without a session id"
#[tokio::test]
async fn returns_a_synchronous_inactive_cancellation_result_without_a_session_id() {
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

/// "rejects continuation tokens on the %s route"
#[tokio::test]
async fn rejects_continuation_tokens_on_the_operation_routes() {
    for operation in OPERATIONS {
        let harness = Harness::new(none_input());
        let response = harness
            .control(operation, Some(r#"{"continuationToken":"wrun_B"}"#))
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{operation}");
        assert!(harness.runtime.commands().is_empty(), "{operation}");
    }
}

#[tokio::test]
async fn authenticated_followup_transports_a_stable_delivery_identity_separate_from_tasks() {
    let harness = Harness::new(adam_channel_eve::EveChannelInput::new(vec![
        crate::support::returning(crate::support::accepted_auth()),
    ]));
    for _ in 0..2 {
        let response = harness
            .continue_session(json!({"message":"same work","deliveryId":"browser-operation-1"}))
            .await;
        assert_eq!(body_json(&response)["deliveryId"], "browser-operation-1");
        assert_eq!(response.status, StatusCode::ACCEPTED)
    }
    let commands = harness.runtime.commands();
    let ids: Vec<_> = commands
        .iter()
        .map(|(_, command)| match command {
            SessionCommand::Send(send) => {
                assert!(send.task_delivery_id.is_none());
                send.delivery_id.clone().unwrap()
            }
            _ => panic!("expected send"),
        })
        .collect();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1]);
    assert!(ids[0].starts_with("eve:browser:eve:op:"));
}
#[tokio::test]
async fn delivery_identity_requires_an_authenticated_principal_and_bounded_key() {
    let harness = Harness::new(none_input());
    assert_eq!(
        harness
            .continue_session(json!({"message":"hi","deliveryId":"operation-1"}))
            .await
            .status,
        StatusCode::BAD_REQUEST
    );
    assert!(harness.runtime.commands().is_empty());
    let harness = Harness::new(adam_channel_eve::EveChannelInput::new(vec![
        crate::support::returning(crate::support::accepted_auth()),
    ]));
    for value in [json!(""), json!("x".repeat(129)), json!(false)] {
        assert_eq!(
            harness
                .continue_session(json!({"message":"hi","deliveryId":value}))
                .await
                .status,
            StatusCode::BAD_REQUEST
        )
    }
    assert!(harness.runtime.commands().is_empty());
}
