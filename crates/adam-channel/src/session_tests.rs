//! Cases ported 1:1 from eve `channel/session.test.ts`. The file's `@ts-expect-error` checks
//! (fixed-session `respond` input contract, non-public `caller` routing) are compile-time in
//! Rust: `respond` takes `Vec<InputResponse>` and `SessionDeliveryOptions` has no `caller`.

use std::sync::Arc;

use adam_context::keys::{
    AUTH_KEY, CONTINUATION_HOOK_TOKENS_KEY, CONTINUATION_TOKEN_KEY, INITIATOR_AUTH_KEY,
    SESSION_ID_KEY,
};
use adam_context::{ContextContainer, share};
use adam_protocol::{
    CancelCommand, CancelTurnResult, InputResponse, SessionAuthContext, SessionCallback,
    TurnPolicy, read_client_context,
};
use serde_json::json;

use super::*;
use crate::testing::RecordingRuntime;

fn runtime() -> Arc<RecordingRuntime> {
    Arc::new(RecordingRuntime::default())
}

fn session_commands(runtime: &RecordingRuntime) -> Vec<(String, serde_json::Value)> {
    runtime.session_commands.lock().clone()
}

fn auth(principal_id: &str, authenticator: &str, principal_type: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: authenticator.to_string(),
        issuer: None,
        principal_id: principal_id.to_string(),
        principal_type: principal_type.to_string(),
        subject: None,
    }
}

// createSession#cancel

#[tokio::test]
async fn cancels_this_sessions_turn_by_session_id() {
    let runtime = runtime();
    let session = create_session("sess_1", runtime.clone(), SessionHandleMetadata::default());

    let result = session.cancel(CancelCommand::default()).await.unwrap();

    assert_eq!(
        result,
        CancelTurnResult::Accepted {
            session_id: "sess_1".to_string()
        }
    );
    assert_eq!(
        session_commands(&runtime),
        vec![("sess_1".to_string(), json!({ "kind": "cancel" }))]
    );
}

#[tokio::test]
async fn forwards_the_turn_guard_and_owned_task_scope() {
    let runtime = runtime();
    let session = create_session("sess_1", runtime.clone(), SessionHandleMetadata::default());

    session
        .cancel(CancelCommand {
            tasks: Some(true),
            turn_id: Some("turn_2".to_string()),
            task_id: None,
        })
        .await
        .unwrap();

    assert_eq!(
        session_commands(&runtime),
        vec![(
            "sess_1".to_string(),
            json!({ "kind": "cancel", "tasks": true, "turnId": "turn_2" })
        )]
    );
}

#[tokio::test]
async fn is_available_on_sessions_returned_by_attach_session() {
    let runtime = runtime();
    let session =
        create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default())("sess_2");

    let result = session.cancel(CancelCommand::default()).await.unwrap();

    assert_eq!(
        result,
        CancelTurnResult::Accepted {
            session_id: "sess_2".to_string()
        }
    );
    assert_eq!(
        session_commands(&runtime),
        vec![("sess_2".to_string(), json!({ "kind": "cancel" }))]
    );
}

// fixed session operations

#[tokio::test]
async fn dispatches_ephemeral_context_separately_from_durable_channel_context() {
    let runtime = runtime();
    let session = create_session("sess_1", runtime.clone(), SessionHandleMetadata::default());

    session
        .send(
            "hello",
            SessionSendOptions {
                delivery: SessionDeliveryOptions {
                    context: Some(vec!["durable".to_string()]),
                    client_context: Some(vec!["ephemeral".to_string()]),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let commands = session_commands(&runtime);
    assert_eq!(commands.len(), 1);
    let (session_id, command) = &commands[0];
    assert_eq!(session_id, "sess_1");
    assert_eq!(command["kind"], "send");
    assert_eq!(command["auth"], serde_json::Value::Null);
    assert_eq!(command["turnPolicy"], "steer");
    assert!(command.get("requestId").is_none(), "{command}");
    let payload = command["payload"].as_object().unwrap();
    assert_eq!(payload["context"], json!(["durable"]));
    assert_eq!(payload["message"], "hello");
    assert_eq!(
        read_client_context(payload),
        Some(vec!["ephemeral".to_string()])
    );
}

#[tokio::test]
async fn keeps_the_session_turn_policy_out_of_channel_delivery_metadata() {
    let runtime = runtime();
    let session = create_session(
        "sess_1",
        runtime.clone(),
        SessionHandleMetadata {
            channel_kind: Some("channel:slack".to_string()),
            channel_name: Some("slack".to_string()),
            request_id: Some("req_1".to_string()),
            turn_policy: Some(TurnPolicy::Queue),
            ..Default::default()
        },
    );

    session
        .send("hello", SessionSendOptions::with_auth(None))
        .await
        .unwrap();

    let (_, command) = &session_commands(&runtime)[0];
    let delivery = command["delivery"].as_object().unwrap();
    assert_eq!(delivery["channelKind"], "channel:slack");
    assert_eq!(delivery["channelName"], "slack");
    assert_eq!(delivery["requestId"], "req_1");
    assert!(!delivery.contains_key("turnPolicy"), "{command}");
    assert_eq!(command["turnPolicy"], "queue");
}

#[tokio::test]
async fn dispatches_every_operation_through_the_stable_session_id() {
    let runtime = runtime();
    let session = create_attach_session_fn(
        runtime.clone(),
        SessionHandleMetadata {
            request_id: Some("req_1".to_string()),
            ..Default::default()
        },
    )("sess_1");

    session
        .send("hello", SessionSendOptions::with_auth(None))
        .await
        .unwrap();
    session
        .respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: "request_1".to_string(),
                text: None,
            }],
            SessionRespondOptions::default(),
        )
        .await
        .unwrap();
    session.compact().await.unwrap();
    session.clear().await.unwrap();
    session.end(Some("fresh start".to_string())).await.unwrap();
    session
        .reset(Some("fresh start".to_string()))
        .await
        .unwrap();

    let commands = session_commands(&runtime);
    assert!(commands.iter().all(|(id, _)| id == "sess_1"));
    let commands: Vec<_> = commands.into_iter().map(|(_, command)| command).collect();
    assert_eq!(
        commands,
        vec![
            json!({
                "auth": null,
                "kind": "send",
                "payload": { "message": "hello" },
                "requestId": "req_1",
                "turnPolicy": "steer",
            }),
            json!({
                "auth": null,
                "kind": "send",
                "payload": { "inputResponses": [{ "optionId": "approve", "requestId": "request_1" }] },
                "requestId": "req_1",
            }),
            json!({ "kind": "compact" }),
            json!({ "kind": "clear" }),
            json!({ "kind": "reset", "reason": "fresh start" }),
            json!({ "kind": "reset", "reason": "fresh start" }),
        ]
    );
}

#[tokio::test]
async fn maps_the_public_callback_abstraction_onto_internal_turn_routing() {
    let runtime = runtime();
    let session = create_session("sess_1", runtime.clone(), SessionHandleMetadata::default());
    let callback = SessionCallback {
        call_id: "call_1".to_string(),
        subagent_name: "research".to_string(),
        task_id: None,
        token: "callback-token".to_string(),
        url: "https://caller.example.com/eve/v1/callback/callback-token".to_string(),
    };

    session
        .send(
            "continue",
            SessionSendOptions {
                delivery: SessionDeliveryOptions {
                    callback: Some(callback.clone()),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let (_, command) = &session_commands(&runtime)[0];
    assert_eq!(
        command,
        &json!({
            "auth": null,
            "caller": {
                "callId": "call_1",
                "replyTo": { "kind": "callback", "token": callback.token, "url": callback.url },
                "subagentName": "research",
            },
            "kind": "send",
            "payload": { "message": "continue" },
            "turnPolicy": "steer",
        })
    );
}

// buildSessionHandle

#[test]
fn exposes_session_id_continuation_token_auth_from_the_live_accessor() {
    let mut container = ContextContainer::new();
    container.set(&SESSION_ID_KEY, "sess-123".to_string());
    container.set(&CONTINUATION_TOKEN_KEY, "slack:C1:T1".to_string());
    container.set(&AUTH_KEY, Some(auth("U1", "slack", "user")));
    container.set(&INITIATOR_AUTH_KEY, Some(auth("eve:app", "app", "runtime")));

    let session = build_session_handle(share(container));

    assert_eq!(session.id(), "sess-123");
    assert_eq!(session.continuation().unwrap().token, "C1:T1");
    let session_auth = session.auth();
    assert_eq!(session_auth.current.unwrap().principal_id, "U1");
    assert_eq!(session_auth.initiator.unwrap().principal_id, "eve:app");
}

#[test]
fn reflects_later_writes_via_getter_access() {
    let ctx = share(ContextContainer::new());
    let session = build_session_handle(ctx.clone());

    assert!(session.continuation().is_none());
    ctx.lock()
        .set(&CONTINUATION_TOKEN_KEY, "slack:C1:T1".to_string());
    assert_eq!(session.continuation().unwrap().token, "C1:T1");
}

#[test]
fn namespaces_the_channel_local_token_on_continuation_alias() {
    let mut container = ContextContainer::new();
    container.set(&CONTINUATION_TOKEN_KEY, "slack:C1:".to_string());
    let ctx = share(container);
    let session = build_session_handle(ctx.clone());

    session.continuation().unwrap().alias("C1:T1").unwrap();

    assert_eq!(
        ctx.lock().get(&CONTINUATION_TOKEN_KEY).unwrap(),
        "slack:C1:T1"
    );
}

#[test]
fn round_trips_the_exposed_channel_local_token_through_continuation_alias() {
    let mut container = ContextContainer::new();
    container.set(&CONTINUATION_TOKEN_KEY, "slack:C1:T1".to_string());
    let ctx = share(container);
    let session = build_session_handle(ctx.clone());

    let continuation = session.continuation().unwrap();
    continuation.alias(&continuation.token.clone()).unwrap();

    assert_eq!(
        ctx.lock().get(&CONTINUATION_TOKEN_KEY).unwrap(),
        "slack:C1:T1"
    );
}

#[test]
fn records_every_distinct_continuation_address_without_duplicating_redundant_aliases() {
    let mut container = ContextContainer::new();
    container.set(&CONTINUATION_TOKEN_KEY, "slack:C1:T1".to_string());
    let ctx = share(container);
    let session = build_session_handle(ctx.clone());

    // A redundant alias is a no-op: nothing is written, so no hook set is recorded either
    // (eve counts zero `ctx.set` calls).
    session.continuation().unwrap().alias("C1:T1").unwrap();
    assert!(ctx.lock().get(&CONTINUATION_HOOK_TOKENS_KEY).is_none());
    assert_eq!(
        ctx.lock().get(&CONTINUATION_TOKEN_KEY).unwrap(),
        "slack:C1:T1"
    );

    session.continuation().unwrap().alias("C1:T2").unwrap();
    session.continuation().unwrap().alias("C1:T3").unwrap();
    session.continuation().unwrap().alias("C1:T2").unwrap();

    let guard = ctx.lock();
    assert_eq!(guard.get(&CONTINUATION_TOKEN_KEY).unwrap(), "slack:C1:T2");
    assert_eq!(
        guard.get(&CONTINUATION_HOOK_TOKENS_KEY).unwrap(),
        &vec![
            "slack:C1:T1".to_string(),
            "slack:C1:T2".to_string(),
            "slack:C1:T3".to_string(),
        ]
    );
}

#[test]
fn throws_clearly_when_no_namespaced_placeholder_token_exists() {
    let session = build_session_handle(share(ContextContainer::new()));

    assert!(session.continuation().is_none());
}

/// "passes an explicit task policy through a fixed-session send".
#[tokio::test]
async fn passes_an_explicit_task_policy_through_a_fixed_session_send() {
    let runtime = runtime();
    create_session("sess_1", runtime.clone(), SessionHandleMetadata::default())
        .send(
            "Report when ready",
            SessionSendOptions {
                task_delivery_policy: Some(adam_protocol::TaskDeliveryPolicy::Auto),
                ..SessionSendOptions::with_auth(None)
            },
        )
        .await
        .unwrap();
    let commands = session_commands(&runtime);
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].0, "sess_1");
    assert_eq!(commands[0].1["taskDeliveryPolicy"], "auto");
}
