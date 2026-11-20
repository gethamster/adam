//! Cases ported 1:1 from eve `channel/channel-operations.test.ts`. (The file's compile-time
//! `@ts-expect-error` checks are type-level and have no runtime cases.)

use std::sync::Arc;

use adam_protocol::InputResponse;
use serde_json::json;

use super::*;
use crate::adapter::ChannelAdapter;
use crate::channel_address::ChannelAddressInput;
use crate::testing::RecordingRuntime;

fn operations(runtime: Arc<RecordingRuntime>) -> ChannelReceiveContext {
    create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: ChannelAdapter::bare("slack"),
        channel_name: "slack".to_string(),
        metadata: None,
        runtime,
        turn_policy: None,
    })
}

#[tokio::test]
async fn sends_raw_answer_data_separately_from_the_model_message() {
    let runtime = Arc::new(RecordingRuntime::default());
    (operations(runtime.clone()).from)("thread")
        .unwrap()
        .send(
            "Alice: yes",
            ChannelSendOptions {
                answer_text: Some("yes".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let commands = runtime.commands.lock();
    assert_eq!(commands[0].1["payload"]["message"], "Alice: yes");
    assert_eq!(
        commands[0].1["payload"][adam_protocol::INPUT_TEXT_KEY],
        "yes"
    );
    assert_eq!(commands[0].1["auth"], serde_json::Value::Null);
}

#[tokio::test]
async fn sends_through_a_channel_local_address_without_serializing_operation_options() {
    let runtime = Arc::new(RecordingRuntime::default());
    let ops = operations(runtime.clone());

    let session = (ops.from)("C1:T1")
        .unwrap()
        .send(
            "hello",
            ChannelSendOptions {
                title: Some("Support thread".to_string()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    session.clear().await.unwrap();

    let commands = runtime.commands.lock().clone();
    assert_eq!(commands.len(), 1);
    let (token, command) = &commands[0];
    assert_eq!(token, "slack:C1:T1");
    assert_eq!(command["kind"], "send");
    assert_eq!(command["auth"], serde_json::Value::Null);
    assert_eq!(command["payload"], json!({ "message": "hello" }));
    assert_eq!(command["turnPolicy"], "steer");
    assert!(command.get("title").is_none(), "{command}");
    assert_eq!(
        runtime.session_commands.lock().clone(),
        vec![("session-1".to_string(), json!({ "kind": "clear" }))]
    );
}

#[tokio::test]
async fn carries_an_input_response_state_patch_through_the_durable_delivery() {
    let runtime = Arc::new(RecordingRuntime::default());
    let ops = operations(runtime.clone());

    let mut state = adam_protocol::JsonObject::new();
    state.insert("responder".into(), json!("U_APPROVER"));
    (ops.from)("C1:T1")
        .unwrap()
        .respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: "approval-1".to_string(),
                text: None,
            }],
            ChannelRespondOptions {
                state: Some(state),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let commands = runtime.commands.lock().clone();
    let (token, command) = &commands[0];
    assert_eq!(token, "slack:C1:T1");
    assert_eq!(command["kind"], "send");
    assert_eq!(command["auth"], serde_json::Value::Null);
    assert_eq!(
        command["payload"],
        json!({
            "inputResponses": [{ "optionId": "approve", "requestId": "approval-1" }],
            "state": { "responder": "U_APPROVER" },
        })
    );
    assert!(
        command
            .get("turnPolicy")
            .is_none_or(serde_json::Value::is_null)
    );
}

#[tokio::test]
async fn targets_every_control_operation_by_raw_channel_local_address() {
    let runtime = Arc::new(RecordingRuntime::default());
    let ops = operations(runtime.clone());

    let source = (ops.from)("C1:T1").unwrap();
    source.cancel(Some("turn_1".to_string())).await.unwrap();
    source.compact().await.unwrap();
    source.clear().await.unwrap();
    source.end(Some("fresh start".to_string())).await.unwrap();
    source.reset(Some("fresh start".to_string())).await.unwrap();

    assert_eq!(
        runtime.commands.lock().clone(),
        vec![
            (
                "slack:C1:T1".to_string(),
                json!({ "kind": "cancel", "turnId": "turn_1" })
            ),
            ("slack:C1:T1".to_string(), json!({ "kind": "compact" })),
            ("slack:C1:T1".to_string(), json!({ "kind": "clear" })),
            (
                "slack:C1:T1".to_string(),
                json!({ "kind": "reset", "reason": "fresh start" })
            ),
            (
                "slack:C1:T1".to_string(),
                json!({ "kind": "reset", "reason": "fresh start" })
            ),
        ]
    );
}

#[tokio::test]
async fn resolves_an_address_owner_only_when_explicitly_requested() {
    let runtime = Arc::new(RecordingRuntime {
        resolve_to: Some("sess_2".to_string()),
        ..Default::default()
    });
    let ops = operations(runtime.clone());
    assert!(runtime.resolved.lock().is_empty());

    let session = (ops.resolve_session)("C1:T1").await.unwrap().unwrap();
    session.clear().await.unwrap();

    assert_eq!(
        runtime.resolved.lock().clone(),
        vec!["slack:C1:T1".to_string()]
    );
    assert_eq!(
        runtime.session_commands.lock().clone(),
        vec![("sess_2".to_string(), json!({ "kind": "clear" }))]
    );
}
