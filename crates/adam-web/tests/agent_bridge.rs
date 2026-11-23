//! Native tests for [`adam_web::agent_bridge`], the target-agnostic glue between
//! `adam_client::eve_agent_store::AgentStore` and the plain, change-notified snapshot the
//! `use_agent` Leptos hook (wasm32-only, see `src/use_agent.rs`) wraps in a signal.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_client::clock::FakeSleeper;
use adam_client::eve_agent_store::EveAgentStoreStatus;
use adam_client::message_reducer_types::MessageRole;
use adam_client::transport::{ScriptedResponse, ScriptedTransport};
use adam_client::types::ClientOptions;
use adam_client::{Client, MessageStreamEvent};
use adam_protocol::user_content::UserContent;
use adam_web::agent_bridge::{AgentBridge, AgentBridgeOptions};

fn client(transport: ScriptedTransport) -> Client {
    Client::with_transport(
        ClientOptions::new("https://agent.example.com"),
        Arc::new(transport),
        Arc::new(FakeSleeper::new()),
    )
}

/// One turn: session create, then a three-event NDJSON stream ending in `session.completed`.
fn single_turn_transport() -> ScriptedTransport {
    ScriptedTransport::with_handler(|request| {
        if request.url.contains("/stream") {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![
                    r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a","deliveryIds":["d0"]}}"#,
                    r#"{"type":"message.completed","data":{"finishReason":"stop","message":"hi","sequence":2,"stepIndex":0,"turnId":"t1"},"meta":{"at":"b","deliveryIds":["d0"]}}"#,
                    r#"{"type":"session.completed","meta":{"at":"c","deliveryIds":["d0"]}}"#,
                ],
            )
        } else {
            ScriptedResponse::json(
                200,
                serde_json::json!({"sessionId": "s1", "deliveryId": "d0"}),
            )
        }
    })
}

#[tokio::test]
async fn send_creates_a_session_and_reaches_ready_once_the_turn_completes() {
    let bridge = AgentBridge::new(&client(single_turn_transport()), AgentBridgeOptions::new())
        .expect("no initial session to attach, so this cannot fail");

    bridge
        .send(UserContent::Text("hi".into()), Default::default())
        .await
        .unwrap();

    let snapshot = bridge.snapshot().await;
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert_eq!(
        snapshot.session.as_ref().map(|s| s.session_id.as_str()),
        Some("s1")
    );
    assert!(
        snapshot
            .data
            .messages
            .iter()
            .any(|m| m.role == MessageRole::Assistant)
    );
}

#[tokio::test]
async fn subscribers_are_notified_as_the_turn_progresses() {
    let bridge = AgentBridge::new(&client(single_turn_transport()), AgentBridgeOptions::new())
        .expect("no initial session to attach, so this cannot fail");
    let notifications = Arc::new(AtomicUsize::new(0));
    let counted = notifications.clone();
    let subscription_id = bridge
        .subscribe(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        })
        .await;

    bridge
        .send(UserContent::Text("hi".into()), Default::default())
        .await
        .unwrap();
    assert!(notifications.load(Ordering::SeqCst) > 0);

    // Unsubscribing stops further notifications from reaching this callback.
    bridge.unsubscribe(subscription_id).await;
    let before = notifications.load(Ordering::SeqCst);
    bridge.reset().await;
    assert_eq!(notifications.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn reset_clears_events_and_projected_data_but_keeps_the_bridge_usable() {
    let bridge = AgentBridge::new(&client(single_turn_transport()), AgentBridgeOptions::new())
        .expect("no initial session to attach, so this cannot fail");
    bridge
        .send(UserContent::Text("hi".into()), Default::default())
        .await
        .unwrap();
    assert!(!bridge.snapshot().await.data.messages.is_empty());

    bridge.reset().await;

    let snapshot = bridge.snapshot().await;
    assert!(snapshot.data.messages.is_empty());
    assert!(snapshot.events.is_empty());
    assert!(snapshot.session.is_none());
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);

    // The store instance is still usable after a reset — a fresh session can be created.
    bridge
        .send(UserContent::Text("again".into()), Default::default())
        .await
        .unwrap();
    assert_eq!(
        bridge.snapshot().await.session.map(|s| s.session_id),
        Some("s1".to_string())
    );
}

#[tokio::test]
async fn cancel_without_an_active_turn_reports_no_active_turn() {
    let bridge = AgentBridge::new(
        &client(ScriptedTransport::empty()),
        AgentBridgeOptions::new(),
    )
    .expect("no initial session to attach, so this cannot fail");
    let result = bridge.cancel().await.unwrap();
    assert_eq!(
        result,
        adam_protocol::command_results::CancelTurnResult::NoActiveTurn
    );
}

#[tokio::test]
async fn initial_events_rehydrate_the_projection_without_any_network_call() {
    let transport = ScriptedTransport::empty();
    let event: MessageStreamEvent = serde_json::from_str(
        r#"{"type":"message.completed","data":{"finishReason":"stop","message":"rehydrated","sequence":1,"stepIndex":0,"turnId":"t0"},"meta":{"at":"a","deliveryIds":["d0"]}}"#,
    )
    .unwrap();

    let bridge = AgentBridge::new(
        &client(transport),
        AgentBridgeOptions {
            initial_session: Some(adam_client::types::ClientSessionState {
                session_id: "s0".into(),
                stream_index: 1,
            }),
            initial_events: vec![event],
            optimistic: true,
        },
    )
    .expect("attach performs no I/O");

    let snapshot = bridge.snapshot().await;
    assert_eq!(
        snapshot.session.map(|s| s.session_id),
        Some("s0".to_string())
    );
    assert!(
        snapshot
            .data
            .messages
            .iter()
            .any(|m| m.role == MessageRole::Assistant)
    );
}

#[tokio::test]
async fn remote_controls_keep_the_bridge_session_and_local_reset_stays_local() {
    let transport = Arc::new(ScriptedTransport::with_handler(|request| {
        if request.url.ends_with("/clear") || request.url.ends_with("/compact") {
            ScriptedResponse::json(
                202,
                serde_json::json!({"ok":true,"status":"accepted","sessionId":"s1"}),
            )
        } else if request.url.ends_with("/end") {
            ScriptedResponse::json(
                200,
                serde_json::json!({"ok":true,"status":"reset","previousSessionId":"s1"}),
            )
        } else if request.url.contains("/stream") {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![r#"{"type":"session.completed","meta":{"id":"terminal","at":"a"}}"#],
            )
        } else {
            panic!("controls must not create a session: {}", request.url);
        }
    }));
    let client = Client::with_transport(
        ClientOptions::new("https://agent.example.com"),
        transport.clone(),
        Arc::new(FakeSleeper::new()),
    );
    let bridge = AgentBridge::new(
        &client,
        AgentBridgeOptions {
            initial_session: Some(adam_client::types::ClientSessionState {
                session_id: "s1".into(),
                stream_index: 0,
            }),
            ..AgentBridgeOptions::new()
        },
    )
    .unwrap();
    let accepted = adam_protocol::command_results::SessionMaintenanceResult::Accepted {
        session_id: "s1".into(),
    };
    assert_eq!(bridge.clear().await.unwrap(), accepted);
    assert_eq!(bridge.compact().await.unwrap(), accepted);
    assert_eq!(
        bridge.end().await.unwrap(),
        adam_protocol::command_results::ResetSessionResult::Reset {
            previous_session_id: "s1".into()
        }
    );
    assert_eq!(bridge.snapshot().await.session.unwrap().session_id, "s1");
    let posts: Vec<_> = transport
        .requests
        .lock()
        .await
        .iter()
        .filter(|request| request.method == adam_client::transport::Method::Post)
        .map(|request| request.url.clone())
        .collect();
    assert_eq!(
        posts,
        [
            "https://agent.example.com/eve/v1/session/s1/clear",
            "https://agent.example.com/eve/v1/session/s1/compact",
            "https://agent.example.com/eve/v1/session/s1/end"
        ]
    );
    bridge.reset().await;
    assert!(bridge.snapshot().await.session.is_none());
    assert_eq!(
        transport
            .requests
            .lock()
            .await
            .iter()
            .filter(|request| request.method == adam_client::transport::Method::Post)
            .count(),
        3
    );
}

#[tokio::test]
async fn bridge_remote_controls_preserve_server_identity_errors() {
    let transport = ScriptedTransport::with_handler(|request| {
        if request.url.contains("/stream") {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![r#"{"type":"session.completed"}"#],
            )
        } else if request.url.ends_with("/reset") {
            ScriptedResponse::json(
                200,
                serde_json::json!({"ok":true,"status":"reset","previousSessionId":"foreign"}),
            )
        } else {
            ScriptedResponse::json(
                202,
                serde_json::json!({"ok":true,"status":"accepted","sessionId":"foreign"}),
            )
        }
    });
    let bridge = AgentBridge::new(
        &client(transport),
        AgentBridgeOptions {
            initial_session: Some(adam_client::types::ClientSessionState {
                session_id: "s1".into(),
                stream_index: 7,
            }),
            ..AgentBridgeOptions::new()
        },
    )
    .unwrap();
    assert!(
        bridge
            .clear()
            .await
            .unwrap_err()
            .to_string()
            .contains("invalid response")
    );
    assert!(
        bridge
            .compact()
            .await
            .unwrap_err()
            .to_string()
            .contains("invalid response")
    );
    assert!(
        bridge
            .end()
            .await
            .unwrap_err()
            .to_string()
            .contains("invalid response")
    );
    assert_eq!(bridge.snapshot().await.session.unwrap().session_id, "s1");
    bridge.reset().await;
}

#[tokio::test]
async fn snapshot_exposes_source_bound_current_work_and_reset_retires_it() {
    use adam_client::session_utils::WaitingOn;
    let events = vec![
        serde_json::json!({"type":"turn.started","data":{"sequence":0,"turnId":"owner"}}),
        serde_json::json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"pending-call","toolName":"work","input":{}}],"sequence":0,"stepIndex":0,"turnId":"owner"}}),
        serde_json::json!({"type":"step.completed","data":{"finishReason":"tool-calls","sequence":0,"stepIndex":0,"turnId":"owner"}}),
    ].into_iter().map(|event| serde_json::from_value(event).unwrap()).collect();
    let bridge = AgentBridge::new(
        &client(ScriptedTransport::empty()),
        AgentBridgeOptions {
            initial_events: events,
            ..AgentBridgeOptions::new()
        },
    )
    .unwrap();
    let snapshot = bridge.snapshot().await;
    assert_eq!(snapshot.work.waiting, Some(WaitingOn::Work));
    assert_eq!(snapshot.work.runtime_calls[0].call_id, "pending-call");
    bridge.reset().await;
    assert_eq!(bridge.snapshot().await.work.turn_id, None);
}
