//! Snippets for `docs/guides/client/continuations.md`.
//!
//! Ported from eve's `client/client-session.ts` (`ClientSession`/`ClientSessionState`). adam
//! uses one durable session ID for messages, controls, and streams, exactly like eve; a
//! `ClientSession` adds a local `stream_index` cursor so reconnects do not replay events already
//! consumed by that handle.

use std::sync::Arc;

use adam_client::client::Client;
use adam_client::clock::TokioSleeper;
use adam_client::transport::{ScriptedResponse, ScriptedTransport};
use adam_client::types::{ClientOptions, ClientSessionState, SendTurnOptions, StreamOptions};
use adam_protocol::user_content::UserContent;
use futures::StreamExt;

fn scripted_client(transport: ScriptedTransport) -> Client {
    Client::with_transport(
        ClientOptions::new("https://agent.example.com"),
        Arc::new(transport),
        Arc::new(TokioSleeper),
    )
}

/// The state is deliberately small: a remote stream cursor, not a transcript. Persist events
/// separately when the application renders chat history.
pub fn describe_state(state: &ClientSessionState) -> String {
    format!(
        "session {} at event {}",
        state.session_id, state.stream_index
    )
}

/// Create a session with its first turn, then persist `session.state()` after consuming the
/// response.
#[tokio::test]
async fn read_and_persist_state() {
    let transport = ScriptedTransport::with_handler(|request| {
        if !request.url.contains("/stream") {
            ScriptedResponse::json(
                200,
                serde_json::json!({"sessionId": "wrun_1", "deliveryId": "d1"}),
            )
        } else {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![
                    r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a","deliveryIds":["d1"]}}"#,
                    r#"{"type":"session.completed","meta":{"at":"b","deliveryIds":["d1"]}}"#,
                ],
            )
        }
    });
    let client = scripted_client(transport);

    let created = client
        .sessions
        .create(
            UserContent::text("Create a launch checklist."),
            SendTurnOptions::default(),
        )
        .await
        .unwrap();
    let _result = created
        .response
        .result::<serde_json::Value>()
        .await
        .unwrap();

    let saved = created.session.state();
    assert_eq!(saved.session_id, "wrun_1");
    assert_eq!(saved.stream_index, 2);
}

/// Attach a fixed handle to the saved ID and restore its cursor. `attach()` performs no request;
/// every later operation targets exactly `saved.session_id` — it never follows or creates a
/// replacement.
pub fn resume_session(
    client: &Client,
    saved: ClientSessionState,
) -> adam_client::session::ClientSession {
    client
        .sessions
        .attach(saved.session_id, Some(saved.stream_index))
        .expect("a non-empty saved session id")
}

/// A session that emits `session.waiting` accepts another message through the same handle. A
/// terminal or reset session does not — start a fresh conversation explicitly with another
/// `client.sessions.create(first_turn)` call. The retired handle stays pinned to its old ID;
/// the new one owns a different ID.
#[tokio::test]
async fn reset_then_create_starts_a_new_session() {
    let transport = ScriptedTransport::with_handler(|request| {
        if request.url.contains("/reset") {
            ScriptedResponse::json(
                200,
                serde_json::json!({"ok": true, "status": "reset", "previousSessionId": "wrun_1"}),
            )
        } else if !request.url.contains("/stream") {
            ScriptedResponse::json(
                200,
                serde_json::json!({"sessionId": "wrun_2", "deliveryId": "d2"}),
            )
        } else {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![r#"{"type":"session.completed","meta":{"at":"a","deliveryIds":["d2"]}}"#],
            )
        }
    });
    let client = scripted_client(transport);
    let session = client.sessions.attach("wrun_1", Some(3)).unwrap();

    let reset = session.reset(None).await.unwrap();
    assert!(matches!(
        reset,
        adam_protocol::command_results::ResetSessionResult::Reset { previous_session_id }
            if previous_session_id == "wrun_1"
    ));

    let fresh = client
        .sessions
        .create(
            UserContent::text("Begin again."),
            SendTurnOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(fresh.session.session_id(), "wrun_2");
    assert_ne!(fresh.session.session_id(), session.session_id());
}

/// `stream()` starts from the handle's saved cursor and advances it as events are read. Use
/// `send()` for new input; use `stream()` for explicit cursors, tail-relative reads, and bounded
/// catch-up (see [`crate::guides::client::streaming`]).
#[tokio::test]
async fn reconnect_an_existing_stream_from_its_saved_cursor() {
    let transport = ScriptedTransport::with_handler(|request| {
        assert!(request.url.contains("startIndex=10"));
        ScriptedResponse::ndjson(
            200,
            vec![("x-eve-stream-version".into(), "25".into())],
            vec![
                r#"{"type":"session.waiting","data":{"continuationToken":"wrun_A","wait":"next-user-message"},"meta":{"at":"a"}}"#,
            ],
        )
    });
    let client = scripted_client(transport);
    let session = client.sessions.attach("wrun_A", Some(10)).unwrap();

    // `session.stream()` is the raw event stream: like eve's `openStream()`, it never stops
    // itself on a turn/session boundary event — an unbounded caller that keeps pulling past one
    // would drive it to reconnect past the boundary and issue another request. Real callers
    // (and `MessageResponse::events()`) stop pulling once they observe
    // `event.is_current_turn_boundary_event()`, exactly as shown here.
    let mut stream = session.stream(StreamOptions::default()).unwrap();
    let mut count = 0;
    while let Some(event) = stream.next().await {
        let event = event.unwrap();
        count += 1;
        if event.is_current_turn_boundary_event() {
            break;
        }
    }
    assert_eq!(count, 1);
    assert_eq!(session.state().stream_index, 11);
}
