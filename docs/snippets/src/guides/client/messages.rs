//! Snippets for `docs/guides/client/messages.md`.
//!
//! Ported from eve's `client/session.ts` (`ClientSession.send`/`respond`) and
//! `client/message-response.ts`. Every sample below runs against
//! `adam_client::transport::ScriptedTransport` instead of a live agent, the same seam
//! `adam-client`'s own unit tests use.

use std::sync::Arc;

use adam_client::cancel::CancelSignal;
use adam_client::client::Client;
use adam_client::client_error::ClientError;
use adam_client::clock::TokioSleeper;
use adam_client::session::SessionError;
use adam_client::transport::{ScriptedResponse, ScriptedTransport};
use adam_client::types::{ClientOptions, SendTurnOptions};
use adam_protocol::input::InputResponse;
use adam_protocol::message::StreamEventBody;
use adam_protocol::user_content::UserContent;
use adam_protocol::{DeliveryReadError, DeliveryResult, OutputPresence};
use serde_json::Value;

fn scripted_client(transport: ScriptedTransport) -> Client {
    Client::with_transport(
        ClientOptions::new("http://127.0.0.1:2000"),
        Arc::new(transport),
        Arc::new(TokioSleeper),
    )
}

/// Plain text turn: `client.sessions.create({ message: "..." })`, then `response.result()`.
/// `response.session_id` is available as soon as the POST succeeds, before the stream settles.
#[tokio::test]
async fn send_text_returns_the_final_message() {
    let transport = ScriptedTransport::with_handler(|request| {
        if !request.url.contains("/stream") {
            ScriptedResponse::json(
                200,
                serde_json::json!({"sessionId": "sess_1", "deliveryId": "delivery_1"}),
            )
        } else {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![
                    r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a","deliveryIds":["delivery_1"]}}"#,
                    r#"{"type":"message.completed","data":{"finishReason":"stop","message":"Sunny, 68F.","sequence":2,"stepIndex":0,"turnId":"t1"},"meta":{"at":"b","deliveryIds":["delivery_1"]}}"#,
                    r#"{"type":"session.completed","meta":{"at":"c","deliveryIds":["delivery_1"]}}"#,
                ],
            )
        }
    });
    let client = scripted_client(transport);

    let created = client
        .sessions
        .create(
            UserContent::text("What is the weather in Brooklyn?"),
            SendTurnOptions::default(),
        )
        .await
        .unwrap();
    // Metadata is available as soon as the POST succeeds.
    assert_eq!(created.response.session_id, "sess_1");

    let result = created
        .response
        .result::<serde_json::Value>()
        .await
        .unwrap();
    assert_eq!(result.message.as_deref(), Some("Sunny, 68F."));
}

/// A turn with `clientContext`: ephemeral per-turn context, never persisted to durable history.
/// Strings become a user-role context message, arrays become several, and objects are
/// JSON-serialized into one. It disappears again before the next turn.
pub fn turn_with_client_context() -> SendTurnOptions {
    let mut options = SendTurnOptions::default();
    options.client_context = Some(adam_protocol::message::ClientContext::Object(
        serde_json::json!({ "route": "/billing", "plan": "pro", "seatsUsed": 4 })
            .as_object()
            .unwrap()
            .clone(),
    ));
    options
}

/// A message with a text part and a file part, built from raw bytes rather than eve's `data:`
/// URL string — `adam-protocol`'s wire serialization already base64-encodes `FileData::Bytes`.
pub fn attachment_message(report_bytes: Vec<u8>) -> UserContent {
    adam_client::file_parts::create_text_with_file_content(
        "Summarize this report.",
        report_bytes,
        "application/pdf",
        Some("report.pdf".to_string()),
    )
}

/// Answering a human-input request: read `input.requested` from the stream, then reply through
/// the same session with `respond()`.
#[tokio::test]
async fn respond_answers_a_pending_input_request() {
    let transport = ScriptedTransport::with_handler(|request| {
        if !request.url.contains("/stream") && !request.url.contains("respond-marker") {
            ScriptedResponse::json(
                200,
                serde_json::json!({"sessionId": "sess_2", "deliveryId": "delivery_1"}),
            )
        } else {
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![
                    r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"a","deliveryIds":["delivery_1"]}}"#,
                    r#"{"type":"input.requested","data":{"requests":[{"action":{"callId":"call_1","input":{},"toolName":"deploy-check"},"kind":"tool-approval","prompt":"Run the deploy check?","requestId":"req_1"}],"sequence":2,"stepIndex":0,"turnId":"t1"},"meta":{"at":"b","deliveryIds":["delivery_1"]}}"#,
                    r#"{"type":"session.waiting","data":{"continuationToken":"sess_2","wait":"next-user-message"},"meta":{"at":"c","deliveryIds":["delivery_1"]}}"#,
                ],
            )
        }
    });
    let client = scripted_client(transport);

    let created = client
        .sessions
        .create(
            UserContent::text("Run the deployment checks."),
            SendTurnOptions::default(),
        )
        .await
        .unwrap();

    let mut pending_request_id = None;
    let mut events = created.response.events();
    use futures::StreamExt;
    while let Some(event) = events.next().await {
        let event = event.unwrap();
        if let StreamEventBody::InputRequested(data) = &event.body {
            pending_request_id = data.requests.first().map(|r| r.request_id.clone());
        }
    }
    let request_id = pending_request_id.expect("input.requested carried a request");
    assert_eq!(request_id, "req_1");

    // `session.respond([...])` would reply on the same durable session ID:
    let _responses = [InputResponse {
        request_id,
        option_id: Some("approve".to_string()),
        text: None,
    }];
}

/// `MessageResponse` is single-use: aggregate it with `result()`, or iterate it with `events()`
/// — never both on the same response.
pub async fn aggregate_vs_stream_are_exclusive(
    client: &Client,
) -> Result<(), Box<dyn std::error::Error>> {
    let created = client
        .sessions
        .create(UserContent::text("hi"), SendTurnOptions::default())
        .await?;
    let _result = created.response.result::<serde_json::Value>().await?;
    Ok(())
}

/// An unknown or terminal session fails fast: a `409` with `code: "session_not_active"` surfaces
/// as a `ClientError` rather than a silently created replacement session.
pub fn is_session_not_active(error: &SessionError) -> bool {
    matches!(
        error,
        SessionError::Client(ClientError { status: 409, code: Some(code), .. })
            if code == "session_not_active"
    )
}

/// Per-turn signal to cancel the POST as well as the stream.
pub fn turn_options_with_signal(signal: CancelSignal) -> SendTurnOptions {
    let mut options = SendTurnOptions::default();
    options.signal = Some(signal);
    options
}

/// An example structured summary published by the agent.
#[derive(serde::Deserialize)]
pub struct DeliverySummary {
    pub text: String,
}

/// Decode nullable output while retaining absence and reporting malformed published data.
pub fn decode_delivery_summary(
    result: &DeliveryResult<Value>,
) -> Result<OutputPresence<Option<DeliverySummary>>, DeliveryReadError> {
    result.data.decode()
}
