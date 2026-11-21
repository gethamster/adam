//! Ports of eve `client/session-correlation.test.ts` ("accepted message correlation") and
//! `client/session-correlation-reconnect.test.ts` ("delivery correlation across reconnects and
//! concurrent sends"), driven through the public client over a scripted transport.

use std::sync::Arc;

use adam_client::clock::TokioSleeper;
use adam_client::open_stream::{
    ResolvedStreamReconnectPolicyOptions, StreamReconnectPolicy, StreamReconnectRetryPolicy,
};
use adam_client::session_utils::TurnStatus;
use adam_client::transport::{ScriptedResponse, ScriptedTransport, TransportError};
use adam_client::types::{ClientOptions, SendTurnOptions, TurnPolicy};
use adam_client::{Client, ClientSession};
use bytes::Bytes;
use serde_json::{Value, json};

fn turn(sequence: u64, message: &str, delivery_ids: &[&str]) -> Vec<Value> {
    let data = json!({"sequence": sequence, "stepIndex": 0, "turnId": format!("turn_{sequence}")});
    let meta = json!({"at": "2026-01-01T00:00:00.000Z", "id": format!("event_{sequence}"), "deliveryIds": delivery_ids});
    let mut completed = data.clone();
    completed["message"] = json!(message);
    completed["finishReason"] = json!("stop");
    vec![
        json!({"type": "turn.started", "data": data, "meta": meta}),
        json!({"type": "message.completed", "data": completed, "meta": meta}),
        json!({"type": "turn.completed", "data": data, "meta": meta}),
        json!({"type": "session.waiting", "data": {"continuationToken": "session_1", "wait": "next-user-message"}, "meta": meta}),
    ]
}

fn stream(events: &[Value]) -> ScriptedResponse {
    let lines: Vec<String> = events.iter().map(Value::to_string).collect();
    ScriptedResponse::ndjson(
        200,
        vec![("x-eve-stream-version".into(), "25".into())],
        lines.iter().map(String::as_str).collect(),
    )
}

fn accepted(delivery_id: &str) -> ScriptedResponse {
    ScriptedResponse::json(
        202,
        json!({"sessionId": "session_1", "deliveryId": delivery_id}),
    )
}

fn session(transport: Arc<ScriptedTransport>) -> ClientSession {
    Client::with_transport(
        ClientOptions::new("https://eve.test"),
        transport,
        Arc::new(TokioSleeper),
    )
    .sessions
    .attach("session_1", None)
    .unwrap()
}

fn no_reconnect() -> SendTurnOptions {
    SendTurnOptions {
        stream_reconnect_policy: Some(StreamReconnectPolicy::Disabled),
        ..Default::default()
    }
}

#[tokio::test]
async fn skips_completed_and_in_flight_older_turns_for_a_send_from_a_stale_cursor() {
    for turn_policy in [TurnPolicy::Steer, TurnPolicy::Queue] {
        let events: Vec<Value> = [
            turn(0, "OLD REPORT", &["old-delivery"]),
            turn(1, "IN FLIGHT REPORT", &["in-flight-delivery"]),
            turn(2, "NEW REPORT", &["new-delivery"]),
        ]
        .concat();
        let transport = Arc::new(ScriptedTransport::new(vec![
            accepted("new-delivery"),
            stream(&events),
        ]));
        let resumed = session(transport);
        let result = resumed
            .send(
                "new report".into(),
                SendTurnOptions {
                    turn_policy: Some(turn_policy),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();
        assert_eq!(result.message.as_deref(), Some("NEW REPORT"));
        assert_eq!(result.events.len(), 4);
        assert_eq!(resumed.state().stream_index, events.len() as i64);
    }
}

#[tokio::test]
async fn accepts_a_delivery_coalesced_with_another_message() {
    let transport = Arc::new(ScriptedTransport::new(vec![
        accepted("new-delivery"),
        stream(&turn(2, "COALESCED REPORT", &["other", "new-delivery"])),
    ]));
    let result = session(transport)
        .send("new report".into(), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.message.as_deref(), Some("COALESCED REPORT"));
}

#[tokio::test]
async fn ignores_an_older_delivery_replayed_after_the_accepted_turn_starts() {
    let current = turn(2, "NEW REPORT", &["new-delivery"]);
    let events: Vec<Value> = [
        vec![current[0].clone()],
        turn(1, "REPLAYED OLD REPORT", &["old-delivery"]),
        current[1..].to_vec(),
    ]
    .concat();
    let transport = Arc::new(ScriptedTransport::new(vec![
        accepted("new-delivery"),
        stream(&events),
    ]));
    let result = session(transport)
        .send("new report".into(), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.message.as_deref(), Some("NEW REPORT"));
    assert_eq!(result.events.len(), 4);
}

#[tokio::test]
async fn fails_explicitly_when_the_server_does_not_identify_the_accepted_message() {
    let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse::json(
        202,
        json!({"sessionId": "session_1"}),
    )]));
    let error = session(transport)
        .send("new report".into(), SendTurnOptions::default())
        .await
        .err()
        .expect("send must fail");
    assert!(error.to_string().contains("delivery id"), "{error}");
}

#[tokio::test]
async fn does_not_return_a_successful_old_result_if_the_session_terminates_before_delivery() {
    let events: Vec<Value> = [
        turn(0, "OLD REPORT", &["old-delivery"]),
        vec![json!({"type": "session.failed", "data": {"code": "FAILED", "message": "Session failed.", "sessionId": "session_1"}})],
    ]
    .concat();
    let transport = Arc::new(ScriptedTransport::new(vec![
        accepted("new-delivery"),
        stream(&events),
    ]));
    let error = session(transport)
        .send("new report".into(), SendTurnOptions::default())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("before the accepted message"),
        "{error}"
    );
}

#[tokio::test]
async fn reconnects_past_only_old_history_with_the_same_headers_and_advances_all_consumed_events() {
    let transport = Arc::new(ScriptedTransport::new(vec![
        accepted("new"),
        stream(&turn(0, "OLD", &["old"])),
        stream(&turn(1, "NEW", &["new"])),
    ]));
    let resumed = session(transport.clone());
    let result = resumed
        .send(
            "new".into(),
            SendTurnOptions {
                headers: Some(vec![("authorization".into(), "Bearer fixture".into())]),
                stream_reconnect_policy: Some(StreamReconnectPolicy::Configured(
                    ResolvedStreamReconnectPolicyOptions {
                        stream_idle_reconnect_policy: Some(StreamReconnectRetryPolicy {
                            base_delay_ms: Some(1),
                            max_delay_ms: Some(1),
                            max_attempts: Some(2),
                        }),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.message.as_deref(), Some("NEW"));
    assert_eq!(resumed.state().stream_index, 8);
    let requests = transport.requests.lock().await;
    assert_eq!(requests.len(), 3);
    assert!(
        requests[2].url.contains("startIndex=4"),
        "{}",
        requests[2].url
    );
    for request in requests.iter() {
        assert!(
            request
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("authorization") && v == "Bearer fixture"),
            "{} lost the turn headers",
            request.url
        );
    }
}

#[tokio::test]
async fn does_not_report_success_when_a_bounded_reconnect_policy_ends_before_the_accepted_delivery()
{
    let transport = Arc::new(ScriptedTransport::new(vec![
        accepted("new"),
        stream(&turn(0, "OLD", &["old"])),
    ]));
    let response = session(transport)
        .send("new".into(), no_reconnect())
        .await
        .unwrap();
    assert!(response.result::<Value>().await.is_err());
}

#[tokio::test]
async fn does_not_ignore_a_session_wide_failure_after_observing_the_accepted_turn() {
    let current = turn(1, "PARTIAL", &["new"]);
    let events = vec![
        current[0].clone(),
        current[1].clone(),
        json!({
            "type": "session.failed",
            "data": {"code": "FAILED", "message": "Session ended", "sessionId": "session_1"},
            "meta": {"id": "failed", "at": "2026-01-01T00:00:00.000Z", "deliveryIds": ["other"]}
        }),
    ];
    let transport = Arc::new(ScriptedTransport::new(vec![
        accepted("new"),
        stream(&events),
    ]));
    let result = session(transport)
        .send("new".into(), no_reconnect())
        .await
        .unwrap()
        .result::<Value>()
        .await
        .unwrap();
    assert_eq!(result.status, TurnStatus::Failed);
    assert_eq!(
        result.events.last().unwrap().body.event_type(),
        "session.failed"
    );
}

#[tokio::test]
async fn does_not_regress_the_cursor_when_concurrent_sends_are_consumed_out_of_order() {
    let events: Vec<Value> =
        [turn(1, "FIRST", &["first"]), turn(2, "SECOND", &["second"])].concat();
    let transport = Arc::new(ScriptedTransport::new(vec![
        accepted("first"),
        accepted("second"),
        stream(&events),
        stream(&events),
    ]));
    let resumed = session(transport);
    let first = resumed
        .send("first".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let second = resumed
        .send("second".into(), SendTurnOptions::default())
        .await
        .unwrap();
    assert_eq!(
        second.result::<Value>().await.unwrap().message.as_deref(),
        Some("SECOND")
    );
    assert_eq!(
        first.result::<Value>().await.unwrap().message.as_deref(),
        Some("FIRST")
    );
    assert_eq!(resumed.state().stream_index, 8);
}

#[tokio::test]
async fn preserves_the_saved_cursor_when_posting_the_new_request_fails() {
    let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse {
        status: 202,
        headers: Vec::new(),
        chunks: vec![Err::<Bytes, _>(TransportError::Other(
            "network failed".into(),
        ))],
    }]));
    let resumed = session(transport);
    let error = resumed
        .send("new".into(), SendTurnOptions::default())
        .await
        .err()
        .expect("send must fail");
    assert!(error.to_string().contains("network failed"), "{error}");
    assert_eq!(resumed.state().stream_index, 0);
}

mod delivery_commits {
    use adam_client::cancel::CancelSignal;
    use adam_client::clock::TokioSleeper;
    use adam_client::transport::{ScriptedResponse, ScriptedTransport};
    use adam_client::types::ClientOptions;
    use adam_client::{Client, DeliveryObservationError, DeliveryReadOptions};
    use adam_protocol::{
        DeliveryReceipt, DeliverySessionState, OutputPresence, RequestStatus,
        SessionStreamVersion27,
    };
    use futures::StreamExt;
    use serde_json::{Value, json};
    use std::sync::Arc;

    fn commits() -> String {
        let first = json!({"at":"2026-01-01T00:00:00Z","facts":[
            {"type":"session.started","data":{}},
            {"type":"delivery.admitted","data":{"deliveryId":"d"}},
            {"type":"delivery.consumed","data":{"deliveryId":"d","turnId":"t","parts":[]}},
            {"type":"turn.started","data":{"turnId":"t","cause":{"deliveryId":"d"},"follows":null}}
        ]});
        let last = json!({"at":"2026-01-01T00:00:01Z","facts":[
            {"type":"delivery.settled","data":{"deliveryId":"d","outcome":"handled","turnId":"t"}},
            {"type":"content.completed","scope":{"turnId":"t"},"data":{"partId":"r","kind":"result","phase":"reply","value":null}},
            {"type":"content.completed","scope":{"turnId":"t"},"data":{"partId":"text","kind":"text","phase":"reply","value":"exact reply"}},
            {"type":"turn.settled","data":{"turnId":"t","outcome":"completed","reply":["text","r"]}},
            {"type":"session.ended","data":{"outcome":"completed"}},
            {"type":"future.fact","data":{}}
        ]});
        format!("{first}\n{last}\n{{\"$eve\":\"stream.ended\"}}\n")
    }

    #[tokio::test]
    async fn delivery_readers_are_reusable_independent_and_finish_the_whole_terminal_commit() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| {
            ScriptedResponse::text(200, commits())
                .header("x-eve-stream-version", "27")
                .header("x-eve-session-id", "s")
        }));
        let client = Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport.clone(),
            Arc::new(TokioSleeper),
        );
        let session = client
            .delivery_sessions()
            .attach(DeliverySessionState {
                stream_version: SessionStreamVersion27,
                session_id: "s".into(),
                next_line: 0,
            })
            .unwrap();
        let delivery = session
            .delivery(DeliveryReceipt {
                session_id: "s".into(),
                delivery_id: "d".into(),
            })
            .unwrap();
        let abort = CancelSignal::new();
        let mut abandoned = delivery.stream(DeliveryReadOptions {
            signal: Some(abort.clone()),
        });
        assert_eq!(
            abandoned.next().await.unwrap().unwrap().record.record_type,
            "session.started"
        );
        assert_eq!(
            session.state().next_line,
            0,
            "partial admitting line must be replayed"
        );
        abort.cancel();
        assert!(matches!(
            abandoned.next().await,
            Some(Err(DeliveryObservationError::Aborted))
        ));
        drop(abandoned);
        let (result, events) = tokio::join!(
            delivery.result::<Option<String>>(DeliveryReadOptions::default()),
            delivery
                .stream(DeliveryReadOptions::default())
                .collect::<Vec<_>>()
        );
        let result = result.unwrap();
        assert_eq!(result.data, OutputPresence::Value(None));
        assert_eq!(result.reply.as_deref(), Some("exact reply"));
        assert_eq!(result.status, RequestStatus::Completed);
        assert!(result.session_ended);
        let events: Vec<_> = events.into_iter().collect::<Result<_, _>>().unwrap();
        assert_eq!(events.last().unwrap().record.record_type, "session.ended");
        assert!(events.last().unwrap().meta.end_of_line);
        assert_eq!(
            events.last().unwrap().meta.position.index,
            4,
            "unknown fact retains its source slot"
        );
        assert_eq!(session.state().next_line, 2);
        assert!(
            delivery
                .result::<String>(DeliveryReadOptions::default())
                .await
                .is_err(),
            "JSON null must not become absent on decode failure"
        );
        let again = delivery
            .result::<Value>(DeliveryReadOptions::default())
            .await
            .unwrap();
        assert_eq!(again.data, OutputPresence::Value(Value::Null));
        assert_eq!(transport.requests.lock().await.len(), 5);
    }
}
