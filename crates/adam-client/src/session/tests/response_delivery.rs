//! Accepted approval answers must consume their own delivery, with a legacy fallback.

use super::*;

fn approval_response_turn() -> Vec<serde_json::Value> {
    use serde_json::json;
    let meta = json!({"at":"2026-10-28T00:00:00Z","deliveryIds":["answer-delivery"]});
    vec![
        json!({"type":"turn.started","data":{"sequence":1,"turnId":"answer-turn"},"meta":meta}),
        json!({"type":"approval.settled","data":{"outcome":"approved","requestId":"approval-1","responderPrincipalId":"bob","sequence":2,"stepIndex":0,"turnId":"answer-turn"},"meta":meta}),
        json!({"type":"action.result","data":{"result":{"kind":"tool-result","callId":"approved-call","toolName":"write_note","output":{"written":"authorized note"}},"status":"completed","sequence":3,"stepIndex":0,"turnId":"answer-turn"},"meta":meta}),
        json!({"type":"session.waiting","data":{"continuationToken":"sess_1","wait":"next-user-message"},"meta":meta}),
    ]
}

async fn collect_approval_response(
    accepted: serde_json::Value,
    wire: &[serde_json::Value],
) -> (ClientSession, MessageResponse, Vec<StreamEvent>) {
    collect_response(accepted, wire, "approval-1").await
}

async fn collect_response(
    accepted: serde_json::Value,
    wire: &[serde_json::Value],
    request_id: &str,
) -> (ClientSession, MessageResponse, Vec<StreamEvent>) {
    let lines: Vec<_> = wire.iter().map(serde_json::Value::to_string).collect();
    let has_delivery = accepted
        .get("deliveryId")
        .and_then(serde_json::Value::as_str)
        .is_some();
    let mut responses = vec![ScriptedResponse::json(202, accepted)];
    if has_delivery {
        responses.push(ScriptedResponse::ndjson(
            200,
            vec![
                ("x-eve-stream-version".into(), "25".into()),
                (
                    "x-eve-stream-tail-index".into(),
                    (lines.len() as i64 - 1).to_string(),
                ),
            ],
            lines.iter().map(String::as_str).collect(),
        ));
    }
    responses.push(ScriptedResponse::ndjson(
        200,
        vec![("x-eve-stream-version".into(), "25".into())],
        lines.iter().map(String::as_str).collect(),
    ));
    let transport = ScriptedTransport::new(responses);
    let session = ClientSession::from_state(
        context(transport),
        ClientSessionState {
            session_id: "sess_1".into(),
            stream_index: 0,
        },
    );
    let response = session
        .respond(
            vec![InputResponse {
                request_id: request_id.into(),
                option_id: Some("approve".into()),
                text: None,
            }],
            RespondTurnOptions {
                stream_reconnect_policy: Some(StreamReconnectPolicy::Disabled),
                ..Default::default()
            },
        )
        .await
        .expect("the pending approval answer is accepted");
    let mut stream = response.events();
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("the accepted response reaches its own turn boundary"));
    }
    drop(stream);
    (session, response, events)
}

#[tokio::test]
async fn respond_correlates_accepted_delivery_before_approval_result_and_waiting() {
    use serde_json::json;
    let expected = approval_response_turn();
    let old_waiting = json!({"type":"session.waiting","data":{"continuationToken":"sess_1","wait":"next-user-message"},"meta":{"at":"2026-10-27T00:00:00Z","deliveryIds":["old-delivery"]}});
    let mut unrelated_result = expected[2].clone();
    unrelated_result["meta"]["deliveryIds"] = json!(["other-delivery"]);
    unrelated_result["data"]["result"]["output"] = json!({"written":"unrelated note"});
    let wire = vec![
        old_waiting.clone(),
        expected[0].clone(),
        unrelated_result,
        expected[1].clone(),
        expected[2].clone(),
        expected[3].clone(),
        old_waiting,
    ];
    let (session, response, actual) = collect_approval_response(
        json!({"sessionId":"sess_1","deliveryId":"answer-delivery"}),
        &wire,
    )
    .await;
    let expected: Vec<StreamEvent> = expected
        .into_iter()
        .map(|event| serde_json::from_value(event).unwrap())
        .collect();
    assert_eq!(
        actual, expected,
        "an older waiting event cannot settle the newly accepted answer or hide its authorized tool result"
    );
    assert_eq!(response.delivery_id.as_deref(), Some("answer-delivery"));
    assert_eq!(
        session.state().stream_index,
        6,
        "the cursor covers skipped history and stops at this delivery's waiting boundary"
    );
}

#[tokio::test]
async fn respond_without_an_accepted_delivery_id_preserves_legacy_first_boundary() {
    use serde_json::json;
    let mut expected = approval_response_turn();
    for event in &mut expected {
        event["meta"].as_object_mut().unwrap().remove("deliveryIds");
    }
    let mut wire = expected.clone();
    wire.push(json!({"type":"turn.started","data":{"sequence":4,"turnId":"later-turn"}}));
    let (session, response, actual) =
        collect_approval_response(json!({"sessionId":"sess_1"}), &wire).await;
    let expected: Vec<StreamEvent> = expected
        .into_iter()
        .map(|event| serde_json::from_value(event).unwrap())
        .collect();
    assert_eq!(
        actual, expected,
        "legacy answer acceptance still consumes the approval and result through its first waiting boundary"
    );
    assert_eq!(response.delivery_id, None);
    assert_eq!(
        session.state().stream_index,
        4,
        "a later turn is not consumed by the legacy response"
    );
}

#[tokio::test]
async fn respond_rejects_a_different_accepted_session_without_consuming_its_stream() {
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&requests);
    let transport = ScriptedTransport::with_handler(move |request| {
        seen.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.method, crate::transport::Method::Post);
        assert!(request.url.ends_with("/eve/v1/session/sess_1"));
        let body: serde_json::Value =
            serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
        assert_eq!(body["inputResponses"][0]["requestId"], "approval-1");
        ScriptedResponse::json(
            202,
            serde_json::json!({"sessionId":"another-session","deliveryId":"answer-delivery"}),
        )
    });
    let initial = ClientSessionState {
        session_id: "sess_1".into(),
        stream_index: 17,
    };
    let session = ClientSession::from_state(context(transport), initial.clone());
    let Err(error) = session
        .respond(
            vec![InputResponse {
                request_id: "approval-1".into(),
                option_id: Some("approve".into()),
                text: None,
            }],
            RespondTurnOptions::default(),
        )
        .await
    else {
        panic!("an answer accepted for a different session must not expose a response stream");
    };
    assert!(
        matches!(error, SessionError::Invalid(ref message) if message == "Message route returned a different session id."),
        "{error}"
    );
    assert_eq!(
        session.state(),
        initial,
        "rejected acceptance cannot change session ownership or its durable cursor"
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "only the answer POST is allowed; no event stream is opened"
    );
}

#[tokio::test]
async fn send_requires_a_delivery_id_even_when_legacy_approval_responses_do_not() {
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&requests);
    let transport = ScriptedTransport::with_handler(move |request| {
        seen.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.method, crate::transport::Method::Post);
        assert!(request.url.ends_with("/eve/v1/session/sess_1"));
        let body: serde_json::Value =
            serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
        assert_eq!(body["message"], "new request");
        assert!(body.get("inputResponses").is_none());
        ScriptedResponse::json(202, serde_json::json!({"sessionId":"sess_1"}))
    });
    let initial = ClientSessionState {
        session_id: "sess_1".into(),
        stream_index: 23,
    };
    let session = ClientSession::from_state(context(transport), initial.clone());
    let Err(error) = session
        .send("new request".into(), SendTurnOptions::default())
        .await
    else {
        panic!(
            "a regular message without an accepted delivery ID must not expose a response stream"
        );
    };
    assert!(
        matches!(error, SessionError::Invalid(ref message) if message == "Message route did not return a delivery id. Update the server before sending with this client."),
        "{error}"
    );
    assert_eq!(
        session.state(),
        initial,
        "missing delivery identity cannot advance the saved cursor"
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "only the message POST is allowed; no event stream is opened"
    );
}

#[tokio::test]
async fn partial_question_response_stops_at_its_delivery_rest_without_consuming_the_sibling() {
    use serde_json::json;
    let event = |kind: &str, data: serde_json::Value, delivery: &str| {
        json!({
            "type":kind,"data":data,"meta":{"at":"2026-11-21T00:00:00Z","deliveryIds":[delivery]}
        })
    };
    let waiting = |delivery| {
        event(
            "session.waiting",
            json!({"continuationToken":"sess_1","wait":"next-user-message"}),
            delivery,
        )
    };
    let resolved = |request: &str, delivery| {
        event(
            "input.resolved",
            json!({
                "sequence":1,"stepIndex":0,"turnId":"original-held-turn","resolutions":[{
                    "kind":"question","requestId":request,"outcome":"answered","response":{"requestId":request,"text":"yes"}
                }]
            }),
            delivery,
        )
    };
    let a = resolved("ask-a", "accepted-a");
    let rest = waiting("accepted-a");
    let wire = vec![
        waiting("older-message"),
        a.clone(),
        waiting("foreign-answer"),
        rest.clone(),
        resolved("ask-b", "accepted-b"),
        event(
            "turn.completed",
            json!({"sequence":2,"turnId":"original-held-turn"}),
            "accepted-b",
        ),
        waiting("accepted-b"),
    ];
    let (session, response, actual) = collect_response(
        json!({"sessionId":"sess_1","deliveryId":"accepted-a"}),
        &wire,
        "ask-a",
    )
    .await;
    let expected = vec![a, rest]
        .into_iter()
        .map(|event| serde_json::from_value::<StreamEvent>(event).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    assert_eq!(response.delivery_id.as_deref(), Some("accepted-a"));
    assert_eq!(
        session.state().stream_index,
        4,
        "B's answer and the later turn end remain unread"
    );
    assert!(
        !actual
            .iter()
            .any(|event| matches!(event.body, StreamEventBody::TurnCompleted(_)))
    );
}

#[tokio::test]
async fn legacy_partial_question_response_without_receipt_stops_at_the_first_new_rest() {
    use serde_json::json;
    let resolution = json!({"type":"input.resolved","data":{"sequence":1,"stepIndex":0,"turnId":"held","resolutions":[{"kind":"question","requestId":"ask-a","outcome":"answered"}]}});
    let rest = json!({"type":"session.waiting","data":{"continuationToken":"sess_1","wait":"next-user-message"}});
    let later = json!({"type":"input.resolved","data":{"sequence":1,"stepIndex":0,"turnId":"held","resolutions":[{"kind":"question","requestId":"ask-b","outcome":"answered"}]}});
    let (session, response, actual) = collect_response(
        json!({"sessionId":"sess_1"}),
        &[resolution, rest, later],
        "ask-a",
    )
    .await;
    assert_eq!(response.delivery_id, None);
    assert_eq!(actual.len(), 2);
    assert!(matches!(
        actual.last().map(|event| &event.body),
        Some(StreamEventBody::SessionWaiting(_))
    ));
    assert_eq!(session.state().stream_index, 2);
}

#[tokio::test]
async fn current_authorization_response_keeps_independent_attempts_open() {
    use serde_json::json;
    let meta = json!({"at":"fixture","deliveryIds":["answer-delivery"]});
    let mut wire =
        vec![json!({"type":"turn.started","data":{"sequence":1,"turnId":"owner"},"meta":meta})];
    for id in ["first", "second"] {
        wire.push(json!({"type":"authorization.required","data":{"name":"service","description":id,"attemptId":id,"webhookUrl":format!("https://fixture.invalid/{id}"),"sequence":1,"stepIndex":0,"turnId":"owner"},"meta":meta}));
    }
    for (id, turn) in [
        (Some("first"), "owner"),
        (None, "owner"),
        (Some("second"), "foreign-turn"),
    ] {
        let mut data = json!({"name":"service","outcome":"authorized","sequence":1,"stepIndex":0,"turnId":turn});
        if let Some(id) = id {
            data["attemptId"] = json!(id);
        }
        wire.push(json!({"type":"authorization.completed","data":data,"meta":meta}));
        wire.push(json!({"type":"session.waiting","data":{"continuationToken":"sess_1","wait":"next-user-message"},"meta":meta}));
    }
    wire.push(json!({"type":"authorization.completed","data":{"name":"service","attemptId":"second","outcome":"authorized","sequence":1,"stepIndex":0,"turnId":"owner"},"meta":meta}));
    wire.push(json!({"type":"message.completed","data":{"message":"Both sign-ins finished","finishReason":"stop","sequence":1,"stepIndex":1,"turnId":"owner"},"meta":meta}));
    wire.push(json!({"type":"session.waiting","data":{"continuationToken":"sess_1","wait":"next-user-message"},"meta":meta}));
    let (_, _, actual) = collect_response(
        json!({"sessionId":"sess_1","deliveryId":"answer-delivery"}),
        &wire,
        "approval-1",
    )
    .await;
    let expected: Vec<StreamEvent> = wire
        .into_iter()
        .map(|e| serde_json::from_value(e).unwrap())
        .collect();
    assert_eq!(
        actual, expected,
        "only the exact remaining attempt can release the response's intermediate wait"
    );
}
