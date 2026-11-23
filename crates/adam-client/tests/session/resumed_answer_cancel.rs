//! Real ClientSession response initialization and delivery filtering over the test transport.

use super::*;

fn resolved(turn: &str, delivery: &str) -> Value {
    json!({
        "type":"input.resolved",
        "data":{"resolutions":[{"kind":"tool-approval","outcome":"approved","requestId":"approval_1"}],"sequence":0,"stepIndex":0,"turnId":turn},
        "meta":{"at":"fixture","deliveryIds":[delivery]}
    })
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounds a client transport test outside durable workflow bodies"
)]
async fn bounded_cancel(
    response: &adam_client::message_response::MessageResponse,
) -> adam_protocol::CancelTurnResult {
    tokio::time::timeout(Duration::from_secs(5), response.cancel())
        .await
        .expect("cancel identifies the already resumed turn")
        .unwrap()
}

#[tokio::test]
async fn input_answer_identifies_only_its_deliverys_resumed_turn_without_another_turn_start() {
    let transport = TestTransport::new(|request, _| {
        if path(&request.url).ends_with("/cancel") {
            assert_eq!(body_json(request), json!({"turnId":"original-turn"}));
            return control_accepted();
        }
        if is_post(request) {
            assert!(body_json(request).get("inputResponses").is_some());
            return accepted();
        }
        if query(&request.url, "includeTailIndex").as_deref() == Some("1") {
            return bounded_stream_response(&[
                json!({"type":"turn.started","data":{"sequence":0,"turnId":"original-turn"}}),
                waiting(),
            ]);
        }
        stream_body(Box::pin(
            stream::iter(vec![
                line(&json!({"type":"turn.started","data":{"sequence":0,"turnId":"original-turn"},
                    "meta":{"at":"fixture","deliveryIds":["original-delivery"]}})),
                line(&json!({"type":"session.waiting","data":{"continuationToken":"session-id","wait":"next-user-message"},
                    "meta":{"at":"fixture","deliveryIds":["original-delivery"]}})),
                line(&resolved("foreign-turn", "another-delivery")),
                line(&resolved("original-turn", "delivery_1")),
            ])
            .chain(stream::pending()),
        ))
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .respond(approve(), SendTurnOptions::default())
        .await
        .unwrap();
    let mut events = response.events();
    let event = events.next().await.unwrap().unwrap();
    assert!(
        matches!(&event.body, adam_protocol::StreamEventBody::InputResolved(data) if data.turn_id=="original-turn")
    );
    assert_eq!(
        bounded_cancel(&response).await,
        adam_protocol::CancelTurnResult::Accepted {
            session_id: "session_1".into()
        }
    );
    assert_eq!(
        bounded_cancel(&response).await,
        adam_protocol::CancelTurnResult::Accepted {
            session_id: "session_1".into()
        }
    );
    assert_eq!(
        transport
            .requests()
            .iter()
            .filter(|r| path(&r.url).ends_with("/cancel"))
            .count(),
        1
    );
    assert_eq!(
        session.state().stream_index,
        4,
        "history and foreign events advance the source cursor without identifying this turn; the finite proof does not advance it again"
    );
}

#[tokio::test]
async fn ordinary_message_ignores_an_earlier_turns_resolution_until_its_own_turn_starts() {
    let transport = TestTransport::new(|request, _| {
        if path(&request.url).ends_with("/cancel") {
            assert_eq!(body_json(request), json!({"turnId":"turn_1"}));
            return control_accepted();
        }
        if is_post(request) {
            return accepted();
        }
        stream_body(Box::pin(
            stream::iter(vec![
                line(&resolved("older-turn", "delivery_1")),
                line(&turn_started()),
            ])
            .chain(stream::pending()),
        ))
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .send("Fresh message".into(), SendTurnOptions::default())
        .await
        .unwrap();
    let mut events = response.events();
    assert!(matches!(
        events.next().await.unwrap().unwrap().body,
        adam_protocol::StreamEventBody::InputResolved(_)
    ));
    let mut cancel = Box::pin(response.cancel());
    assert!(
        futures::poll!(&mut cancel).is_pending(),
        "ordinary message must not borrow the older resolved turn"
    );
    assert!(matches!(
        events.next().await.unwrap().unwrap().body,
        adam_protocol::StreamEventBody::TurnStarted(_)
    ));
    assert_eq!(
        cancel.await.unwrap(),
        adam_protocol::CancelTurnResult::Accepted {
            session_id: "session_1".into()
        }
    );
    assert_eq!(
        transport
            .requests()
            .iter()
            .filter(|r| path(&r.url).ends_with("/cancel"))
            .count(),
        1
    );
}

#[tokio::test]
async fn closed_or_retired_answer_turn_waits_for_its_actual_next_turn() {
    for raw_close in [false, true] {
        let transport = TestTransport::new(move |request, _| {
            if path(&request.url).ends_with("/cancel") {
                assert_eq!(body_json(request), json!({"turnId":"turn_1"}));
                return control_accepted();
            }
            if is_post(request) {
                return accepted();
            }
            let started =
                json!({"type":"turn.started","data":{"sequence":0,"turnId":"older-turn"}});
            let closed = json!({"type":"turn.completed","data":{"sequence":0,"turnId":"older-turn"},
                "meta":{"at":"fixture","deliveryIds":["other-delivery"]}});
            if query(&request.url, "includeTailIndex").as_deref() == Some("1") {
                return bounded_stream_response(&if raw_close {
                    vec![started]
                } else {
                    vec![started, closed]
                });
            }
            let mut events = Vec::new();
            if raw_close {
                events.push(line(&closed));
            }
            events.push(line(&resolved("older-turn", "delivery_1")));
            events.push(line(&turn_started()));
            stream_body(Box::pin(stream::iter(events).chain(stream::pending())))
        });
        let session = create_session(transport.clone(), if raw_close { 1 } else { 2 });
        let response = session
            .respond(approve(), SendTurnOptions::default())
            .await
            .unwrap();
        let mut events = response.events();
        assert!(matches!(
            events.next().await.unwrap().unwrap().body,
            adam_protocol::StreamEventBody::InputResolved(_)
        ));
        let mut cancel = Box::pin(response.cancel());
        assert!(
            futures::poll!(&mut cancel).is_pending(),
            "a closed or retired native turn cannot be borrowed"
        );
        assert!(matches!(
            events.next().await.unwrap().unwrap().body,
            adam_protocol::StreamEventBody::TurnStarted(_)
        ));
        assert!(matches!(
            cancel.await.unwrap(),
            adam_protocol::CancelTurnResult::Accepted { .. }
        ));
        let requests = transport.requests();
        assert_eq!(
            requests
                .iter()
                .filter(|r| query(&r.url, "includeTailIndex").as_deref() == Some("1"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn consume_keeps_its_live_source_and_verifies_once_with_answer_headers_and_signal() {
    let signal = CancelSignal::new();
    let transport = TestTransport::new(|request, _| {
        if path(&request.url).ends_with("/cancel") {
            assert_eq!(body_json(request), json!({"turnId":"original-turn"}));
            return control_accepted();
        }
        assert_eq!(header(request, "x-answer-user"), Some("bob"));
        assert!(request.signal.is_some());
        if is_post(request) {
            return accepted();
        }
        assert!(
            query(&request.url, "startIndex").is_none(),
            "the wire omits startIndex for the finite read from zero"
        );
        assert_eq!(
            query(&request.url, "includeTailIndex").as_deref(),
            Some("1"),
            "no additional live follower is allowed"
        );
        bounded_stream_response(&[
            json!({"type":"turn.started","data":{"sequence":0,"turnId":"original-turn"}}),
            waiting(),
        ])
    });
    let session = create_session(transport.clone(), 2);
    let response = session
        .respond(
            approve(),
            SendTurnOptions {
                headers: Some(vec![("x-answer-user".into(), "bob".into())]),
                signal: Some(signal.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let source = Box::pin(
        stream::iter([Ok(serde_json::from_value(resolved(
            "original-turn",
            "delivery_1",
        ))
        .unwrap())])
        .chain(stream::pending()),
    );
    let mut events = response.consume(source);
    assert!(events.next().await.unwrap().is_ok());
    assert!(
        response.events().next().await.unwrap().is_err(),
        "the existing single-consumer guard prevents rehydration"
    );
    assert!(matches!(
        bounded_cancel(&response).await,
        adam_protocol::CancelTurnResult::Accepted { .. }
    ));
    let requests = transport.requests();
    let gets = requests
        .iter()
        .filter(|r| r.method == Method::Get)
        .collect::<Vec<_>>();
    assert_eq!(
        gets.len(),
        1,
        "only the finite history read opens a connection"
    );
    signal.cancel();
    assert!(
        gets[0].signal.as_ref().unwrap().is_cancelled(),
        "the verifier carries the actual answer signal"
    );
}

#[tokio::test]
async fn missing_bounded_prefix_is_an_error_and_never_guesses_a_cancel_target() {
    let transport = TestTransport::new(|request, _| {
        assert!(!path(&request.url).ends_with("/cancel"));
        if is_post(request) {
            return accepted();
        }
        assert_eq!(
            query(&request.url, "includeTailIndex").as_deref(),
            Some("1")
        );
        stream_response(&[turn_started()])
    });
    let session = create_session(transport.clone(), 0);
    let response = session
        .respond(approve(), SendTurnOptions::default())
        .await
        .unwrap();
    let mut events = response.events();
    assert!(matches!(
        events.next().await.unwrap(),
        Err(OpenStreamError::MissingTailIndex)
    ));
    drop(events);
    assert_eq!(
        bounded_cancel(&response).await,
        adam_protocol::CancelTurnResult::NoActiveTurn
    );
    assert_eq!(
        transport.calls(),
        2,
        "accepted POST plus failing finite GET only"
    );
}

#[tokio::test]
async fn current_work_resumed_answer_restores_receiving_work_from_its_bounded_prefix() {
    for last_answer in [false, true] {
        let transport = TestTransport::new(move |request, _| {
            if is_post(request) {
                return accepted();
            }
            if query(&request.url, "includeTailIndex").as_deref() == Some("1") {
                let question = |id: &str| json!({"kind":"question","requestId":id,"prompt":id,"action":{"kind":"tool-call","callId":"receiving-call","toolName":"ask","input":{}}});
                let mut questions = vec![question("approval_1")];
                if !last_answer {
                    questions.push(question("sibling"));
                }
                let mut prefix = vec![
                    json!({"type":"turn.started","data":{"sequence":0,"turnId":"owner"}}),
                    json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"receiving-call","toolName":"ask","input":{}}],"sequence":0,"stepIndex":0,"turnId":"owner"}}),
                    json!({"type":"step.completed","data":{"finishReason":"tool-calls","sequence":0,"stepIndex":0,"turnId":"owner"}}),
                    json!({"type":"input.requested","data":{"requests":questions,"sequence":0,"stepIndex":0,"turnId":"owner"}}),
                ];
                for event in &mut prefix {
                    event["meta"] = json!({"at":"original","deliveryIds":["original-delivery"]});
                }
                return bounded_stream_response(&prefix);
            }
            let meta = json!({"at":"fixture","deliveryIds":["delivery_1"]});
            stream_response(&[
                json!({"type":"input.resolved","data":{"resolutions":[{"kind":"question","requestId":"approval_1","outcome":"answered"}],"sequence":0,"stepIndex":0,"turnId":"owner"},"meta":meta}),
                json!({"type":"session.waiting","data":{"continuationToken":"session_1","wait":"next-user-message"},"meta":meta}),
                json!({"type":"action.result","data":{"result":{"kind":"tool-result","callId":"receiving-call","toolName":"ask","output":"done"},"status":"completed","sequence":0,"stepIndex":0,"turnId":"owner"},"meta":meta}),
                json!({"type":"turn.completed","data":{"sequence":0,"turnId":"owner"},"meta":meta}),
                json!({"type":"session.waiting","data":{"continuationToken":"session_1","wait":"next-user-message"},"meta":meta}),
            ])
        });
        let session = create_session(transport, 4);
        let response = session
            .respond(approve(), SendTurnOptions::default())
            .await
            .unwrap();
        let result = response.result::<Value>().await.unwrap();
        let types: Vec<_> = result
            .events
            .iter()
            .map(|event| {
                serde_json::to_value(event).unwrap()["type"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        if last_answer {
            assert_eq!(result.status, TurnStatus::Completed);
            assert!(result.input_requests.is_empty());
            assert_eq!(
                types,
                [
                    "input.resolved",
                    "session.waiting",
                    "action.result",
                    "turn.completed",
                    "session.waiting"
                ]
            );
        } else {
            assert_eq!(result.status, TurnStatus::Waiting);
            assert_eq!(result.input_requests.len(), 1);
            assert_eq!(result.input_requests[0].request_id, "sibling");
            // A remaining native question is the pause; an obsolete rest event stays unread.
            assert_eq!(types, ["input.resolved"]);
        }
    }
}

#[tokio::test]
async fn native_human_pause_returns_the_remaining_question_without_a_session_boundary() {
    let transport = TestTransport::new(|request, _| {
        if is_post(request) {
            return accepted();
        }
        if query(&request.url, "includeTailIndex").as_deref() == Some("1") {
            let question = |id: &str| json!({"kind":"question","requestId":id,"prompt":id,"allowFreeform":true,"action":{"kind":"tool-call","callId":"receiving","toolName":"ask","input":{}}});
            let meta = json!({"at":"original","deliveryIds":["original-delivery"]});
            return bounded_stream_response(&[
                json!({"type":"turn.started","data":{"sequence":0,"turnId":"owner"},"meta":meta}),
                json!({"type":"actions.requested","data":{"actions":[{"kind":"tool-call","callId":"receiving","toolName":"ask","input":{}}],"sequence":0,"stepIndex":0,"turnId":"owner"},"meta":meta}),
                json!({"type":"step.completed","data":{"finishReason":"tool-calls","sequence":0,"stepIndex":0,"turnId":"owner"},"meta":meta}),
                json!({"type":"input.requested","data":{"requests":[question("a"),question("b")],"sequence":0,"stepIndex":0,"turnId":"owner"},"meta":meta}),
            ]);
        }
        let first = json!({"at":"first-answer","deliveryIds":["delivery_1"]});
        let later = json!({"at":"later-answer","deliveryIds":["delivery_1","delivery_2"]});
        stream_response(&[
            json!({"type":"input.resolved","data":{"resolutions":[{"kind":"question","requestId":"a","outcome":"answered"}],"sequence":0,"stepIndex":0,"turnId":"owner"},"meta":first}),
            json!({"type":"input.resolved","data":{"resolutions":[{"kind":"question","requestId":"b","outcome":"answered"}],"sequence":0,"stepIndex":0,"turnId":"owner"},"meta":later}),
            json!({"type":"action.result","data":{"result":{"kind":"tool-result","callId":"receiving","toolName":"ask","output":"done"},"status":"completed","sequence":0,"stepIndex":0,"turnId":"owner"},"meta":later}),
            json!({"type":"turn.completed","data":{"sequence":0,"turnId":"owner"},"meta":later}),
            json!({"type":"session.waiting","data":{"continuationToken":"session_1","wait":"next-user-message"},"meta":later}),
        ])
    });
    let session = create_session(transport, 4);
    let response = session
        .respond(
            vec![InputResponse {
                request_id: "a".into(),
                text: Some("A".into()),
                option_id: None,
            }],
            SendTurnOptions::default(),
        )
        .await
        .unwrap();
    let result = response.result::<Value>().await.unwrap();
    assert_eq!(result.status, TurnStatus::Waiting);
    assert_eq!(
        result.events.len(),
        1,
        "later answers and completion remain unread"
    );
    assert_eq!(result.input_requests.len(), 1);
    assert_eq!(result.input_requests[0].request_id, "b");
    assert_eq!(session.state().stream_index, 5);
}
