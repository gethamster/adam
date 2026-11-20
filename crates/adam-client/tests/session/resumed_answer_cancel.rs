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
        stream_body(Box::pin(
            stream::iter(vec![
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
        2,
        "foreign event still advances the source cursor without identifying this turn"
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
