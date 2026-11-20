//! Public cancellation must retire A before a late child publication can be released.
use super::*;
use adam_harness::proxy_input_requests::get_proxy_input_requests;
use adam_session::durable_session_store::DurableSessionState;
use http::StatusCode;
use std::path::Path;

pub(super) async fn run(root: &Path, peer: &peer::Peer) {
    let mut fixture = runtime::Fixture::open(root).await;
    let parent = fixture.create("static").await;
    let create = peer.wait_creates("static", 1).await.remove(0);
    fixture.wait_event(&parent, "subagent.called", 0).await;
    let local = "cancelled-approval-A";
    let request_id = journeys::namespace(&create, "static", local);
    assert_eq!(
        fixture
            .callback(
                &create,
                journeys::relay(
                    &create,
                    "static",
                    vec![journeys::opened(local, "approval"),]
                )
            )
            .await
            .status,
        StatusCode::ACCEPTED
    );
    let requested = fixture.wait_event(&parent, "input.requested", 0).await;
    assert_eq!(requested["data"]["requests"][0]["requestId"], request_id);
    let turn = requested["data"]["turnId"]
        .as_str()
        .expect("actual parent mirror turn");

    // Stopping the real public worker leaves admission available and establishes unreadness:
    // B has a committed inbox receipt, while no executor can consume or publish its message.
    fixture.pause_worker().await;
    let unread_boundary = fixture.events(&parent).await;
    let accepted_b = fixture
        .send(
            &parent,
            json!({
                "deliveryId":"unrelated-B","message":"unrelated already accepted B","turnPolicy":"queue",
            }),
            Some("Bearer owner"),
        )
        .await;
    assert_eq!(accepted_b.status, StatusCode::ACCEPTED);
    let admitted_b: Value = serde_json::from_slice(&accepted_b.body_bytes()).unwrap();
    assert_eq!(admitted_b["receipt"]["sessionId"], parent);
    assert!(
        admitted_b["receipt"]["receiptId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert_eq!(
        fixture.events(&parent).await,
        unread_boundary,
        "actual admitted B is still unread before cancellation"
    );

    let cancelled = fixture.cancel(&parent, turn).await;
    let cancellation: Value = serde_json::from_slice(&cancelled.body_bytes()).unwrap();
    if cancellation["status"] == "no_active_turn" {
        fixture.close().await;
        panic!(
            "public cancel returned NoActiveTurn for held current3 owner {turn}; no retirement or late-callback safety is claimed"
        );
    }
    assert_eq!(
        cancelled.status,
        StatusCode::ACCEPTED,
        "actual public cancel response: {cancellation}"
    );
    assert_eq!(cancellation["status"], "accepted");
    fixture.resume_worker();
    let retired = wait_retirement(&fixture, &parent, &request_id, turn).await;
    assert!(!retired.has_proxy_input_requests);

    // Native already-epilogued proxy waits may intentionally avoid a duplicate turn.cancelled.
    // The completed owning settlement checkpoint above, not Accepted, proves retirement.
    let after_retirement = fixture.events(&parent).await;
    for event in after_retirement
        .iter()
        .skip(unread_boundary.len())
        .filter(|event| event["type"] == "turn.cancelled")
    {
        assert_eq!(
            event["data"]["turnId"], turn,
            "cancellation is bound to the actual A mirror"
        );
    }
    let completed_b = wait_b(&fixture, &parent).await;
    let b_source = format!(
        "eve:browser:{}",
        adam_channel_eve::request::derive_operation_continuation_token(
            &authored::actor("answer-owner"),
            "unrelated-B"
        )
    );
    assert_eq!(
        completed_b["meta"]["deliveryIds"],
        json!([b_source]),
        "unread accepted B survives cancellation as its original delivery"
    );

    fixture.pause_worker().await;
    let before_late = fixture.events(&parent).await;
    let before_steps = fixture.engine.store().list_steps(&parent).await.unwrap();
    let before_requests = peer.requests().len();
    let late_local = "late-unowned-question";
    let mut old_settlement = journeys::settled(local, None);
    old_settlement["data"]["outcome"] = json!("declined");
    let late = fixture
        .callback(
            &create,
            journeys::relay(
                &create,
                "static",
                vec![old_settlement, journeys::opened(late_local, "question")],
            ),
        )
        .await;
    assert!(
        matches!(late.status, StatusCode::ACCEPTED | StatusCode::NOT_FOUND),
        "late callback is acknowledged or retired: {:?}",
        late.status
    );
    fixture.drain(&parent).await;
    assert_eq!(
        fixture.events(&parent).await,
        before_late,
        "late opened/settled facts cannot emit routes, answers, text, or another model step"
    );
    assert_eq!(
        peer.requests().len(),
        before_requests,
        "late callback cannot route child traffic"
    );
    let late_id = journeys::namespace(&create, "static", late_local);
    for step in fixture
        .engine
        .store()
        .list_steps(&parent)
        .await
        .unwrap()
        .iter()
        .filter(|step| !before_steps.iter().any(|old| old.step_id == step.step_id))
    {
        if let Some(state) = step
            .output
            .as_ref()
            .and_then(|output| output.get("ok"))
            .and_then(|transition| transition.get("sessionState"))
            .filter(|state| !state.is_null())
        {
            let state: DurableSessionState = serde_json::from_value(state.clone()).unwrap();
            let routes = get_proxy_input_requests(state.session_state());
            assert!(
                !routes.contains_key(&request_id) && !routes.contains_key(&late_id),
                "late callback cannot restore a retired private route"
            );
        }
    }
    let before_cold = fixture.events(&parent).await;
    fixture.close().await;
    let reopened = runtime::Fixture::open(root).await;
    assert_eq!(
        reopened.events(&parent).await,
        before_cold,
        "retired A and completed original B survive SQLite reopen"
    );
    assert_eq!(peer.creates("static").len(), 1);
    assert!(peer.answers("static").is_empty());
    reopened.close().await;
}

async fn wait_retirement(
    fixture: &runtime::Fixture,
    parent: &str,
    request_id: &str,
    turn: &str,
) -> DurableSessionState {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            for step in fixture.engine.store().list_steps(parent).await.unwrap() {
                if step.step_name != "settleCancelledTurn"
                    || step.status != adam_workflow::StepStatus::Completed
                {
                    continue;
                }
                let Some(input) = step.input.get("sessionState") else {
                    continue;
                };
                let before: DurableSessionState = serde_json::from_value(input.clone()).unwrap();
                let routes = get_proxy_input_requests(before.session_state());
                let Some(route) = routes.get(request_id) else {
                    continue;
                };
                assert_eq!(
                    route
                        .remote_interaction
                        .as_ref()
                        .unwrap()
                        .parent_position
                        .turn_id,
                    turn
                );
                let after: DurableSessionState =
                    serde_json::from_value(step.output.unwrap()["sessionState"].clone()).unwrap();
                assert!(!get_proxy_input_requests(after.session_state()).contains_key(request_id));
                return after;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(
        "Accepted is insufficient: exact owning cancellation must commit actual route retirement",
    )
}

async fn wait_b(fixture: &runtime::Fixture, parent: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(15),async {
        loop {
            let events = fixture.events(parent).await;
            if let Some(received) = events.iter().find(|event|event["type"] == "message.received" && event["data"]["message"] == "unrelated already accepted B") {
                let completions = events.iter().filter(|event|event["type"] == "message.completed" && event["data"]["turnId"] == received["data"]["turnId"]).collect::<Vec<_>>();
                assert!(completions.len() <= 1,"B cannot be consumed twice");
                if let Some(completed) = completions.first() { return (*completed).clone(); }
            }
            tokio::task::yield_now().await;
        }
    }).await.expect("original already-admitted unread B must still complete under the native cancellation contract")
}
