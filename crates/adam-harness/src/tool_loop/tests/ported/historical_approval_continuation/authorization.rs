use super::*;

#[tokio::test]
async fn authorizes_a_newer_batch_then_finishes_tool_work_while_an_older_approval_waits() {
    let mut f = Fixture::new("authorized-newer-batch", true);
    f.gate(&["gateA"]).await;
    f.calls(&["gateB"]);
    let parked = f.drive(Some(user_input("Prepare authorized B"))).await;
    assert!(parked.next.is_park());
    let b = f.response("gateB", "approve");
    f.calls(&["read"]);
    f.answer("Authorized B and read completed");
    let result = f.drive_as(Some(b), Some(actor("allowed"))).await;
    assert_answer(&result, "Authorized B and read completed");
    assert_eq!(*f.executions.lock(), vec!["gateB", "read"]);
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
    assert_eq!(f.authorizations.lock().len(), 1);
    assert_eq!(f.authorizations.lock()[0].0, "allowed");
    assert_eq!(events_of(&f.collector, "approval.settled").len(), 1);
    f.answer("Saved A completed");
    f.drive_as(Some(f.response("gateA", "approve")), Some(actor("allowed")))
        .await;
    assert_eq!(*f.executions.lock(), vec!["gateB", "read", "gateA"]);
}

#[tokio::test]
async fn authorizes_the_older_batch_without_running_a_newer_approval() {
    let mut f = Fixture::new("authorized-older-batch", true);
    f.gate(&["gateB"]).await;
    f.calls(&["gateA"]);
    f.drive(Some(user_input("Prepare ordinary A"))).await;
    f.calls(&["read"]);
    f.answer("Older authorized B completed");
    let result = f
        .drive_as(Some(f.response("gateB", "approve")), Some(actor("allowed")))
        .await;
    assert_answer(&result, "Older authorized B completed");
    assert_eq!(*f.executions.lock(), vec!["gateB", "read"]);
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
    assert_eq!(f.authorizations.lock().len(), 1);
    assert_eq!(f.authorizations.lock()[0].0, "allowed");
}

#[tokio::test]
async fn a_wrong_responder_cannot_execute_or_consume_the_authorized_request() {
    let mut f = Fixture::new("wrong-responder", true);
    f.gate(&["gateA"]).await;
    f.calls(&["gateB"]);
    f.drive(Some(user_input("Prepare authorized B"))).await;
    let b = f.response("gateB", "approve");
    let calls_before = f.model.calls();
    let result = f.drive_as(Some(b.clone()), Some(actor("wrong"))).await;
    assert!(result.next.is_park());
    assert_eq!(f.model.calls(), calls_before);
    assert_eq!(f.pending().len(), 2);
    assert!(f.executions.lock().is_empty());
    assert!(events_of(&f.collector, "approval.settled").is_empty());
    assert_eq!(f.authorizations.lock()[0].0, "wrong");
    f.answer("Correct responder accepted");
    let result = f.drive_as(Some(b), Some(actor("allowed"))).await;
    assert_answer(&result, "Correct responder accepted");
    assert_eq!(*f.executions.lock(), vec!["gateB"]);
    assert_eq!(f.authorizations.lock()[1].0, "allowed");
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
}

#[tokio::test]
async fn attributed_answers_keep_their_own_principal_instead_of_borrowing_the_active_responder() {
    let mut f = Fixture::new("attributed-responder-fencing", true);
    f.gate(&["gateA"]).await;
    f.calls(&["gateB"]);
    f.drive(Some(user_input("Prepare B"))).await;
    let response = f
        .response("gateB", "approve")
        .input_responses
        .unwrap()
        .remove(0);
    let attributed = |auth| StepInput {
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            source_delivery_id: None,
            auth,
            response: response.clone(),
        }]),
        ..Default::default()
    };
    let calls = f.model.calls();
    let rejected = f
        .drive_as(Some(attributed(None)), Some(actor("allowed")))
        .await;
    assert!(rejected.next.is_park());
    assert_eq!(f.model.calls(), calls);
    assert!(f.authorizations.lock().is_empty());
    assert!(f.executions.lock().is_empty());
    assert_eq!(f.pending().len(), 2);
    f.calls(&["read"]);
    f.answer("Attributed B completed");
    let result = f
        .drive_as(
            Some(attributed(Some(actor("allowed")))),
            Some(actor("wrong")),
        )
        .await;
    assert_answer(&result, "Attributed B completed");
    assert_eq!(*f.executions.lock(), vec!["gateB", "read"]);
    assert_eq!(f.authorizations.lock()[0].0, "allowed");
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
}

#[tokio::test]
async fn ordinary_and_response_authorized_batches_remain_independent_in_both_resolution_orders() {
    for ordinary_first in [false, true] {
        let mut f = Fixture::new(&format!("mixed-authority-{ordinary_first}"), true);
        // The frozen E2E fixture has ordinary A and response-authorized B, unlike its
        // all-authorized adversarial fixture. Exercise both owning policy shapes.
        f.harness.config.tools.get_mut("gateA").unwrap().approval = Some(Approval::always());
        f.gate(&["gateA"]).await;
        f.calls(&["gateB"]);
        f.drive(Some(user_input("Prepare authorized B"))).await;
        let first = if ordinary_first { "gateA" } else { "gateB" };
        let remaining = if ordinary_first { "gateB" } else { "gateA" };
        f.calls(&["read"]);
        f.answer("First batch and read completed");
        let responder = (!ordinary_first).then(|| actor("allowed"));
        let result = f
            .drive_as(Some(f.response(first, "approve")), responder)
            .await;
        assert_answer(&result, "First batch and read completed");
        assert_eq!(*f.executions.lock(), vec![first, "read"]);
        assert_eq!(f.pending()[0].action.tool_name, remaining);
        f.answer("Remaining batch completed");
        f.drive_as(
            Some(f.response(remaining, "approve")),
            ordinary_first.then(|| actor("allowed")),
        )
        .await;
        assert_eq!(*f.executions.lock(), vec![first, "read", remaining]);
        assert!(f.pending().is_empty());
        assert_eq!(f.authorizations.lock().len(), 1);
        assert_eq!(f.authorizations.lock()[0].0, "allowed");
    }
}

#[tokio::test]
async fn an_unanswered_authorized_request_cannot_silence_a_new_user_tool_turn() {
    let mut f = Fixture::new("authorized-pending-unrelated", true);
    f.gate(&["gateB"]).await;
    f.calls(&["read"]);
    f.answer("Read completed while authorized change waits");
    let result = f.drive(Some(user_input("Read unrelated draft"))).await;
    assert_answer(&result, "Read completed while authorized change waits");
    assert_eq!(*f.executions.lock(), vec!["read"]);
    assert!(f.authorizations.lock().is_empty());
    assert_eq!(f.pending()[0].action.tool_name, "gateB");
    f.answer("Authorized change completed");
    f.drive_as(Some(f.response("gateB", "approve")), Some(actor("allowed")))
        .await;
    assert_eq!(*f.executions.lock(), vec!["read", "gateB"]);
    assert_eq!(f.authorizations.lock().len(), 1);
}
