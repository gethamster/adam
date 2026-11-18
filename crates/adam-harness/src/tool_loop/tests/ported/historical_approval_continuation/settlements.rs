use super::*;
use crate::approval_candidates::{ApprovalSettlementOutcome, settle_direct_approval_response};
use crate::approval_delivery_coordinator::{ApprovalDeliveryKind, coordinate_approval_delivery};

fn settle_a(f: &Fixture) -> HarnessSession {
    let a = f
        .response("gateA", "approve")
        .input_responses
        .unwrap()
        .remove(0);
    let result = settle_direct_approval_response(
        &actor("allowed"),
        ApprovalSettlementOutcome::Allowed,
        &a.request_id,
        100,
        f.session.state.as_ref(),
    );
    // Recover the independently settled audit and still-pending batch from durable history.
    serde_json::from_value(serde_json::to_value(f.session.with_state(result.state)).unwrap())
        .unwrap()
}

#[tokio::test]
async fn retains_a_settled_pending_response_in_arrival_order_when_b_arrives() {
    let mut f = Fixture::new("settled-arrival-order", false);
    f.gate(&["gateA", "gateB"]).await;
    let mut input = f.response("gateA", "approve");
    input
        .input_responses
        .as_mut()
        .unwrap()
        .extend(f.response("gateB", "approve").input_responses.unwrap());
    let result =
        coordinate_approval_delivery(101, &settle_a(&f), Some(&input), &HarnessToolMap::new())
            .await
            .unwrap();
    assert_eq!(result.kind, ApprovalDeliveryKind::Continue);
    assert_eq!(
        result.step_input.unwrap().input_responses,
        input.input_responses
    );
}

#[tokio::test]
async fn projects_one_recorded_answer_instead_of_an_attributed_settled_repeat() {
    let mut f = Fixture::new("attributed-answer-dedup", false);
    f.gate(&["gateA", "gateB"]).await;
    let response = f
        .response("gateA", "approve")
        .input_responses
        .unwrap()
        .remove(0);
    let input = StepInput {
        attributed_input_responses: Some(vec![adam_protocol::AttributedInputResponse {
            source_delivery_id: None,
            auth: None,
            response,
        }]),
        ..Default::default()
    };
    let settled = settle_a(&f);
    let first_audit = crate::approval_candidates::get_approval_audit_state(settled.state.as_ref());
    let result = coordinate_approval_delivery(101, &settled, Some(&input), &HarnessToolMap::new())
        .await
        .unwrap();
    let projected = result.step_input.unwrap();
    assert_eq!(projected.attributed_input_responses, Some(Vec::new()));
    // Eve #4825 consumes the later carrier; only the saved first answer continues.
    assert_eq!(
        projected.input_responses,
        f.response("gateA", "approve").input_responses
    );
    assert!(result.feedback.is_empty());
    assert_eq!(
        crate::approval_candidates::get_approval_audit_state(result.session.state.as_ref())
            .settlements
            .len(),
        1
    );
    assert_eq!(
        crate::approval_candidates::get_approval_audit_state(result.session.state.as_ref())
            .settlements,
        first_audit.settlements
    );
    assert!(f.authorizations.lock().is_empty());
    assert!(f.executions.lock().is_empty());
}

#[tokio::test]
async fn a_later_direct_answer_note_cannot_replace_a_recorded_absent_note() {
    let mut f = Fixture::new("direct-answer-dedup", false);
    f.gate(&["gateA", "gateB"]).await;
    let canonical = f.response("gateA", "approve");
    let mut input = canonical.clone();
    input.input_responses.as_mut().unwrap()[0].text = Some("existing answer".into());
    let settled = settle_a(&f);
    let first_audit = crate::approval_candidates::get_approval_audit_state(settled.state.as_ref());
    let result = coordinate_approval_delivery(101, &settled, Some(&input), &HarnessToolMap::new())
        .await
        .unwrap();
    assert_eq!(result.step_input, Some(canonical));
    assert!(result.feedback.is_empty());
    assert_eq!(
        crate::approval_candidates::get_approval_audit_state(result.session.state.as_ref())
            .settlements,
        first_audit.settlements
    );
    assert!(f.authorizations.lock().is_empty());
    assert!(f.executions.lock().is_empty());
}

#[tokio::test]
async fn partial_answers_do_not_park_an_active_turn_behind_an_unanswered_historical_question() {
    let mut f = Fixture::new("historical-mixed-routing", false);
    f.gate(&["gateA", "gateB"]).await;
    f.calls(&["ask_question"]);
    f.drive(Some(user_input("Ask which color"))).await;
    let response = f.response("gateA", "approve");
    let result = crate::input_requests::resolve_pending_input(
        false,
        None,
        None,
        Some("turn_2"),
        true,
        &f.session,
        Some(&response),
    )
    .unwrap();
    assert_eq!(
        result.outcome,
        crate::hitl::pending_input_resolution::ResolutionOutcome::Continue
    );
    assert_eq!(
        get_pending_input_batches(result.session.state.as_ref())
            .iter()
            .map(|b| b.requests.len())
            .sum::<usize>(),
        3
    );
    assert_eq!(
        crate::pending_input_batches::get_deferred_step_input(&result.session),
        Some(response)
    );
}
