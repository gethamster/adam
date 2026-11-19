//! Classification controls; actual Engine/SQLite timing uses the owning integration fixture.
use super::*;
use crate::session::held_request_admission::{HeldAdmission, InboxPosition};
use serde_json::json;

fn queued(message: &str) -> DeliverHookPayload {
    serde_json::from_value(json!({"kind":"deliver","turnPolicy":"queue", "auth":{
        "attributes":{},"authenticator":"test","principalId":"alice","principalType":"user"},
        "payloads":[{"message":message}]}))
    .unwrap()
}
fn bind(queue: &mut SessionInputQueue, delivery: DeliverHookPayload, slot: u64) -> u64 {
    let admission = queue.enqueue_delivery(delivery).unwrap();
    queue.bind_native_position(
        admission.sequence,
        InboxPosition::cut("session".into(), "run".into(), slot),
    );
    admission.sequence
}
fn hold(queue: &mut SessionInputQueue) {
    queue.held_admission =
        HeldAdmission::Bound(vec![InboxPosition::cut("session".into(), "run".into(), 10)]);
}
fn take(queue: &mut SessionInputQueue) -> Option<TurnSelection> {
    match queue
        .take_next(&Default::default(), &Default::default())
        .unwrap()
    {
        Some(SessionInputSelection::Turn(selection)) => Some(selection),
        None => None,
        other => panic!("unexpected {other:?}"),
    }
}
#[test]
fn native_cut_is_inclusive_and_only_later_queue_text_can_join_a_hold() {
    let mut queue = SessionInputQueue::new();
    let before = bind(&mut queue, queued("approve"), 9);
    let at = bind(&mut queue, queued("at publication cut"), 10);
    hold(&mut queue);
    assert!(take(&mut queue).is_none());
    let after = bind(&mut queue, queued("never mind"), 11);
    assert_eq!(take(&mut queue).unwrap().sequences, vec![after]);
    assert_eq!(queue.pending_count(), 2);
    queue.held_admission = HeldAdmission::None;
    assert_eq!(take(&mut queue).unwrap().sequences, vec![before, at]);
}
#[test]
fn late_pumped_old_delivery_does_not_coalesce_into_a_fresh_answer() {
    let mut queue = SessionInputQueue::new();
    let after = bind(&mut queue, queued("fresh answer"), 11);
    let old = bind(&mut queue, queued("old ordinary text"), 9);
    hold(&mut queue);
    assert_eq!(take(&mut queue).unwrap().sequences, vec![after]);
    assert!(take(&mut queue).is_none());
    queue.held_admission = HeldAdmission::None;
    assert_eq!(take(&mut queue).unwrap().sequences, vec![old]);
}
#[test]
fn explicit_mixed_answer_preserves_old_text_and_payload_provenance_for_later() {
    let mut queue = SessionInputQueue::new();
    let mut delivery = queued("old ordinary text");
    delivery.payloads[0].input_responses = Some(vec![
        serde_json::from_value(json!({"requestId":"q", "optionId":"approve"})).unwrap(),
    ]);
    delivery.payloads[0].approval_response_source_id = Some("original-source".into());
    delivery.payloads[0].context = Some(vec!["original context".into()]);
    let sequence = bind(&mut queue, delivery, 9);
    queue.bind_native_receipt(
        sequence,
        adam_protocol::AcceptedDeliveryReceipt::new("session".into(), "original-source".into())
            .unwrap(),
        None,
    );
    hold(&mut queue);
    let answer = take(&mut queue).unwrap();
    assert_eq!(answer.sequences, vec![sequence]);
    assert!(answer.delivery.payloads[0].message.is_none());
    assert_eq!(
        answer.delivery.payloads[0]
            .input_responses
            .as_ref()
            .unwrap()[0]
            .request_id,
        "q"
    );
    assert!(
        answer.delivery.payloads[0]
            .approval_response_source_id
            .is_none()
    );
    assert_eq!(
        crate::session::delivery_receipts::receipt_for_response(
            &answer.receipt_evidence,
            "session",
            None,
            &answer.delivery.payloads[0]
                .input_responses
                .as_ref()
                .unwrap()[0],
        )
        .unwrap()
        .receipt_id,
        "original-source"
    );
    assert!(take(&mut queue).is_none());
    queue.held_admission = HeldAdmission::None;
    let later = take(&mut queue).unwrap();
    assert_eq!(
        later.delivery.payloads[0].message,
        Some("old ordinary text".into())
    );
    assert_eq!(
        later.delivery.payloads[0].context,
        Some(vec!["original context".into()])
    );
    assert_eq!(
        later
            .delivery
            .auth
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap()
            .principal_id,
        "alice"
    );
    assert!(later.delivery.payloads[0].input_responses.is_none());
}
#[test]
fn held_steering_uses_native_position_without_changing_generation_queue_policy() {
    let mut queue = SessionInputQueue::new();
    let before = bind(&mut queue, queued("old approve"), 9);
    let after = bind(&mut queue, queued("never mind"), 11);
    hold(&mut queue);
    assert!(!is_steering_delivery(&queued("never mind"), None));
    let owner = queued("owner").auth.unwrap().unwrap();
    let taken = queue
        .take_steering(&BTreeSet::from([before, after]), None, Some(&owner))
        .unwrap()
        .unwrap();
    assert_eq!(taken.sequences, vec![after]);
    assert!(take(&mut queue).is_none());
    queue.held_admission = HeldAdmission::Unknown;
    let mut forged = queued("approve");
    forged.payloads[0]
        .extra
        .insert("nativePosition".into(), json!({"runId":"run","slot":9999}));
    queue.enqueue_delivery(forged).unwrap();
    assert!(take(&mut queue).is_none());
    queue.held_admission = HeldAdmission::Bound(vec![InboxPosition::cut(
        "session".into(),
        "foreign-run".into(),
        0,
    )]);
    assert!(take(&mut queue).is_none());
}
