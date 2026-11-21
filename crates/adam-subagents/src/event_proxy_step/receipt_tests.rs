//! Consumer projection controls; native receipt creation and task ordering have separate actual
//! Engine journeys. Codec fixtures here are lookup data, never authentication capabilities.
use super::tests::*;
use super::*;
use adam_harness::proxy_input_requests::PROXY_INPUT_REQUESTS_KEY;
use adam_protocol::{
    AcceptedDeliveryReceipt, JsonValue, TaskAnswerReceipt, TaskAuthorizationEventDelivery,
};
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::delivery_receipts::NativeAnswerSource;
use adam_workflow::WorldStore as _;
use serde_json::json;

fn source(event: &str) -> NativeAnswerSource {
    serde_json::from_value(json!({"receipt":{"sessionId":"parent-session","receiptId":event},
        "payloadOrdinal":0,"provenanceDigest":"a".repeat(64),"deliveryIds":[event],"complete":true})).unwrap()
}

fn owner(
    task: Option<&str>,
) -> (
    DurableSessionState,
    crate::answer_receipts::ApprovalInteraction,
) {
    let id = task.map_or_else(
        || "approval-1".into(),
        |task| create_task_input_request_id(task, "approval-1"),
    );
    let route:adam_harness::proxy_input_requests::ProxyInputRequest=serde_json::from_value(json!({
        "childContinuationToken":"child-token","childSessionInbox":{"sessionId":"child-session"},
        "requestOwner":{"callId":"call-child","childSessionId":"child-session","turnId":"child-turn"},
        "childRequestId":task.map(|_|"approval-1"),"kind":"tool-approval","taskId":task
    })).unwrap();
    let scope =
        crate::answer_receipts::ApprovalInteraction::for_route("parent-session", &id, &route)
            .unwrap();
    let state = HarnessSession {
        session_id: "parent-session".into(),
        continuation_token: "http:proxy-test".into(),
        state: Some(
            json!({PROXY_INPUT_REQUESTS_KEY:{id:route,"malformed-neighbor":{"future":true}}})
                .as_object()
                .unwrap()
                .clone(),
        ),
        ..Default::default()
    };
    (create_durable_session_state(&state), scope)
}

fn settled(receipt: Option<&str>) -> SubagentAuthorizationEventHookPayload {
    SubagentAuthorizationEventHookPayload {
        input_source: None,
        call_id: "call-child".into(),
        child_session_id: "child-session".into(),
        subagent_name: "worker".into(),
        kind: Default::default(),
        event: SubagentAuthorizationEvent::ApprovalSettled(adam_protocol::ApprovalSettledData {
            deciding_receipt_id: receipt.map(str::to_owned),
            outcome: adam_protocol::ApprovalSettledOutcome::Approved,
            request_id: "approval-1".into(),
            responder_principal_id: "same-label".into(),
            sequence: 0,
            step_index: 0,
            turn_id: "child-turn".into(),
        }),
    }
}

async fn project(
    state: &DurableSessionState,
    event: SubagentAuthorizationEventHookPayload,
    task: Option<&str>,
) -> (SessionStateTransition, Vec<JsonValue>) {
    let store = Arc::new(adam_workflow::MemoryStore::new());
    let mut context = context_for(Arc::new(Aliasing), false).await;
    context.set(
        &adam_context::keys::TURN_DELIVERY_IDS_KEY,
        vec!["all-earlier-and-later-answers".into()],
    );
    let transition = proxy_subagent_event(
        context,
        state,
        RunWritable::new(store.clone(), "parent-session".into(), None),
        &HookPayload::SubagentAuthorizationEvent(event),
        None,
        task,
        true,
    )
    .await
    .unwrap();
    let chunks = store
        .stream_chunks("parent-session", &adam_workflow::stream_name(None), 0, 100)
        .await
        .unwrap();
    let events = chunks
        .chunks
        .iter()
        .flat_map(|chunk| {
            String::from_utf8_lossy(chunk)
                .lines()
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_str(line).unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    (transition, events)
}

#[tokio::test]
async fn native_receipt_settlement_projects_exact_credit_or_explicit_empty_not_ambient_answers() {
    for task in [None, Some("task-1")] {
        for mode in ["exact", "older", "unknown", "ambiguous", "overflow"] {
            let (state, scope) = owner(task);
            let mut durable = read_durable_session(&state).unwrap();
            let receipt =
                AcceptedDeliveryReceipt::new("child-session".into(), "child-event".into()).unwrap();
            durable.state = crate::answer_receipts::acknowledge_answer(
                durable.state.as_ref(),
                &scope,
                Some(&receipt),
                &[source("deciding-original")],
            );
            if mode == "ambiguous" {
                durable.state = crate::answer_receipts::acknowledge_answer(
                    durable.state.as_ref(),
                    &scope,
                    Some(&receipt),
                    &[source("other-original")],
                );
            }
            if mode == "overflow" {
                for n in 0..64 {
                    let receipt =
                        AcceptedDeliveryReceipt::new("child-session".into(), format!("extra-{n}"))
                            .unwrap();
                    durable.state = crate::answer_receipts::acknowledge_answer(
                        durable.state.as_ref(),
                        &scope,
                        Some(&receipt),
                        &[source("extra")],
                    );
                }
            }
            let state = adam_session::durable_session_store::replace_durable_session_snapshot(
                &state, &durable,
            );
            let receipt = match mode {
                "older" => None,
                "unknown" => Some("unacknowledged-event"),
                _ => Some("child-event"),
            };
            let (transition, events) = project(&state, settled(receipt), task).await;
            assert_eq!(events.len(), 1, "{task:?}/{mode}");
            assert_eq!(
                events[0]["meta"]["deliveryIds"],
                if mode == "exact" {
                    json!(["deciding-original"])
                } else {
                    json!([])
                },
                "{task:?}/{mode}"
            );
            assert_eq!(
                events[0]["data"]["decidingReceiptId"],
                if mode == "exact" {
                    json!("deciding-original")
                } else {
                    JsonValue::Null
                }
            );
            assert_eq!(
                transition.serialized_context.unwrap()
                    [adam_context::keys::TURN_DELIVERY_IDS_KEY.name()],
                json!(["all-earlier-and-later-answers"])
            );
            let routes = read_durable_session(&transition.session_state.unwrap())
                .unwrap()
                .state
                .unwrap();
            assert_eq!(
                routes[PROXY_INPUT_REQUESTS_KEY]["malformed-neighbor"],
                json!({"future":true})
            );
        }
    }
}

#[tokio::test]
async fn native_receipt_task_report_completes_only_saved_exact_association_and_wrong_turn_never_emits()
 {
    let (state, scope) = owner(Some("task-1"));
    let mut durable = read_durable_session(&state).unwrap();
    durable.state = crate::answer_receipts::remember_task_answer(
        durable.state.as_ref(),
        &scope,
        "forward",
        &[source("task-original")],
    );
    let state =
        adam_session::durable_session_store::replace_durable_session_snapshot(&state, &durable);
    let (_, before) = project(&state, settled(Some("child-event")), Some("task-1")).await;
    assert_eq!(
        before[0]["meta"]["deliveryIds"],
        json!([]),
        "controller ACK is not child evidence"
    );
    let mut report = TaskAuthorizationEventDelivery {
        task_id: "task-1".into(),
        hook_payload: settled(Some("child-event")),
        answer_receipts: vec![TaskAnswerReceipt {
            forwarding_id: "forward".into(),
            receipt: AcceptedDeliveryReceipt::new("other-child".into(), "child-event".into())
                .unwrap(),
        }],
    };
    let wrong = apply_task_answer_receipts(&state, &report).unwrap();
    let (_, events) = project(&wrong, report.hook_payload.clone(), Some("task-1")).await;
    assert_eq!(events[0]["meta"]["deliveryIds"], json!([]));
    report.answer_receipts[0].receipt.session_id = "child-session".into();
    let exact = apply_task_answer_receipts(&state, &report).unwrap();
    let (_, events) = project(&exact, report.hook_payload.clone(), Some("task-1")).await;
    assert_eq!(events[0]["meta"]["deliveryIds"], json!(["task-original"]));
    let mut wrong_turn = report.hook_payload;
    if let SubagentAuthorizationEvent::ApprovalSettled(data) = &mut wrong_turn.event {
        data.turn_id = "different-turn".into();
    }
    let (transition, events) = project(&exact, wrong_turn, Some("task-1")).await;
    assert_eq!(transition, SessionStateTransition::default());
    assert!(
        events.is_empty(),
        "wrong native event coordinates remain refused"
    );
}
