//! Publication follows actual deferred-message consumption after an approved local-result tail.
use super::*;
use crate::pending_input_batches::get_deferred_step_input;
use std::sync::atomic::{AtomicUsize, Ordering};

const FOLLOWUP: &str = "AFTER-CANCEL";
const DRAIN: &str = "CANCELLED-RESULT-ACKNOWLEDGED";

fn cancelled_local_result() -> HarnessSession {
    // Canonical history captured by the native approval/active-executor cancellation journey.
    // This unit starts at that checkpoint; the native fixture owns production of the tail.
    let session = HarnessSession {
        history: serde_json::from_value(json!([
            {"role":"user","kind":"user","content":"Original request"},
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"approved-call","toolName":"change","input":{}},
                {"type":"tool-approval-request","approvalId":"approval","toolCallId":"approved-call"}
            ]},
            {"role":"tool","content":[
                {"type":"tool-approval-response","approvalId":"approval","approved":true},
                {"type":"tool-result","toolCallId":"approved-call","toolName":"change","output":{"type":"error-text","value":"Local fixture tool cancelled."}}
            ]}
        ])).unwrap(),
        ..test_session()
    };
    assert!(has_tail_approval_response(&session.history));
    assert!(!crate::provider_tool_history::awaits_provider_tool_result(
        &session.history
    ));
    set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            session_started: true,
            sequence: 2,
            ..Default::default()
        },
    )
}

fn received(collector: &EventCollector) -> Vec<serde_json::Value> {
    collector
        .events
        .lock()
        .iter()
        .filter(|event| matches!(event, StreamEventBody::MessageReceived(_)))
        .map(|event| serde_json::to_value(event).unwrap())
        .collect()
}

async fn drains_then_publishes(cold: bool) {
    let collector = EventCollector::new();
    let effects = StdArc::new(AtomicUsize::new(0));
    let observed = effects.clone();
    let mut tool = inline_tool("change", json!("must not execute again"));
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let observed = observed.clone();
        async move {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(ToolOutcome::Value(json!("unexpected")))
        }
    }));
    let model = MockModel::respond(|request| {
        if request.last_user_message.as_deref() == Some(FOLLOWUP) {
            assert_eq!(
                request
                    .user_messages
                    .iter()
                    .filter(|message| message.as_str() == FOLLOWUP)
                    .count(),
                1
            );
            MockModelResponse::from("Follow-up consumed.")
        } else {
            assert!(
                request
                    .user_messages
                    .iter()
                    .all(|message| message != FOLLOWUP)
            );
            let result = request
                .tool_results
                .iter()
                .find(|result| result.id == "approved-call")
                .unwrap();
            assert!(result.is_error);
            assert_eq!(result.output, json!("Local fixture tool cancelled."));
            MockModelResponse::from(DRAIN)
        }
    });
    let make = || {
        ToolLoopHarness::new(config(
            RunMode::Conversation,
            tool_map(vec![tool.clone()]),
            model.clone(),
            &collector,
        ))
    };
    let actor = serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "fixture",
        "principalId": "alice",
        "principalType": "user"
    }))
    .unwrap();
    let input = StepInput {
        message: Some(UserContent::text(FOLLOWUP)),
        message_auth: Some(Some(actor)),
        message_source_delivery_id: Some("accepted-followup".into()),
        context: Some(vec!["Durable follow-up context".into()]),
        client_context: Some(vec!["Ephemeral current page".into()]),
        ..Default::default()
    };
    let first = adam_context::scoped(
        test_context(),
        make().run_step(cancelled_local_result(), Some(input.clone())),
    )
    .await
    .unwrap();
    assert!(first.next.is_continue());
    assert_eq!(model.calls().len(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert!(
        received(&collector).is_empty(),
        "result drain must not publish the queued message"
    );
    assert_eq!(
        collector
            .types()
            .iter()
            .filter(|kind| **kind == "turn.started")
            .count(),
        1
    );
    let deferred =
        get_deferred_step_input(&first.session).expect("actual deferral must be retained");
    assert_eq!(deferred.message, input.message);
    assert_eq!(deferred.message_auth, input.message_auth);
    assert_eq!(
        deferred.message_source_delivery_id,
        input.message_source_delivery_id
    );
    assert_eq!(deferred.context, input.context);
    assert_eq!(deferred.client_context, input.client_context);
    assert!(
        !serde_json::to_string(&first.session.history)
            .unwrap()
            .contains(FOLLOWUP)
    );
    let session = if cold {
        serde_json::from_slice(&serde_json::to_vec(&first.session).unwrap()).unwrap()
    } else {
        first.session
    };
    let done = adam_context::scoped(test_context(), make().run_step(session, None))
        .await
        .unwrap();
    assert!(done.next.is_park());
    assert_eq!(model.calls().len(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert!(get_deferred_step_input(&done.session).is_none());
    let received = received(&collector);
    assert_eq!(received.len(), 1);
    assert_eq!(received[0]["data"]["message"], FOLLOWUP);
    assert_eq!(received[0]["data"]["turnId"], "turn_2");
    assert!(received[0]["data"]["kind"].is_null());
    assert_eq!(
        serde_json::to_value(&done.session.history)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "user" && message["content"] == FOLLOWUP)
            .count(),
        1
    );
    assert_eq!(
        collector
            .types()
            .iter()
            .filter(|kind| **kind == "turn.started")
            .count(),
        1
    );
    let events = collector
        .events
        .lock()
        .iter()
        .map(|event| serde_json::to_value(event).unwrap())
        .collect::<Vec<_>>();
    let acknowledgement = events
        .iter()
        .position(|event| event["type"] == "message.completed" && event["data"]["message"] == DRAIN)
        .unwrap();
    let published = events
        .iter()
        .position(|event| event["type"] == "message.received")
        .unwrap();
    assert!(
        acknowledgement < published,
        "deferred message publication follows the result drain"
    );
}

#[tokio::test]
async fn cancelled_local_result_drains_before_the_deferred_message_is_published_once() {
    drains_then_publishes(false).await;
}

#[tokio::test]
async fn serialized_deferred_input_preserves_attribution_and_publishes_once_when_consumed() {
    drains_then_publishes(true).await;
}

#[tokio::test]
async fn distinct_equal_messages_are_both_published_within_one_open_turn() {
    let collector = EventCollector::new();
    let model = MockModel::respond(|request| {
        if request.tool_results.is_empty() {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: "read".into(),
                    input: Some(json!({})),
                    id: Some("read-once".into()),
                }],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("Done.")
        }
    });
    let harness = ToolLoopHarness::new(config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("read", json!("read"))]),
        model.clone(),
        &collector,
    ));
    let first = harness
        .run_step(test_session(), Some(user_input("Same text")))
        .await
        .unwrap();
    assert!(first.next.is_continue());
    let done = harness
        .run_step(first.session, Some(user_input("Same text")))
        .await
        .unwrap();
    assert!(done.next.is_park());
    let received = received(&collector);
    assert_eq!(received.len(), 2);
    assert_eq!(received[0]["data"]["turnId"], received[1]["data"]["turnId"]);
    assert_eq!(
        collector
            .types()
            .iter()
            .filter(|kind| **kind == "turn.started")
            .count(),
        1
    );
    assert_eq!(model.calls().len(), 2);
}
