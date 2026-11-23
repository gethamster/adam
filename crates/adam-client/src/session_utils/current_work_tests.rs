//! Live runtime waiting follows requested work and its exact source, not a synthetic boundary.
use super::*;
use serde_json::{Value, json};
fn event(kind: &str, extra: Value) -> StreamEvent {
    let mut data = json!({"turnId":"owner","sequence":0,"stepIndex":0});
    for (k, v) in extra.as_object().unwrap() {
        data[k] = v.clone();
    }
    serde_json::from_value(json!({"type":kind,"data":data})).unwrap()
}
fn waiting_call() -> Vec<StreamEvent> {
    vec![
        event("turn.started", json!({})),
        event("step.started", json!({"modelId":"fixture-model"})),
        event(
            "actions.requested",
            json!({"actions":[{"kind":"tool-call","callId":"runtime-call","toolName":"work","input":{}}]}),
        ),
        event("step.completed", json!({"finishReason":"tool-calls"})),
    ]
}
fn result(extra: Value) -> StreamEvent {
    let mut fields = json!({"result":{"kind":"tool-result","callId":"runtime-call","toolName":"work","output":"done"},"status":"completed"});
    for (k, v) in extra.as_object().unwrap() {
        fields[k] = v.clone();
    }
    event("action.result", fields)
}
#[test]
fn current_work_runtime_wait_is_derived_without_an_obsolete_boundary() {
    let events = waiting_call();
    let summary = summarize_turn_events(&events);
    assert!(summary.boundary.is_none());
    assert_eq!(summary.status, Some(TurnStatus::Waiting));
}
#[test]
fn current_work_last_answer_keeps_the_unfinished_receiving_call_waiting() {
    let mut events = waiting_call();
    let question = |id: &str| json!({"kind":"question","requestId":id,"prompt":id,"action":{"kind":"tool-call","callId":"runtime-call","toolName":"work","input":{}}});
    events.push(event(
        "input.requested",
        json!({"requests":[question("first"),question("second")]}),
    ));
    for (id, remaining) in [("first", 1), ("second", 0)] {
        events.push(event(
            "input.resolved",
            json!({"resolutions":[{"kind":"question","requestId":id,"outcome":"answered"}]}),
        ));
        let summary = summarize_turn_events(&events);
        assert_eq!(summary.input_requests.len(), remaining);
        assert_eq!(
            summary.status,
            Some(TurnStatus::Waiting),
            "the receiving call has not returned yet"
        );
    }
    events.push(result(json!({})));
    let summary = summarize_turn_events(&events);
    assert!(summary.input_requests.is_empty());
    assert_eq!(summary.status, None);
}
#[test]
fn current_work_foreign_and_stale_results_cannot_settle_the_current_call() {
    for foreign in [
        json!({"turnId":"foreign"}),
        json!({"sequence":1}),
        json!({"stepIndex":1}),
    ] {
        let mut events = waiting_call();
        events.push(result(foreign));
        assert_eq!(
            summarize_turn_events(&events).status,
            Some(TurnStatus::Waiting)
        );
        events.push(result(json!({})));
        assert_eq!(summarize_turn_events(&events).status, None);
    }
}

#[test]
fn current_work_distinguishes_model_interaction_and_runtime_waiting() {
    let mut events = waiting_call();
    events.pop();
    let working = summarize_turn_events(&events);
    assert_eq!(working.work.waiting, Some(WaitingOn::Session));
    assert_eq!(working.status, None);
    events.push(event(
        "step.completed",
        json!({"finishReason":"tool-calls"}),
    ));
    assert_eq!(
        summarize_turn_events(&events).work.waiting,
        Some(WaitingOn::Work)
    );
    events.push(event("input.requested",json!({"requests":[{"kind":"tool-approval","requestId":"approval","prompt":"Approve?","action":{"kind":"tool-call","callId":"runtime-call","toolName":"work","input":{}}}]})));
    let held = summarize_turn_events(&events);
    assert_eq!(held.work.waiting, Some(WaitingOn::Interaction));
    assert_eq!(held.work.runtime_calls.len(), 1);
    events.push(event("approval.candidate",json!({"candidateId":"rejected","requestId":"approval","outcome":"rejected","responderPrincipalId":"foreign"})));
    assert_eq!(
        summarize_turn_events(&events).work.waiting,
        Some(WaitingOn::Interaction)
    );
    events.push(event(
        "approval.settled",
        json!({"requestId":"approval","outcome":"approved","responderPrincipalId":"owner"}),
    ));
    assert_eq!(
        summarize_turn_events(&events).work.waiting,
        Some(WaitingOn::Work)
    );
    events.push(result(json!({})));
    events.push(event(
        "step.started",
        json!({"modelId":"fixture-model","stepIndex":1}),
    ));
    assert_eq!(
        summarize_turn_events(&events).work.waiting,
        Some(WaitingOn::Session)
    );
}
#[test]
fn current_work_ignores_descendant_observations_and_opaque_receipt_text() {
    let mut events = waiting_call();
    events.push(event("actions.requested",json!({"actions":[{"kind":"tool-call","callId":"nested","parentCallId":"runtime-call","toolName":"nested","input":{}}]})));
    let pending = summarize_turn_events(&events);
    assert_eq!(pending.work.runtime_calls.len(), 1);
    assert_eq!(pending.work.runtime_calls[0].call_id, "runtime-call");
    let mut receipt = result(json!({}));
    if let StreamEventBody::ActionResult(data) = &mut receipt.body {
        if let adam_protocol::RuntimeActionResult::ToolResult(result) = &mut data.result {
            result.output = json!({"status":"working","taskId":"untrusted-output"});
        }
    }
    events.push(receipt);
    let acknowledged = summarize_turn_events(&events);
    assert!(acknowledged.work.runtime_calls.is_empty());
    assert_eq!(acknowledged.work.waiting, Some(WaitingOn::Session));
}
#[test]
fn current_work_late_events_do_not_resurrect_retired_turns_or_closed_calls() {
    let mut events = waiting_call();
    events.push(result(json!({})));
    events.push(events[2].clone());
    assert!(summarize_turn_events(&events).work.runtime_calls.is_empty());
    events.push(event("turn.completed", json!({})));
    events.push(events[0].clone());
    events.push(events[1].clone());
    events.push(events[2].clone());
    let ended = summarize_turn_events(&events);
    assert_eq!(ended.work, CurrentWork::default());
    events.push(event("turn.started", json!({"turnId":"next","sequence":1})));
    events.push(events[0].clone());
    assert_eq!(
        summarize_turn_events(&events).work.turn_id.as_deref(),
        Some("next")
    );
    events.push(serde_json::from_value(json!({"type":"session.completed"})).unwrap());
    events.push(event(
        "turn.started",
        json!({"turnId":"impossible","sequence":2}),
    ));
    assert_eq!(summarize_turn_events(&events).work, CurrentWork::default());
}

#[test]
fn current_work_status_retires_old_boundaries_when_owner_progresses() {
    let mut events = waiting_call();
    events.push(serde_json::from_value(json!({"type":"session.waiting","data":{"continuationToken":"session","wait":"next-user-message"}})).unwrap());
    assert_eq!(
        summarize_turn_events(&events).status,
        Some(TurnStatus::Waiting)
    );
    events.push(result(json!({})));
    assert_eq!(summarize_turn_events(&events).status, None);
    events.push(event("turn.completed", json!({})));
    assert_eq!(
        summarize_turn_events(&events).status,
        Some(TurnStatus::Completed)
    );
    events.push(event("turn.started", json!({"turnId":"next","sequence":1})));
    assert_eq!(summarize_turn_events(&events).status, None);
    events.push(event(
        "turn.failed",
        json!({"turnId":"next","sequence":1,"message":"failed","code":"fixture"}),
    ));
    assert_eq!(
        summarize_turn_events(&events).status,
        Some(TurnStatus::Failed)
    );
}

#[test]
fn current_work_noninteractive_authorization_does_not_create_a_human_wait() {
    let mut events = waiting_call();
    events.push(event(
        "authorization.required",
        json!({"name":"provider","description":"No callback offered"}),
    ));
    assert_eq!(
        summarize_turn_events(&events).work.waiting,
        Some(WaitingOn::Work)
    );
}

#[test]
fn native_human_pause_matches_only_its_current_input_source_and_keeps_runtime_work() {
    let mut work = WorkProjection::default();
    for event in waiting_call() {
        work.observe(&event.body);
    }
    let question = |id: &str| json!({"kind":"question","requestId":id,"prompt":id,"action":{"kind":"tool-call","callId":"runtime-call","toolName":"work","input":{}}});
    let requested = event(
        "input.requested",
        json!({"requests":[question("a"),question("b")]}),
    );
    work.observe(&requested.body);
    assert!(work.is_input_pause(&requested.body));
    let a = event(
        "input.resolved",
        json!({"resolutions":[{"kind":"question","requestId":"a","outcome":"answered"}]}),
    );
    work.observe(&a.body);
    assert!(work.is_input_pause(&a.body));
    for changed in [
        json!({"turnId":"foreign"}),
        json!({"sequence":1}),
        json!({"stepIndex":1}),
    ] {
        let mut foreign = a.clone();
        let mut value = serde_json::to_value(&foreign).unwrap();
        for (key, changed) in changed.as_object().unwrap() {
            value["data"][key] = changed.clone();
        }
        foreign = serde_json::from_value(value).unwrap();
        work.observe(&foreign.body);
        assert!(!work.is_input_pause(&foreign.body));
    }
    let b = event(
        "input.resolved",
        json!({"resolutions":[{"kind":"question","requestId":"b","outcome":"answered"}]}),
    );
    work.observe(&b.body);
    assert!(!work.is_input_pause(&b.body));
    assert_eq!(work.waiting(), Some(WaitingOn::Work));
    work.observe(&result(json!({})).body);
    assert_eq!(work.waiting(), Some(WaitingOn::Session));
}
