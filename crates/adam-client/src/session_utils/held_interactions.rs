//! Remaining human interactions, without relying on a premature session boundary.
use super::*;
use serde_json::{Value, json};
fn events(values: Vec<Value>) -> Vec<StreamEvent> {
    values
        .into_iter()
        .map(|v| serde_json::from_value(v).unwrap())
        .collect()
}
fn event(kind: &str, extra: Value) -> Value {
    let mut data = json!({"sequence":0,"stepIndex":0,"turnId":"owner"});
    for (key, value) in extra.as_object().unwrap() {
        data[key] = value.clone();
    }
    json!({"type":kind,"data":data})
}
fn question(id: &str) -> Value {
    json!({"kind":"question","requestId":id,"prompt":id,"allowFreeform":true,"action":{"kind":"tool-call","callId":"call","toolName":"ask","input":{}}})
}
#[test]
fn partial_resolution_keeps_only_the_unanswered_question_waiting() {
    let a = question("a");
    let mut b = question("b");
    let mut stream = events(vec![event(
        "input.requested",
        json!({"requests":[a,b.clone()]}),
    )]);
    b["prompt"] = json!("Updated question");
    stream.extend(events(vec![
        event("input.requested", json!({"requests":[b]})),
        event(
            "input.resolved",
            json!({"resolutions":[{"kind":"question","requestId":"a","outcome":"answered"}]}),
        ),
    ]));
    let partial = summarize_turn_events(&stream);
    assert!(partial.boundary.is_none());
    assert_eq!(partial.status, Some(TurnStatus::Waiting));
    assert_eq!(partial.input_requests.len(), 1);
    assert_eq!(partial.input_requests[0].request_id, "b");
    assert_eq!(partial.input_requests[0].prompt, "Updated question");
    stream.extend(events(vec![event(
        "input.resolved",
        json!({"resolutions":[{"kind":"question","requestId":"b","outcome":"ignored"}]}),
    )]));
    let resolved = summarize_turn_events(&stream);
    assert!(resolved.input_requests.is_empty());
    assert_eq!(resolved.status, None);
}
#[test]
fn stale_resolution_and_rejected_approval_candidate_cannot_close_the_current_request() {
    let mut approval = question("approval");
    approval["kind"] = json!("tool-approval");
    let mut stream = events(vec![
        event("input.requested", json!({"requests":[approval]})),
        event(
            "approval.candidate",
            json!({"candidateId":"c","requestId":"approval","outcome":"rejected","responderPrincipalId":"foreign"}),
        ),
        event(
            "input.resolved",
            json!({"turnId":"old","resolutions":[{"kind":"tool-approval","requestId":"approval","outcome":"ignored"}]}),
        ),
    ]);
    assert_eq!(summarize_turn_events(&stream).input_requests.len(), 1);
    stream.extend(events(vec![event(
        "approval.settled",
        json!({"requestId":"approval","outcome":"approved","responderPrincipalId":"owner"}),
    )]));
    assert!(summarize_turn_events(&stream).input_requests.is_empty());
}
#[test]
fn signins_to_one_provider_keep_their_exact_attempts_independent() {
    let mut stream = events(vec![
        event(
            "authorization.required",
            json!({"description":"first","name":"service","attemptId":"a"}),
        ),
        event(
            "authorization.required",
            json!({"description":"second","name":"service","attemptId":"b"}),
        ),
        event(
            "authorization.completed",
            json!({"name":"service","attemptId":"a","outcome":"authorized"}),
        ),
    ]);
    let partial = summarize_turn_events(&stream);
    assert_eq!(partial.status, Some(TurnStatus::Waiting));
    assert_eq!(partial.pending_authorizations.len(), 1);
    assert_eq!(partial.pending_authorizations[0].description, "second");
    stream.extend(events(vec![event(
        "authorization.completed",
        json!({"name":"service","outcome":"failed"}),
    )]));
    assert_eq!(
        summarize_turn_events(&stream).pending_authorizations.len(),
        1
    );
    stream.extend(events(vec![event(
        "authorization.completed",
        json!({"name":"service","attemptId":"b","outcome":"failed"}),
    )]));
    assert!(
        summarize_turn_events(&stream)
            .pending_authorizations
            .is_empty()
    );
    assert_eq!(summarize_turn_events(&stream).status, None);
}

#[test]
fn terminal_session_outcomes_remove_unanswerable_interactions() {
    for terminal in [
        json!({"type":"session.completed"}),
        json!({"type":"session.failed","data":{"code":"failed","message":"Stopped","sessionId":"session"}}),
    ] {
        let mut stream = events(vec![
            event(
                "input.requested",
                json!({"requests":[question("unanswered")]}),
            ),
            event(
                "authorization.required",
                json!({"description":"Sign in","name":"service","attemptId":"active"}),
            ),
        ]);
        stream.extend(events(vec![terminal.clone()]));
        let final_state = summarize_turn_events(&stream);
        assert!(final_state.input_requests.is_empty());
        assert!(final_state.pending_authorizations.is_empty());
        assert_eq!(
            final_state.status,
            Some(if terminal["type"] == "session.failed" {
                TurnStatus::Failed
            } else {
                TurnStatus::Completed
            })
        );
    }
}
