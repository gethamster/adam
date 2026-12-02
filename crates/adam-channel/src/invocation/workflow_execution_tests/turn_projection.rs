use super::*;
use crate::invocation::{AgentInvocation, AgentInvocationError};

fn turn_event(kind: &str, sequence: u64, id: &str) -> JsonValue {
    json!({"type":kind,"data":{"sequence":sequence,"turnId":id},"meta":meta(kind,"2026-07-20T00:00:02.000Z")})
}

fn result_event(value: JsonValue) -> JsonValue {
    json!({"type":"result.completed","data":{"result":value,"sequence":0,"stepIndex":0,"turnId":"turn_1"},"meta":meta("result","2026-07-20T00:00:01.000Z")})
}

#[tokio::test]
async fn native_turn_outcomes_take_precedence_over_saved_workflow_output() {
    let harness = Harness::new();
    harness
        .runs
        .resolve_run(run(InvocationRunStatus::Completed));
    *harness.runs.return_value.lock() = Some(json!({ "output": "workflow output" }));

    let mut failed = turn_event("turn.failed", 0, "turn_1");
    failed["data"]["code"] = json!("MODEL_FAILURE");
    failed["data"]["message"] = json!("The turn could not finish.");

    for (event, expected) in [
        (
            turn_event("turn.completed", 0, "turn_1"),
            AgentInvocationState::Completed { result: None },
        ),
        (
            result_event(JsonValue::Null),
            AgentInvocationState::Completed {
                result: Some(JsonValue::Null),
            },
        ),
        (
            turn_event("turn.cancelled", 0, "turn_1"),
            AgentInvocationState::Cancelled,
        ),
        (
            failed,
            AgentInvocationState::Failed {
                error: AgentInvocationError {
                    code: -32603,
                    message: "The turn could not finish.".to_string(),
                    data: Some(json!({
                        "runId": "wrun_invocation",
                        "eveCode": "MODEL_FAILURE",
                    })),
                },
            },
        ),
    ] {
        harness.runs.set_events(vec![
            turn_started("opening", 0, "turn_1"),
            event,
            json!({ "type": "session.completed" }),
        ]);
        let invocation = harness
            .execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(invocation.state, expected);
    }
}

#[tokio::test]
async fn latest_completed_turn_projects_structured_output_without_ending_the_workflow() {
    for output in [json!({"artifact":"built"}), JsonValue::Null] {
        let h = Harness::new();
        h.runs.resolve_run(run(InvocationRunStatus::Running));
        h.runs.set_events(vec![
            turn_started("opening", 0, "turn_1"),
            result_event(output.clone()),
            message_completed("stop", "Prose cannot overwrite a structured result."),
            turn_event("turn.completed", 0, "turn_1"),
        ]);
        let current = h
            .execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.status(), AgentInvocationStatus::Completed);
        assert_eq!(current.result(), Some(&output));
        assert_eq!(
            h.execution()
                .cancel(Some(&auth()), "wrun_invocation")
                .await
                .unwrap(),
            Some(current)
        );
        assert!(h.from_calls.lock().is_empty());
        assert_eq!(*h.runs.cancels.lock(), 0);
    }
}

#[tokio::test]
async fn latest_turn_cancellation_and_failure_are_visible_while_the_session_stays_open() {
    for kind in ["turn.cancelled", "turn.failed"] {
        let h = Harness::new();
        h.runs.resolve_run(run(InvocationRunStatus::Running));
        let mut closed = turn_event(kind, 0, "turn_1");
        if kind == "turn.failed" {
            closed["data"]["code"] = json!("MODEL_FAILURE");
            closed["data"]["message"] = json!("The turn could not finish.");
        }
        h.runs
            .set_events(vec![turn_started("opening", 0, "turn_1"), closed]);
        let current = h
            .execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            current.status(),
            if kind == "turn.failed" {
                AgentInvocationStatus::Failed
            } else {
                AgentInvocationStatus::Cancelled
            }
        );
        if let AgentInvocationState::Failed { error } = current.state {
            assert_eq!(error.data.as_ref().unwrap()["eveCode"], "MODEL_FAILURE");
            assert_eq!(error.code, -32603);
        }
    }
}

#[tokio::test]
async fn a_later_turn_reopens_the_invocation_without_inheriting_an_older_result() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut events = vec![
        turn_started("opening", 0, "turn_1"),
        result_event(json!({"old":true})),
        turn_event("turn.completed", 0, "turn_1"),
    ];
    h.runs.set_events(events.clone());
    assert_eq!(
        h.execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap()
            .status(),
        AgentInvocationStatus::Completed
    );
    events.push(turn_started("next", 1, "turn_2"));
    events.push(turn_event("turn.cancelled", 0, "turn_1"));
    events.push(result_event(json!({"lateOld":true})));
    h.runs.set_events(events);
    let current = h
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.status(), AgentInvocationStatus::Working);
    assert_eq!(current.result(), None);
}

#[tokio::test]
async fn another_turn_or_sequence_cannot_settle_the_latest_turn() {
    for (sequence, id) in [(0, "turn_2"), (1, "turn_1")] {
        let h = Harness::new();
        h.runs.resolve_run(run(InvocationRunStatus::Running));
        h.runs.set_events(vec![
            turn_started("opening", 0, "turn_1"),
            turn_event("turn.completed", sequence, id),
        ]);
        assert_eq!(
            h.execution()
                .read(Some(&auth()), "wrun_invocation")
                .await
                .unwrap()
                .unwrap()
                .status(),
            AgentInvocationStatus::Working
        );
    }
}

#[tokio::test]
async fn output_and_the_opening_turn_survive_more_than_the_old_history_window() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut events = vec![
        turn_started("opening", 0, "turn_1"),
        result_event(json!({"retained":true})),
    ];
    for index in 0..130 {
        events.push(json!({"type":"step.started","data":{"sequence":0,"stepIndex":index,"turnId":"turn_1","modelId":"mock"},"meta":meta(&format!("step-{index}"),"2026-07-20T00:00:01.000Z")}));
    }
    events.push(turn_event("turn.completed", 0, "turn_1"));
    h.runs.set_events(events);
    let current = h
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.status(), AgentInvocationStatus::Completed);
    assert_eq!(current.result(), Some(&json!({"retained":true})));
    assert_eq!(h.runs.readable_calls(), vec![0]);
}

#[tokio::test]
async fn an_answer_after_settlement_resumes_the_known_interaction() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut events = vec![
        turn_started("opening", 0, "turn_1"),
        result_event(json!({"retained":true})),
        turn_event("turn.completed", 0, "turn_1"),
        input_requested_event("question", &["known"]),
    ];
    h.runs.set_events(events.clone());
    assert_eq!(
        h.execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap()
            .status(),
        AgentInvocationStatus::InputRequired
    );
    events.push(input_resolved_event(
        "answer",
        &[json!({"requestId":"known","optionId":"yes"})],
    ));
    h.runs.set_events(events);
    let current = h
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.status(), AgentInvocationStatus::Working);
    assert_eq!(current.result(), Some(&json!({"retained":true})));
}

#[tokio::test]
async fn root_session_end_takes_precedence_over_open_input_but_a_foreign_failure_does_not() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut events = vec![
        turn_started("opening", 0, "turn_1"),
        input_requested_event("question", &["known"]),
        json!({"type":"session.failed","data":{"code":"FOREIGN","message":"other session","sessionId":"foreign"}}),
    ];
    h.runs.set_events(events.clone());
    assert_eq!(
        h.execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap()
            .status(),
        AgentInvocationStatus::InputRequired
    );
    events.push(json!({"type":"session.completed"}));
    h.runs.set_events(events);
    assert_eq!(
        h.execution()
            .read(Some(&auth()), "wrun_invocation")
            .await
            .unwrap()
            .unwrap()
            .status(),
        AgentInvocationStatus::Completed
    );
}

#[tokio::test]
async fn an_old_turn_request_cannot_replace_the_current_batch_in_reads_or_updates() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut current_request = input_requested_event("current-batch", &["current"]);
    current_request["data"]["sequence"] = json!(1);
    current_request["data"]["turnId"] = json!("turn_2");
    h.runs.set_events(vec![
        turn_started("next", 1, "turn_2"),
        current_request,
        input_requested_event("late-old-batch", &["old"]),
    ]);
    let current = h
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let id = invocation_input_request_id("current-batch", "current");
    let AgentInvocationState::InputRequired { input_requests, .. } = current.state else {
        panic!("current batch was lost")
    };
    assert_eq!(input_requests.keys().collect::<Vec<_>>(), vec![&id]);
    assert!(matches!(
        h.execution()
            .update(
                Some(&auth()),
                "wrun_invocation",
                &[response(&id, Some("yes"), None)]
            )
            .await
            .unwrap(),
        AgentInvocationMutationResult::Success { .. }
    ));
    assert_eq!(
        h.delivered(),
        vec![json!([{"requestId":"current","optionId":"yes"}])]
    );
}

fn sign_in(name: &str, attempt: Option<&str>, label: &str) -> JsonValue {
    json!({"type":"authorization.required","data":{"name":name,"attemptId":attempt,"description":label,"sequence":0,"stepIndex":0,"turnId":"turn_1"},"meta":meta(label,"2026-07-20T00:00:01.000Z")})
}

fn sign_in_completed(name: &str, attempt: Option<&str>, outcome: &str) -> JsonValue {
    json!({"type":"authorization.completed","data":{"name":name,"attemptId":attempt,"outcome":outcome,"sequence":0,"stepIndex":0,"turnId":"turn_1"},"meta":meta("completion","2026-07-20T00:00:02.000Z")})
}

#[tokio::test]
async fn a_completed_old_sign_in_attempt_cannot_hide_the_new_attempt() {
    for (old, new) in [
        (None, Some("new")),
        (Some("old"), None),
        (Some("old"), Some("new")),
    ] {
        for outcome in ["authorized", "declined", "failed", "timed-out"] {
            let h = Harness::new();
            h.runs.resolve_run(run(InvocationRunStatus::Running));
            h.runs.set_events(vec![
                turn_started("opening", 0, "turn_1"),
                sign_in("linear", old, "old request"),
                sign_in("linear", new, "new request"),
                sign_in_completed("linear", old, outcome),
            ]);
            let current = h
                .execution()
                .read(Some(&auth()), "wrun_invocation")
                .await
                .unwrap()
                .unwrap();
            let AgentInvocationState::AuthorizationRequired { authorizations, .. } = current.state
            else {
                panic!("stale {old:?} {outcome} hid active {new:?}: {current:?}")
            };
            assert_eq!(authorizations.len(), 1);
            assert_eq!(authorizations[0].description, "new request");
        }
    }
}

#[tokio::test]
async fn parallel_sign_in_attempts_keep_their_order_and_only_exact_repetitions_replace() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    h.runs.set_events(vec![
        turn_started("opening", 0, "turn_1"),
        sign_in("linear", Some("a"), "first A"),
        sign_in("linear", Some("b"), "B"),
        sign_in("linear", Some("a"), "new A"),
        sign_in_completed("other", Some("b"), "authorized"),
    ]);
    let current = h
        .execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap();
    let AgentInvocationState::AuthorizationRequired { authorizations, .. } = current.state else {
        panic!("expected active attempts")
    };
    assert_eq!(
        authorizations
            .iter()
            .map(|entry| entry.description.as_str())
            .collect::<Vec<_>>(),
        vec!["new A", "B"]
    );
}

#[tokio::test]
async fn every_exact_sign_in_completion_retires_its_attempt_including_legacy_none() {
    for attempt in [None, Some("a")] {
        for outcome in ["authorized", "declined", "failed", "timed-out"] {
            let h = Harness::new();
            h.runs.resolve_run(run(InvocationRunStatus::Running));
            h.runs.set_events(vec![
                turn_started("opening", 0, "turn_1"),
                sign_in("linear", attempt, "request"),
                sign_in_completed("linear", attempt, outcome),
            ]);
            assert_eq!(
                h.execution()
                    .read(Some(&auth()), "wrun_invocation")
                    .await
                    .unwrap()
                    .unwrap()
                    .status(),
                AgentInvocationStatus::Working
            );
        }
    }
}

fn reply(turn_id: &str, sequence: u64, text: &str) -> JsonValue {
    json!({"type":"message.completed","data":{"finishReason":"stop","message":text,"sequence":sequence,"stepIndex":1,"turnId":turn_id},"meta":meta("reply","2026-07-20T00:00:02.000Z")})
}

fn background_result(phase: &str, output: JsonValue) -> JsonValue {
    json!({"type":"action.result","data":{
        "task":{"kind":"tool","ownerTurnId":"turn_1","ownerCallId":"call_1","sessionId":"wrun_invocation",
            "turnId":"turn_1","callId":"call_1","taskId":"task_1","phase":phase},
        "result":{"callId":"call_1","kind":"tool-result","output":output,"toolName":"long_job"},
        "sequence":0,"status":"completed","stepIndex":0,"turnId":"turn_1"},
        "meta":meta(phase,"2026-07-20T00:00:02.000Z")})
}

async fn read_invocation(h: &Harness, events: &[JsonValue]) -> AgentInvocation {
    h.runs.set_events(events.to_vec());
    h.execution()
        .read(Some(&auth()), "wrun_invocation")
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_background_task_keeps_the_invocation_working_until_a_later_turn_answers() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    let mut events = vec![
        turn_started("opening", 0, "turn_1"),
        background_result("receipt", json!({"status":"working","taskId":"task_1"})),
        reply("turn_1", 0, "Started the job."),
        turn_event("turn.completed", 0, "turn_1"),
    ];
    let mut steps = Vec::new();
    steps.push(read_invocation(&h, &events).await);
    // The task settles before the turn that receives its outcome starts.
    events.push(background_result("outcome", json!("job done")));
    steps.push(read_invocation(&h, &events).await);
    events.push(turn_started("result", 1, "turn_2"));
    steps.push(read_invocation(&h, &events).await);
    for current in &steps {
        assert_eq!(
            current.status(),
            AgentInvocationStatus::Working,
            "{current:?}"
        );
    }
    assert_eq!(steps[0].result(), Some(&json!("Started the job.")));
    assert_eq!(steps[2].result(), None);

    events.push(reply("turn_2", 1, "The job is done."));
    events.push(turn_event("turn.completed", 1, "turn_2"));
    let answered = read_invocation(&h, &events).await;
    assert_eq!(answered.status(), AgentInvocationStatus::Completed);
    assert_eq!(answered.result(), Some(&json!("The job is done.")));
}

#[tokio::test]
async fn a_single_turn_reply_without_background_work_completes_at_once() {
    let h = Harness::new();
    h.runs.resolve_run(run(InvocationRunStatus::Running));
    let current = read_invocation(
        &h,
        &[
            turn_started("opening", 0, "turn_1"),
            reply("turn_1", 0, "Done."),
            turn_event("turn.completed", 0, "turn_1"),
        ],
    )
    .await;
    assert_eq!(current.status(), AgentInvocationStatus::Completed);
    assert_eq!(current.result(), Some(&json!("Done.")));
}
