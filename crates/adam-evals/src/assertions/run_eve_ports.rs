//! 1:1 ports of eve's `evals/assertions/run.test.ts`. Fixtures are eve's wire JSON, stamped
//! like `stampTestEvents`; derived facts are authored directly, as eve's `makeResult` does.
//!
//! Not portable: "validates exact-count options". eve rejects a negative, fractional, `NaN`
//! or string count at construction; adam's `CountMatcher::Exact(usize)` makes each of those a
//! Rust type error. eve casts its `subagent.called` fixture past the required `childStreamPath`;
//! adam deserializes the wire shape, so the port supplies one.

use adam_protocol::message::{StreamEventBody, stamp_test_events};
use serde_json::{Value, json};

use super::RunAssertion;
use super::run::*;
use crate::r#match::{
    CountMatcher, EventMatch, SkillLoadMatchOptions, SubagentCallMatchOptions,
    ToolCallMatchOptions, ValueMatcher,
};
use crate::types::{
    ActionStatus, AssertionEvaluation, DerivedFacts, EvalOutcome, SubagentCall, SubagentStatus,
    ToolCall,
};

fn make_result(status: EvalOutcome, events: Vec<Value>, derived: DerivedFacts) -> AssertionSubject {
    AssertionSubject {
        derived,
        events: stamp_test_events(
            events
                .into_iter()
                .map(|value| {
                    serde_json::from_value::<StreamEventBody>(value.clone())
                        .unwrap_or_else(|error| panic!("{value}: {error}"))
                })
                .collect(),
        ),
        output: Value::Null,
        status,
    }
}

fn with_derived(derived: DerivedFacts) -> AssertionSubject {
    make_result(EvalOutcome::Completed, vec![], derived)
}

fn with_events(events: Vec<Value>) -> AssertionSubject {
    make_result(EvalOutcome::Completed, events, DerivedFacts::default())
}

fn tool_call(name: &str, input: Value) -> ToolCall {
    ToolCall {
        name: name.into(),
        input: input.as_object().cloned().unwrap_or_default(),
        output: None,
        status: ActionStatus::Pending,
        turn_index: 0,
        session_id: None,
    }
}

fn completed_tool_call(name: &str) -> ToolCall {
    ToolCall {
        output: Some(json!("ok")),
        status: ActionStatus::Completed,
        ..tool_call(name, json!({}))
    }
}

fn subagent_call(name: &str, status: SubagentStatus) -> SubagentCall {
    let label = serde_json::to_value(status)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned();
    SubagentCall {
        call_id: Some(format!("call-{label}")),
        child_session_id: Some(format!("session-{label}")),
        name: name.into(),
        remote_url: None,
        output: (status == SubagentStatus::Completed).then(|| json!("ok")),
        status,
        turn_index: 0,
        session_id: None,
    }
}

fn message(text: &str) -> Value {
    json!({
        "type": "message.completed",
        "data": { "finishReason": "stop", "message": text, "sequence": 1, "stepIndex": 0, "turnId": "t1" },
    })
}

fn actions_requested(actions: &[(&str, &str)]) -> Value {
    json!({
        "type": "actions.requested",
        "data": {
            "actions": actions.iter().map(|(call_id, tool_name)| json!({
                "callId": call_id, "toolName": tool_name, "input": {}, "kind": "tool-call",
            })).collect::<Vec<_>>(),
            "sequence": 1, "stepIndex": 0, "turnId": "t1",
        },
    })
}

fn action_result(call_id: &str, tool_name: &str) -> Value {
    json!({
        "type": "action.result",
        "data": {
            "result": { "callId": call_id, "kind": "tool-result", "output": null, "toolName": tool_name },
            "sequence": 2, "status": "completed", "stepIndex": 0, "turnId": "t1",
        },
    })
}

fn failed_subagent_result(call_id: &str, output: &str, subagent_name: &str) -> Value {
    json!({
        "type": "action.result",
        "data": {
            "error": { "code": "SUBAGENT_DEPTH_LIMIT", "message": "Subagent depth limit reached" },
            "result": {
                "callId": call_id, "isError": true, "kind": "subagent-result", "origin": "dispatch",
                "output": output, "subagentName": subagent_name,
            },
            "sequence": 2, "status": "failed", "stepIndex": 0, "turnId": "t1",
        },
    })
}

fn subagent_called() -> Value {
    json!({
        "type": "subagent.called",
        "data": {
            "name": "child", "callId": "c", "childSessionId": "s", "childStreamPath": "/s", "sessionId": "p",
            "sequence": 1, "toolName": "subagent", "turnId": "t", "workflowId": "w",
        },
    })
}

fn subagent_completed() -> Value {
    json!({
        "type": "subagent.completed",
        "data": { "callId": "c", "output": "ok", "sequence": 2, "subagentName": "child", "turnId": "t" },
    })
}

fn evaluate(assertion: &RunAssertion, subject: &AssertionSubject) -> AssertionEvaluation {
    (assertion.evaluate)(subject)
}

fn score(assertion: RunAssertion, subject: &AssertionSubject) -> f64 {
    evaluate(&assertion, subject).score
}

fn parked_facts() -> DerivedFacts {
    DerivedFacts {
        parked: true,
        ..DerivedFacts::default()
    }
}

#[test]
fn succeeded_passes_a_clean_run_and_fails_a_failed_or_parked_run() {
    assert_eq!(
        score(
            succeeded(),
            &make_result(EvalOutcome::Completed, vec![], DerivedFacts::default())
        ),
        1.0
    );
    assert_eq!(
        score(
            succeeded(),
            &make_result(EvalOutcome::Failed, vec![], DerivedFacts::default())
        ),
        0.0
    );
    assert_eq!(score(succeeded(), &with_derived(parked_facts())), 0.0);
}

#[test]
fn succeeded_rejects_failure_events_even_when_the_terminal_status_is_completed() {
    let failed_event = json!({
        "type": "step.failed",
        "data": { "code": "STEP_FAILED", "message": "step failed", "sequence": 1, "stepIndex": 0, "turnId": "t1" },
    });
    assert_eq!(score(succeeded(), &with_events(vec![failed_event])), 0.0);
}

#[test]
fn parked_requires_a_clean_hitl_park() {
    assert_eq!(score(parked(), &with_derived(parked_facts())), 1.0);
    assert_eq!(score(parked(), &with_derived(DerivedFacts::default())), 0.0);
    assert_eq!(
        score(
            parked(),
            &make_result(EvalOutcome::Failed, vec![], parked_facts())
        ),
        0.0
    );
}

#[test]
fn message_includes_matches_substrings_of_completed_messages() {
    let result = with_events(vec![message("hello there")]);
    assert_eq!(score(message_includes("hello"), &result), 1.0);
    assert_eq!(score(message_includes("absent"), &result), 0.0);
}

#[test]
fn called_tool_matches_by_name_and_input_with_an_exact_count_option() {
    let mut call = completed_tool_call("get_weather");
    call.input = json!({ "city": "SF" }).as_object().cloned().unwrap();
    let result = with_derived(DerivedFacts {
        tool_calls: vec![call],
        tool_call_count: 1,
        ..DerivedFacts::default()
    });
    assert_eq!(
        score(
            called_tool("get_weather", ToolCallMatchOptions::default()),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            called_tool(
                "get_weather",
                ToolCallMatchOptions::default().input(ValueMatcher::object([("city", "SF")]))
            ),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            called_tool(
                "get_weather",
                ToolCallMatchOptions::default().input(ValueMatcher::object([("city", "NYC")]))
            ),
            &result
        ),
        0.0
    );
    assert_eq!(
        score(
            called_tool("missing", ToolCallMatchOptions::default()),
            &result
        ),
        0.0
    );
}

#[test]
fn called_tool_accepts_a_predicate_over_the_matching_call_count() {
    let result = with_derived(DerivedFacts {
        tool_calls: vec![
            completed_tool_call("get_weather"),
            completed_tool_call("get_weather"),
        ],
        tool_call_count: 2,
        ..DerivedFacts::default()
    });
    assert_eq!(
        score(
            called_tool(
                "get_weather",
                ToolCallMatchOptions::default().count(CountMatcher::predicate(|count| count >= 2))
            ),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            called_tool(
                "missing",
                ToolCallMatchOptions::default().count(CountMatcher::predicate(|count| count == 0))
            ),
            &result
        ),
        1.0
    );
    let failed = evaluate(
        &called_tool(
            "get_weather",
            ToolCallMatchOptions::default().count(CountMatcher::predicate(|count| count > 2)),
        ),
        &result,
    );
    assert_eq!(failed.score, 0.0);
    assert!(failed.message.unwrap().contains("count predicate"));
}

#[test]
fn called_tool_defaults_to_completed_while_not_called_tool_rejects_every_lifecycle_state() {
    let result = with_derived(DerivedFacts {
        tool_calls: vec![tool_call("guarded", json!({})), completed_tool_call("done")],
        tool_call_count: 2,
        ..DerivedFacts::default()
    });
    assert_eq!(
        score(
            called_tool(
                "guarded",
                ToolCallMatchOptions::default().status(ActionStatus::Pending)
            ),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            called_tool("guarded", ToolCallMatchOptions::default()),
            &result
        ),
        0.0
    );
    assert_eq!(
        score(
            called_tool(
                "done",
                ToolCallMatchOptions::default()
                    .output(ValueMatcher::predicate(|value| value == Some(&json!("ok"))))
            ),
            &result
        ),
        1.0
    );
    assert_eq!(score(not_called_tool("guarded"), &result), 0.0);
    assert_eq!(score(not_called_tool("missing"), &result), 1.0);
}

#[test]
fn called_subagent_matches_every_lifecycle_status_and_exact_counts() {
    let statuses = [
        SubagentStatus::Working,
        SubagentStatus::Completed,
        SubagentStatus::Failed,
        SubagentStatus::Cancelled,
        SubagentStatus::InputRequired,
    ];
    let result = with_derived(DerivedFacts {
        subagent_calls: statuses
            .iter()
            .map(|status| subagent_call("child", *status))
            .collect(),
        subagent_call_count: 5,
        ..DerivedFacts::default()
    });

    assert_eq!(
        score(
            called_subagent("child", SubagentCallMatchOptions::default()),
            &result
        ),
        1.0
    );
    for status in statuses {
        assert_eq!(
            score(
                called_subagent(
                    "child",
                    SubagentCallMatchOptions::default()
                        .status(status)
                        .count(1usize)
                ),
                &result
            ),
            1.0,
            "{status:?}"
        );
    }
    assert_eq!(
        score(
            called_subagent(
                "child",
                SubagentCallMatchOptions::default()
                    .status(SubagentStatus::Completed)
                    .count(2usize)
            ),
            &result
        ),
        0.0
    );
    assert_eq!(
        score(
            called_subagent(
                "child",
                SubagentCallMatchOptions::default()
                    .count(CountMatcher::predicate(|count| count >= 4))
                    .status(SubagentStatus::Working)
            ),
            &result
        ),
        0.0
    );
    assert_eq!(
        score(
            called_subagent(
                "child",
                SubagentCallMatchOptions::default()
                    .count(CountMatcher::predicate(|count| count == 1))
            ),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            called_subagent(
                "child",
                SubagentCallMatchOptions::default()
                    .call_id("call-completed")
                    .child_session_id("session-completed")
                    .count(1usize)
                    .status(SubagentStatus::Completed)
            ),
            &result
        ),
        1.0
    );
}

#[test]
fn tool_order_checks_request_order() {
    let ordered = with_events(vec![actions_requested(&[
        ("call-a", "step-a"),
        ("call-b", "step-b"),
    ])]);
    let reversed = with_events(vec![actions_requested(&[
        ("call-b", "step-b"),
        ("call-a", "step-a"),
    ])]);
    let order = || tool_order(vec!["step-a".into(), "step-b".into()]);
    assert_eq!(score(order(), &ordered), 1.0);
    assert_eq!(score(order(), &reversed), 0.0);
}

#[test]
fn tool_order_ignores_calls_synthesized_from_result_only_events() {
    let result = make_result(
        EvalOutcome::Completed,
        vec![action_result("call-a", "step-a")],
        DerivedFacts {
            tool_calls: vec![completed_tool_call("step-a")],
            tool_call_count: 1,
            ..DerivedFacts::default()
        },
    );
    assert_eq!(score(tool_order(vec!["step-a".into()]), &result), 0.0);
}

#[test]
fn no_failed_actions_includes_failed_action_details() {
    let outcome = evaluate(
        &no_failed_actions(),
        &with_events(vec![failed_subagent_result(
            "call-a",
            "Subagent recursion stopped before LEVEL_4_REACHED",
            "agent",
        )]),
    );
    assert_eq!(outcome.score, 0.0);
    let message = outcome.message.unwrap();
    for needle in [
        "subagent-result",
        "agent",
        "call-a",
        "Subagent depth limit reached",
        "Subagent recursion stopped",
    ] {
        assert!(message.contains(needle), "{needle}: {message}");
    }
}

#[test]
fn matches_typed_event_counts_and_ordered_event_groups() {
    let result = with_events(vec![
        subagent_called(),
        subagent_called(),
        subagent_completed(),
    ]);
    let called =
        || EventMatch::new("subagent.called").data(ValueMatcher::object([("name", "child")]));
    let completed = || {
        EventMatch::new("subagent.completed")
            .data(ValueMatcher::object([("subagentName", "child")]))
    };

    assert_eq!(score(typed_event(called().count(2usize)), &result), 1.0);
    assert_eq!(
        score(
            typed_event(called().count(CountMatcher::predicate(|count| count >= 2))),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(not_event(EventMatch::new("turn.failed")), &result),
        1.0
    );
    assert_eq!(
        score(
            event_order(vec![called().count(2usize), completed()]),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            event_order(vec![
                called().count(CountMatcher::predicate(|count| count >= 2)),
                completed().count(CountMatcher::predicate(|count| count >= 1)),
            ]),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            events_satisfy("completion follows delegation", |events| {
                events
                    .last()
                    .is_some_and(|event| event.event_type() == "subagent.completed")
            }),
            &result
        ),
        1.0
    );
}

#[test]
fn event_order_rejects_interleaved_event_groups() {
    let result = with_events(vec![
        subagent_called(),
        subagent_completed(),
        subagent_called(),
    ]);
    assert_eq!(
        score(
            event_order(vec![
                EventMatch::new("subagent.called")
                    .data(ValueMatcher::object([("name", "child")]))
                    .count(2usize),
                EventMatch::new("subagent.completed")
                    .data(ValueMatcher::object([("subagentName", "child")])),
            ]),
            &result
        ),
        0.0
    );
}

#[test]
fn loaded_skill_matches_a_load_skill_call_by_skill_id() {
    let mut call = completed_tool_call("load_skill");
    call.input = json!({ "skill": "custom__talk-like-a-dog" })
        .as_object()
        .cloned()
        .unwrap();
    let result = with_derived(DerivedFacts {
        tool_calls: vec![call],
        tool_call_count: 1,
        ..DerivedFacts::default()
    });
    assert_eq!(
        score(
            loaded_skill("custom__talk-like-a-dog", SkillLoadMatchOptions::default()),
            &result
        ),
        1.0
    );
    assert_eq!(
        score(
            loaded_skill("talk-like-a-dog", SkillLoadMatchOptions::default()),
            &result
        ),
        0.0
    );
    assert_eq!(
        loaded_skill("custom__talk-like-a-dog", SkillLoadMatchOptions::default()).name,
        "loadedSkill(custom__talk-like-a-dog)"
    );
}

#[test]
fn used_no_tools_passes_only_with_zero_tool_calls() {
    assert_eq!(
        score(used_no_tools(), &with_derived(DerivedFacts::default())),
        1.0
    );
    assert_eq!(
        score(
            used_no_tools(),
            &with_derived(DerivedFacts {
                tool_call_count: 2,
                ..DerivedFacts::default()
            })
        ),
        0.0
    );
}
