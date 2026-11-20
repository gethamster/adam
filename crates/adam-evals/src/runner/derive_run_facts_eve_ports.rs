//! 1:1 ports of eve's `evals/runner/derive-run-facts.test.ts`. Fixtures are eve's wire JSON,
//! stamped like `stampTestEvents`, and facts are compared as eve's JSON view (absent optional
//! fields are omitted, as `toEqual` ignores `undefined`).

use adam_protocol::message::{StreamEventBody, stamp_test_events};
use serde_json::{Value, json};

use super::{DeriveRunFactsOptions, derive_run_facts};
use crate::types::DerivedFacts;

fn ev(value: Value) -> StreamEventBody {
    serde_json::from_value(value.clone()).unwrap_or_else(|error| panic!("{value}: {error}"))
}

fn derive(events: Vec<Value>) -> DerivedFacts {
    derive_with(events, DeriveRunFactsOptions::default())
}

fn derive_with(events: Vec<Value>, options: DeriveRunFactsOptions) -> DerivedFacts {
    derive_run_facts(
        &stamp_test_events(events.into_iter().map(ev).collect()),
        &options,
    )
}

fn json_of<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap()
}

fn turn_started(turn_id: &str, sequence: u64) -> Value {
    json!({ "type": "turn.started", "data": { "turnId": turn_id, "sequence": sequence } })
}

fn actions_requested(actions: &[(&str, &str, Value)]) -> Value {
    json!({
        "type": "actions.requested",
        "data": {
            "actions": actions.iter().map(|(call_id, tool_name, input)| json!({
                "callId": call_id, "input": input, "kind": "tool-call", "toolName": tool_name,
            })).collect::<Vec<_>>(),
            "sequence": 1, "stepIndex": 0, "turnId": "t1",
        },
    })
}

fn action_result(call_id: &str, tool_name: &str, output: Value, status: &str) -> Value {
    json!({
        "type": "action.result",
        "data": {
            "result": { "callId": call_id, "kind": "tool-result", "output": output, "toolName": tool_name },
            "sequence": 1, "stepIndex": 0, "status": status, "turnId": "t1",
        },
    })
}

fn subagent_result(call_id: &str, subagent_name: &str, output: Value, status: &str) -> Value {
    json!({
        "type": "action.result",
        "data": {
            "result": {
                "callId": call_id,
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": { "kind": "succeeded", "output": output },
                    "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0 },
                },
                "output": output,
                "subagentName": subagent_name,
            },
            "sequence": 1, "stepIndex": 0, "status": status, "turnId": "t1",
        },
    })
}

fn input_requested(request_ids: &[&str]) -> Value {
    json!({
        "type": "input.requested",
        "data": {
            "requests": request_ids.iter().map(|id| json!({
                "action": { "callId": format!("{id}-call"), "input": {}, "kind": "tool-call", "toolName": "bash" },
                "kind": "tool-approval",
                "prompt": "Approve?",
                "requestId": id,
            })).collect::<Vec<_>>(),
            "sequence": 1, "stepIndex": 0, "turnId": "t1",
        },
    })
}

fn waiting() -> Value {
    json!({ "type": "session.waiting", "data": { "continuationToken": "session-id", "wait": "next-user-message" } })
}

fn turn_completed(sequence: u64) -> Value {
    json!({ "type": "turn.completed", "data": { "sequence": sequence, "turnId": "t1" } })
}

/// vitest `toMatchObject` / `objectContaining` over JSON.
fn assert_match(actual: &Value, expected: &Value) {
    let Value::Object(expected_map) = expected else {
        assert_eq!(actual, expected);
        return;
    };
    for (key, value) in expected_map {
        assert_eq!(actual.get(key), Some(value), "{key} in {actual}");
    }
}

#[test]
fn returns_empty_facts_for_no_events() {
    assert_eq!(derive(Vec::new()), DerivedFacts::default());
}

#[test]
fn pairs_tool_calls_with_their_results_by_call_id() {
    let facts = derive_with(
        vec![
            turn_started("t1", 0),
            actions_requested(&[
                ("c1", "get_weather", json!({ "city": "Brooklyn" })),
                ("c2", "bash", json!({ "command": "pwd" })),
            ]),
            action_result("c1", "get_weather", json!({ "tempF": 72 }), "completed"),
            action_result("c2", "bash", json!("command denied"), "failed"),
        ],
        DeriveRunFactsOptions::for_session("s1"),
    );
    assert_eq!(
        json_of(&facts.tool_calls),
        json!([
            { "name": "get_weather", "input": { "city": "Brooklyn" }, "output": { "tempF": 72 }, "status": "completed", "turnIndex": 0, "sessionId": "s1" },
            { "name": "bash", "input": { "command": "pwd" }, "output": "command denied", "status": "failed", "turnIndex": 0, "sessionId": "s1" },
        ])
    );
    assert_eq!(facts.tool_call_count, 2);
}

#[test]
fn preserves_framework_skill_input_in_the_eval_tool_call_view() {
    let facts = derive(vec![
        turn_started("t1", 0),
        json!({
            "type": "actions.requested",
            "data": {
                "actions": [{ "callId": "skill-1", "input": { "skill": "research" }, "kind": "load-skill" }],
                "sequence": 1, "stepIndex": 0, "turnId": "t1",
            },
        }),
        action_result("skill-1", "load_skill", json!("Skill body"), "completed"),
    ]);
    assert_eq!(
        json_of(&facts.tool_calls),
        json!([{ "input": { "skill": "research" }, "name": "load_skill", "output": "Skill body", "status": "completed", "turnIndex": 0 }])
    );
}

#[test]
fn uses_the_normalized_failed_lifecycle_status_for_error_results() {
    let mut result = action_result("c1", "bash", Value::Null, "failed");
    result["data"]["result"]["isError"] = json!(true);
    let facts = derive(vec![
        actions_requested(&[("c1", "bash", json!({}))]),
        result,
    ]);
    assert_eq!(json_of(&facts.tool_calls[0].status), json!("failed"));
}

#[test]
fn distinguishes_pending_completed_failed_and_rejected_tool_calls() {
    let facts = derive(vec![
        actions_requested(&[
            ("pending", "pending", json!({})),
            ("completed", "completed", json!({})),
            ("failed", "failed", json!({})),
            ("rejected", "rejected", json!({})),
        ]),
        action_result("completed", "completed", Value::Null, "completed"),
        action_result("failed", "failed", Value::Null, "failed"),
        action_result("rejected", "rejected", Value::Null, "rejected"),
    ]);
    let statuses: Vec<Value> = facts
        .tool_calls
        .iter()
        .map(|c| json_of(&c.status))
        .collect();
    assert_eq!(
        statuses,
        [
            json!("pending"),
            json!("completed"),
            json!("failed"),
            json!("rejected")
        ]
    );
}

#[test]
fn derives_pending_tool_calls_from_hitl_input_requests() {
    let facts = derive(vec![turn_started("t1", 0), input_requested(&["approval"])]);
    assert_eq!(
        json_of(&facts.tool_calls),
        json!([{ "name": "bash", "input": {}, "status": "pending", "turnIndex": 0 }])
    );
}

#[test]
fn pairs_hitl_tool_calls_with_resumed_results_by_call_id() {
    let facts = derive(vec![
        turn_started("t1", 0),
        input_requested(&["approval"]),
        turn_started("t2", 1),
        action_result("approval-call", "bash", json!("approved"), "completed"),
    ]);
    assert_eq!(
        json_of(&facts.tool_calls),
        json!([{ "name": "bash", "input": {}, "output": "approved", "status": "completed", "turnIndex": 0 }])
    );
}

#[test]
fn derives_resolved_tool_calls_from_result_only_turn_events() {
    let facts = derive(vec![
        turn_started("t2", 1),
        action_result("approval-call", "bash", Value::Null, "rejected"),
    ]);
    assert_eq!(
        json_of(&facts.tool_calls),
        json!([{ "name": "bash", "input": {}, "output": null, "status": "rejected", "turnIndex": 0 }])
    );
}

#[test]
fn deduplicates_tool_calls_surfaced_by_request_and_hitl_events() {
    let facts = derive(vec![
        turn_started("t1", 0),
        actions_requested(&[("approval-call", "bash", json!({}))]),
        input_requested(&["approval"]),
    ]);
    assert_eq!(facts.tool_calls.len(), 1);
}

#[test]
fn stamps_the_turn_index_from_turn_started_boundaries() {
    let facts = derive(vec![
        turn_started("t1", 0),
        actions_requested(&[("c1", "first_tool", json!({}))]),
        action_result("c1", "first_tool", Value::Null, "completed"),
        turn_started("t2", 1),
        actions_requested(&[("c2", "second_tool", json!({}))]),
        action_result("c2", "second_tool", Value::Null, "completed"),
    ]);
    let turns: Vec<usize> = facts.tool_calls.iter().map(|c| c.turn_index).collect();
    assert_eq!(turns, [0, 1]);
}

#[test]
fn counts_message_completed_events_whose_step_completed_without_tool_calls() {
    let completed = |finish: &str, message: Value, step: u64| json!({ "type": "message.completed", "data": { "finishReason": finish, "message": message, "stepIndex": step, "turnId": "t1", "sequence": step + 1 } });
    let facts = derive(vec![
        completed("stop", json!("hello"), 0),
        completed("tool-calls", Value::Null, 1),
        completed("stop", json!("world"), 2),
    ]);
    assert_eq!(facts.message_count, 2);
}

#[test]
fn counts_reasoning_completed_events() {
    let facts = derive(vec![
        json!({ "type": "reasoning.completed", "data": { "reasoning": "thinking...", "stepIndex": 0, "turnId": "t1", "sequence": 1 } }),
        json!({ "type": "reasoning.completed", "data": { "reasoning": "more thinking...", "stepIndex": 1, "turnId": "t1", "sequence": 2 } }),
    ]);
    assert_eq!(facts.reasoning_block_count, 2);
}

#[test]
fn keeps_a_working_receipt_working_until_an_actual_result_arrives() {
    let admission = json!({
        "type": "subagent.completed",
        "data": {
            "callId": "c1", "subagentName": "researcher", "output": "working",
            "backgroundTask": { "status": "working", "taskId": "task-1" },
        },
    });
    let receipt = json!({
        "type": "action.result",
        "data": {
            "sequence": 1, "stepIndex": 0, "turnId": "t1", "status": "completed",
            "result": {
                "kind": "subagent-result", "origin": "child", "callId": "c1", "subagentName": "researcher",
                "backgroundTask": { "status": "working", "taskId": "task-1" },
                "output": { "status": "working", "taskId": "task-1" },
                "outcome": {
                    "kind": "parked",
                    "result": { "kind": "succeeded", "output": "working" },
                    "usageDelta": { "inputTokens": 0, "outputTokens": 0, "cacheReadTokens": 0, "cacheWriteTokens": 0 },
                },
            },
        },
    });
    let tool_receipt = action_result(
        "c1",
        "researcher",
        json!({ "agentId": "agent-1", "status": "working", "taskId": "task-1" }),
        "completed",
    );
    for events in [
        vec![admission.clone()],
        vec![receipt.clone()],
        vec![tool_receipt.clone()],
        vec![admission.clone(), receipt.clone()],
        vec![receipt.clone(), admission.clone()],
    ] {
        let calls = json_of(&derive(events).subagent_calls);
        assert_eq!(calls.as_array().unwrap().len(), 1, "{calls}");
        assert_match(&calls[0], &json!({ "callId": "c1", "status": "working" }));
        assert!(calls[0].get("output").is_none(), "{calls}");
    }
    let completed = json!({
        "type": "subagent.completed",
        "data": { "callId": "c1", "subagentName": "researcher", "output": "actual result" },
    });
    let calls = json_of(
        &derive(vec![
            tool_receipt.clone(),
            completed,
            admission.clone(),
            receipt.clone(),
            tool_receipt,
        ])
        .subagent_calls,
    );
    assert_eq!(calls.as_array().unwrap().len(), 1);
    assert_match(
        &calls[0],
        &json!({ "callId": "c1", "status": "completed", "output": "actual result" }),
    );
    for status in ["failed", "rejected"] {
        let failure = subagent_result("c1", "researcher", json!("child failed"), status);
        let calls = json_of(
            &derive(vec![
                admission.clone(),
                failure,
                admission.clone(),
                receipt.clone(),
            ])
            .subagent_calls,
        );
        assert_eq!(calls.as_array().unwrap().len(), 1);
        assert_match(
            &calls[0],
            &json!({ "callId": "c1", "status": "failed", "output": "child failed" }),
        );
    }
}

#[test]
fn joins_subagent_called_with_subagent_completed_by_call_id() {
    let facts = derive_with(
        vec![
            turn_started("t1", 0),
            json!({
                "type": "subagent.called",
                "data": {
                    "callId": "c1", "childSessionId": "s1",
                    "childStreamPath": "/eve/v1/session/s0/subagents/c1/s1/stream",
                    "sessionId": "s0", "sequence": 1, "name": "weather",
                    "remote": { "url": "http://127.0.0.1:4001" },
                    "toolName": "call_weather", "turnId": "t1", "workflowId": "w1",
                },
            }),
            json!({ "type": "subagent.completed", "data": { "callId": "c1", "output": "Sunny, 72F", "subagentName": "weather" } }),
        ],
        DeriveRunFactsOptions::for_session("s0"),
    );
    assert_eq!(
        json_of(&facts.subagent_calls),
        json!([{
            "callId": "c1", "childSessionId": "s1", "name": "weather", "remoteUrl": "http://127.0.0.1:4001",
            "output": "Sunny, 72F", "status": "completed", "turnIndex": 0, "sessionId": "s0",
        }])
    );
    assert_eq!(facts.subagent_call_count, 1);
}

#[test]
fn derives_failed_subagent_calls_from_result_only_events() {
    let facts = derive(vec![
        turn_started("t1", 0),
        subagent_result(
            "c1",
            "weather",
            json!({ "code": "REMOTE_AGENT_START_FAILED" }),
            "failed",
        ),
    ]);
    assert_eq!(
        json_of(&facts.subagent_calls),
        json!([{
            "callId": "c1", "name": "weather", "output": { "code": "REMOTE_AGENT_START_FAILED" },
            "status": "failed", "turnIndex": 0,
        }])
    );
}

#[test]
fn extracts_inline_subagent_calls_from_subagent_started_events() {
    let facts = derive(vec![json!({
        "type": "subagent.started",
        "data": { "callId": "c1", "subagentName": "inline-agent" },
    })]);
    let names: Vec<&str> = facts
        .subagent_calls
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, ["inline-agent"]);
    assert_eq!(json_of(&facts.subagent_calls[0].status), json!("working"));
}

#[test]
fn preserves_explicit_cancellation_even_when_the_action_reports_failure_or_a_late_completion() {
    let cancelled = json!({
        "type": "action.result",
        "data": {
            "sequence": 1, "stepIndex": 0, "turnId": "t1", "status": "failed",
            "result": {
                "callId": "c1", "kind": "subagent-result", "origin": "child", "subagentName": "researcher",
                "isError": true, "output": "The agent invocation was cancelled.",
                "outcome": {
                    "kind": "parked",
                    "result": { "kind": "cancelled" },
                    "usageDelta": { "inputTokens": 0, "outputTokens": 0, "cacheReadTokens": 0, "cacheWriteTokens": 0 },
                },
            },
        },
    });
    let late_completion = json!({
        "type": "subagent.completed",
        "data": { "callId": "c1", "subagentName": "researcher", "output": "late result" },
    });
    for events in [
        vec![cancelled.clone()],
        vec![cancelled.clone(), late_completion],
    ] {
        let calls = json_of(&derive(events).subagent_calls);
        assert_match(
            &calls[0],
            &json!({ "status": "cancelled", "output": "The agent invocation was cancelled." }),
        );
    }
}

#[test]
fn records_every_subagent_invocation_separately() {
    let facts = derive(vec![
        json!({ "type": "subagent.started", "data": { "callId": "c1", "subagentName": "agent-a" } }),
        json!({ "type": "subagent.started", "data": { "callId": "c2", "subagentName": "agent-a" } }),
    ]);
    let names: Vec<&str> = facts
        .subagent_calls
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, ["agent-a", "agent-a"]);
    assert_eq!(facts.subagent_call_count, 2);
}

#[test]
fn captures_failure_code_from_session_failed_event() {
    let facts = derive(vec![json!({
        "type": "session.failed",
        "data": { "code": "TIMEOUT", "message": "Run timed out", "sessionId": "s1" },
    })]);
    assert_eq!(facts.failure_code.as_deref(), Some("TIMEOUT"));
}

#[test]
fn collects_hitl_input_requests() {
    let facts = derive(vec![turn_started("t1", 0), input_requested(&["r1", "r2"])]);
    let ids: Vec<&str> = facts
        .input_requests
        .iter()
        .map(|r| r.request_id.as_str())
        .collect();
    assert_eq!(ids, ["r1", "r2"]);
}

#[test]
fn marks_the_run_parked_when_it_ends_on_unanswered_input_requests() {
    let facts = derive(vec![
        turn_started("t1", 0),
        input_requested(&["r1"]),
        turn_completed(1),
        waiting(),
    ]);
    assert!(facts.parked);
}

#[test]
fn does_not_mark_the_run_parked_when_the_turn_continued_past_the_input_request() {
    let facts = derive(vec![
        turn_started("t1", 0),
        input_requested(&["r1"]),
        json!({ "type": "input.resolved", "data": { "turnId": "t1", "sequence": 1, "stepIndex": 0, "resolutions": [{ "kind": "tool-approval", "requestId": "r1", "outcome": "approved" }] } }),
        json!({ "type": "message.completed", "data": { "finishReason": "stop", "message": "done", "stepIndex": 1, "turnId": "t1", "sequence": 2 } }),
        turn_completed(3),
        waiting(),
    ]);
    assert!(!facts.parked);
}
