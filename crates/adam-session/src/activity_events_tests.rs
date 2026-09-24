//! Port of `execution/activity-events.test.ts` onto [`project_activity_events`]. All 8 cases have
//! a working Rust port; none are adapted.

use adam_harness::presentation_text::MAX_ACTIVITY_TEXT_LENGTH;
use adam_protocol::activity::{
    ActivityActionIdentityV1, ActivityActionKind, ActivityActionPhase, ActivityWorkPhase,
};
use serde_json::json;

use super::*;

fn lineage() -> ActivityWorkIdentityV1 {
    ActivityWorkIdentityV1 {
        call_id: None,
        id: "work:root:turn".to_string(),
        kind: ActivityWorkKind::RootTurn,
        label: None,
        name: None,
        parent_id: None,
        root_session_id: "root".to_string(),
        root_turn_id: "turn".to_string(),
        session_id: None,
        turn_id: None,
        extra: Default::default(),
    }
}

fn parent_lineage() -> ActivityWorkIdentityV1 {
    let mut work = lineage();
    work.session_id = Some("root".to_string());
    work.turn_id = Some("turn".to_string());
    work
}

#[test]
fn projects_tools_and_skills_without_inputs() {
    let event = json!({
        "type": "actions.requested",
        "data": {
            "actions": [
                {"callId": "tool-1", "input": {"secret": "hidden"}, "kind": "tool-call", "toolName": "search"},
                {"callId": "skill-1", "input": {"skill": "private"}, "kind": "load-skill"},
            ],
            "presentation": {"tool-1": {"label": "Search issues"}},
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let result = project_activity_events("2026-01-01T00:00:00Z", &event, None, &lineage());

    assert_eq!(
        result,
        vec![
            ActivityEventV1::ActionStarted {
                action: ActivityActionIdentityV1 {
                    id: "action:work:root:turn:tool-1".to_string(),
                    kind: ActivityActionKind::Tool,
                    name: "search".to_string(),
                    parent_work_id: "work:root:turn".to_string(),
                    root_turn_id: "turn".to_string(),
                    step_index: 0,
                },
                event_id: "action:work:root:turn:tool-1:started".to_string(),
                started_at: "2026-01-01T00:00:00Z".to_string(),
            },
            ActivityEventV1::ActionLabelUpdated {
                action_id: "action:work:root:turn:tool-1".to_string(),
                event_id: "action:work:root:turn:tool-1:label".to_string(),
                label: "Search issues".to_string(),
            },
            ActivityEventV1::ActionStarted {
                action: ActivityActionIdentityV1 {
                    id: "action:work:root:turn:skill-1".to_string(),
                    kind: ActivityActionKind::Skill,
                    name: "load_skill".to_string(),
                    parent_work_id: "work:root:turn".to_string(),
                    root_turn_id: "turn".to_string(),
                    step_index: 0,
                },
                event_id: "action:work:root:turn:skill-1:started".to_string(),
                started_at: "2026-01-01T00:00:00Z".to_string(),
            },
        ]
    );
}

#[test]
fn normalizes_and_bounds_authorization_blocker_labels() {
    let display_name = format!("Sign\u{0000} in {}", "x".repeat(600));
    let event = json!({
        "type": "authorization.required",
        "data": {
            "attemptId": "attempt-1",
            "authorization": {"displayName": display_name},
            "description": "Authorize",
            "name": "provider",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let mut result = project_activity_events("2026-01-01T00:00:00Z", &event, None, &lineage());
    assert_eq!(result.len(), 1);

    let ActivityEventV1::BlockerStarted { blocker, .. } = result.remove(0) else {
        panic!("expected a blocker.started event");
    };
    let label = blocker.label.expect("a normalized label");
    assert!(!label.contains('\u{0000}'));
    assert_eq!(label.chars().count(), MAX_ACTIVITY_TEXT_LENGTH);
}

#[test]
fn normalizes_and_bounds_input_blocker_labels() {
    let prompt = format!("Choose\u{0007} {}", "y".repeat(600));
    let event = json!({
        "type": "input.requested",
        "data": {
            "requests": [
                {
                    "action": {"callId": "tool-1", "input": {}, "kind": "tool-call", "toolName": "search"},
                    "kind": "question",
                    "prompt": prompt,
                    "requestId": "request-1",
                },
            ],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let mut result = project_activity_events("2026-01-01T00:00:00Z", &event, None, &lineage());
    assert_eq!(result.len(), 1);

    let ActivityEventV1::BlockerStarted { blocker, .. } = result.remove(0) else {
        panic!("expected a blocker.started event");
    };
    let label = blocker.label.expect("a normalized label");
    assert!(!label.contains('\u{0007}'));
    assert_eq!(label.chars().count(), MAX_ACTIVITY_TEXT_LENGTH);
}

#[test]
fn projects_safe_tool_updates_from_partial_events() {
    let event = json!({
        "type": "action.partial",
        "data": {
            "presentation": {"tool-1": {"label": "Collecting sources"}},
            "result": {
                "callId": "tool-1",
                "kind": "tool-result",
                "output": {"secret": "hidden"},
                "toolName": "search",
            },
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let result = project_activity_events(
        "2026-01-01T00:00:01Z",
        &event,
        Some("partial-1"),
        &lineage(),
    );

    assert_eq!(
        result,
        vec![ActivityEventV1::ActionLabelUpdated {
            action_id: "action:work:root:turn:tool-1".to_string(),
            event_id: "action:work:root:turn:tool-1:update:partial-1".to_string(),
            label: "Collecting sources".to_string(),
        }]
    );
}

#[test]
fn projects_successful_result_text_before_tool_settlement() {
    let event = json!({
        "type": "action.result",
        "data": {
            "presentation": {"tool-1": {"label": "Report ready"}},
            "result": {
                "callId": "tool-1",
                "kind": "tool-result",
                "output": {"report": "hidden"},
                "toolName": "build_report",
            },
            "sequence": 0,
            "status": "completed",
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let result =
        project_activity_events("2026-01-01T00:00:02Z", &event, Some("result-1"), &lineage());

    assert_eq!(
        result,
        vec![
            ActivityEventV1::ActionLabelUpdated {
                action_id: "action:work:root:turn:tool-1".to_string(),
                event_id: "action:work:root:turn:tool-1:result:result-1".to_string(),
                label: "Report ready".to_string(),
            },
            ActivityEventV1::ActionSettled {
                action_id: "action:work:root:turn:tool-1".to_string(),
                event_id: "action:work:root:turn:tool-1:settled:completed".to_string(),
                outcome: ActivityActionPhase::Completed,
                settled_at: "2026-01-01T00:00:02Z".to_string(),
            },
        ]
    );
}

#[test]
fn projects_safe_failed_tool_settlement() {
    let event = json!({
        "type": "action.result",
        "data": {
            "error": {"code": "FAILED", "message": "private detail"},
            "result": {
                "callId": "tool-1",
                "isError": true,
                "kind": "tool-result",
                "output": {"secret": "hidden"},
                "toolName": "search",
            },
            "sequence": 0,
            "status": "failed",
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let result = project_activity_events("2026-01-01T00:00:01Z", &event, None, &lineage());

    assert_eq!(
        result,
        vec![ActivityEventV1::ActionSettled {
            action_id: "action:work:root:turn:tool-1".to_string(),
            event_id: "action:work:root:turn:tool-1:settled:failed".to_string(),
            outcome: ActivityActionPhase::Failed,
            settled_at: "2026-01-01T00:00:01Z".to_string(),
        }]
    );
}

#[test]
fn settles_delegated_work_from_its_parent_action_result() {
    let work_id = format!(
        "work:{}",
        adam_harness::handles::operation_id::derive_agent_operation_id("child-1", "root", "turn")
    );
    let event = json!({
        "type": "action.result",
        "data": {
            "result": {
                "callId": "child-1",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "terminal",
                    "result": {"kind": "succeeded", "output": "done"},
                    "usageDelta": {
                        "cacheReadTokens": 0,
                        "cacheWriteTokens": 0,
                        "inputTokens": 0,
                        "outputTokens": 0,
                    },
                },
                "output": "done",
                "subagentName": "researcher",
            },
            "sequence": 0,
            "status": "completed",
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let result = project_activity_events("2026-01-01T00:00:02Z", &event, None, &parent_lineage());

    assert_eq!(
        result,
        vec![ActivityEventV1::WorkSettled {
            event_id: format!("{work_id}:settled:completed"),
            outcome: ActivityWorkPhase::Completed,
            settled_at: "2026-01-01T00:00:02Z".to_string(),
            work_id,
        }]
    );
}

#[test]
fn keeps_delegated_work_active_for_a_background_receipt() {
    let event = json!({
        "type": "action.result",
        "data": {
            "result": {
                "backgroundTask": {"status": "working", "taskId": "task-1"},
                "callId": "child-1",
                "kind": "subagent-result",
                "origin": "child",
                "outcome": {
                    "kind": "parked",
                    "result": {"kind": "succeeded", "output": "working"},
                    "usageDelta": {
                        "cacheReadTokens": 0,
                        "cacheWriteTokens": 0,
                        "inputTokens": 0,
                        "outputTokens": 0,
                    },
                },
                "output": "working",
                "subagentName": "researcher",
            },
            "sequence": 0,
            "status": "completed",
            "stepIndex": 0,
            "turnId": "turn",
        },
    });

    let result = project_activity_events("2026-01-01T00:00:02Z", &event, None, &parent_lineage());

    assert_eq!(result, Vec::<ActivityEventV1>::new());
}
