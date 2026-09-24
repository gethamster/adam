//! `execution/session/state-compatibility.test.ts`.
//!
//! Only `describe("additive durable state")` is ported. `describe("handoff state inspection")`
//! exercises `isSessionStateIdleForHandoff`, which belongs to eve's cross-deployment session
//! handoff; adam has no deployment handoff (per-run streams outlive their run, see
//! `adam-session/src/lib.rs`), so those eight call-sites have no adam subject and are adapted:
//! "accepts additive framework metadata and opaque authored state", "allows an idle %s agent
//! handle to cross a handoff" (parked/available), "refuses an active %s agent handle"
//! (starting/running/reserved/claimed), "parses idle handles before accepting them", "parses
//! settled entries before checking their terminal status", "does not skip task parsing when
//! another registry is busy", "validates retained results even when other work prevents
//! handoff", "refuses nonempty or unreadable pending work in %s" (the 7-key `it.each`). The one
//! handoff assertion inside the ported case is dropped for the same reason.

use adam_protocol::activity::parse_activity_work_identity_v1;
use adam_protocol::{JsonObject, JsonValue, TaskView};
use adam_tasks::workflow_tool_runs::{
    WorkflowToolRun, get_background_workflow_tool_runs, read_workflow_task_view,
    record_workflow_task_view, register_workflow_tool_run,
};
use serde_json::json;

fn object(value: JsonValue) -> JsonObject {
    value.as_object().cloned().expect("object")
}

/// `JSON.parse(JSON.stringify(value))`.
fn restored(value: &JsonObject) -> JsonObject {
    serde_json::from_str(&serde_json::to_string(value).unwrap()).unwrap()
}

/// `toMatchObject`: every key of `expected` is present in `actual` with a matching value.
fn assert_matches(actual: &JsonValue, expected: &JsonValue, path: &str) {
    match (actual, expected) {
        (JsonValue::Object(actual), JsonValue::Object(expected)) => {
            for (key, value) in expected {
                let child = actual
                    .get(key)
                    .unwrap_or_else(|| panic!("{path}.{key} is missing"));
                assert_matches(child, value, &format!("{path}.{key}"));
            }
        }
        (JsonValue::Array(actual), JsonValue::Array(expected)) => {
            assert_eq!(actual.len(), expected.len(), "{path} length");
            for (index, (actual, expected)) in actual.iter().zip(expected).enumerate() {
                assert_matches(actual, expected, &format!("{path}[{index}]"));
            }
        }
        _ => assert_eq!(actual, expected, "{path}"),
    }
}

#[test]
fn preserves_task_extensions_through_parsing_replayed_creation_and_duplicate_terminal_deliveries() {
    let metadata = json!({ "kind": "tool", "name": "research" });
    let activity = json!({
        "id": "work",
        "kind": "task",
        "rootSessionId": "root",
        "rootTurnId": "turn",
        "futureActivity": { "label": "Alice's research" },
    });
    let task = json!({
        "callId": "task",
        "toolName": "research",
        "lifetime": "session",
        "origin": { "turnId": "turn", "stepIndex": 0, "futureOrigin": true },
        "address": { "runId": "run", "hookToken": "inbox", "futureAddress": true },
        "futureInvocation": true,
        "task": {
            "taskId": "task",
            "metadata": metadata,
            "activityWorkIdentity": activity,
            "futureTask": { "revision": 2 },
            "outcome": {
                "status": "completed",
                "lastOutput": { "type": "result", "data": "done", "futureOutput": true },
                "usage": {
                    "inputTokens": 1,
                    "outputTokens": 2,
                    "cacheReadTokens": 0,
                    "cacheWriteTokens": 0,
                    "futureUsage": true,
                },
                "futureView": true,
            },
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
        },
    });
    let state = object(json!({
        "authored": { "opaque": true },
        "eve.workflowTool": { "version": 3, "runs": [task], "futureIndex": true },
    }));

    let parsed = get_background_workflow_tool_runs(Some(&restored(&state))).expect("parses");
    assert_eq!(
        serde_json::to_value(
            parsed
                .into_iter()
                .map(WorkflowToolRun::Background)
                .collect::<Vec<_>>()
        )
        .unwrap(),
        json!([task])
    );
    let identity = parse_activity_work_identity_v1(&activity).expect("additive identity parses");
    assert_eq!(serde_json::to_value(identity).unwrap(), activity);

    let replayed: WorkflowToolRun = serde_json::from_value(json!({
        "callId": "task",
        "toolName": "research",
        "lifetime": "session",
        "origin": { "turnId": "turn", "stepIndex": 0 },
        "address": { "runId": "new-run", "hookToken": "inbox" },
        "task": {
            "taskId": "task",
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
            "metadata": metadata,
            "activityWorkIdentity": {
                "id": "work",
                "kind": "task",
                "rootSessionId": "root",
                "rootTurnId": "turn",
            },
        },
    }))
    .expect("replayed entry");
    let updated = register_workflow_tool_run(Some(&restored(&state)), replayed)
        .expect("registers")
        .expect("state");
    let view: TaskView = serde_json::from_value(json!({
        "taskId": "task",
        "metadata": metadata,
        "status": "completed",
        "lastOutput": { "type": "result", "data": "updated" },
        "usage": { "inputTokens": 3, "outputTokens": 4, "cacheReadTokens": 0, "cacheWriteTokens": 0 },
    }))
    .expect("view");
    let saved = record_workflow_task_view(Some(&updated), &view)
        .expect("records")
        .expect("state");
    assert_matches(
        &JsonValue::Object(restored(&saved)),
        &json!({
            "authored": { "opaque": true },
            "eve.workflowTool": {
                "version": 3,
                "futureIndex": true,
                "runs": [{
                    "address": { "runId": "new-run", "futureAddress": true },
                    "origin": { "futureOrigin": true },
                    "futureInvocation": true,
                    "task": {
                        "futureTask": { "revision": 2 },
                        "activityWorkIdentity": activity,
                        "outcome": {
                            "futureView": true,
                            "lastOutput": { "data": "done", "futureOutput": true },
                            "usage": { "inputTokens": 1, "futureUsage": true },
                        },
                    },
                }],
            },
        }),
        "saved",
    );

    let cancelled_view: TaskView = serde_json::from_value(json!({
        "taskId": "task",
        "metadata": metadata,
        "status": "cancelled",
    }))
    .expect("view");
    let cancelled = record_workflow_task_view(Some(&saved), &cancelled_view)
        .expect("records")
        .expect("state");
    let retained = get_background_workflow_tool_runs(Some(&restored(&cancelled))).expect("parses");
    assert_matches(
        retained[0].task.outcome.as_ref().expect("outcome"),
        &json!({ "futureView": true, "status": "completed" }),
        "outcome",
    );
    assert_eq!(cancelled, saved, "a duplicate terminal delivery is a no-op");
    let view = read_workflow_task_view(&retained[0].task)
        .expect("reads")
        .expect("view");
    assert_eq!(
        serde_json::to_value(view).unwrap()["lastOutput"]["data"],
        json!("done")
    );
}
