//! `harness/workflow-tool-run-tasks.test.ts`, ported 1:1 against the shared registry in
//! `adam-tasks` (eve keeps it under `harness/`).

use adam_protocol::{JsonObject, TaskView};
use adam_tasks::{
    BackgroundWorkflowToolRun, DeriveTaskIdInput, WorkflowToolRun, derive_task_id,
    find_background_workflow_tool_run, get_background_workflow_tool_runs, get_session_task_cohorts,
    get_task_cohort_id, read_workflow_task_view, record_workflow_task_view,
    register_workflow_tool_run,
};
use serde_json::{Value as JsonValue, json};

type State = Option<JsonObject>;

fn metadata() -> JsonValue {
    json!({ "kind": "tool", "name": "research" })
}

fn dispatch_context() -> JsonValue {
    json!({ "auth": { "current": null, "initiator": null } })
}

fn base() -> JsonValue {
    json!({
        "callId": "task_a",
        "toolName": "research",
        "lifetime": "session",
        "origin": { "turnId": "turn-1", "stepIndex": 0 },
        "address": { "runId": "run-1", "hookToken": "task:token-1" },
        "task": { "dispatchContext": dispatch_context(), "metadata": metadata(), "taskId": "task_a" },
    })
}

fn task(task_id: &str, created_by_turn_id: &str) -> JsonValue {
    json!({
        "callId": task_id,
        "toolName": "research",
        "lifetime": "session",
        "origin": { "turnId": created_by_turn_id, "stepIndex": 0 },
        "address": { "runId": format!("run-{task_id}"), "hookToken": format!("inbox-{task_id}") },
        "task": { "dispatchContext": dispatch_context(), "metadata": metadata(), "taskId": task_id },
    })
}

fn terminal(task_id: &str, status: &str) -> JsonValue {
    match status {
        "cancelled" => json!({ "metadata": metadata(), "status": status, "taskId": task_id }),
        "completed" => json!({
            "metadata": metadata(), "status": status, "taskId": task_id,
            "lastOutput": { "type": "result", "data": "done" },
        }),
        _ => json!({
            "metadata": metadata(), "status": status, "taskId": task_id,
            "lastOutput": { "type": "error", "data": "failed" },
        }),
    }
}

fn run(value: JsonValue) -> WorkflowToolRun {
    serde_json::from_value(value).unwrap()
}

fn register(state: &State, value: JsonValue) -> State {
    register_workflow_tool_run(state.as_ref(), run(value)).unwrap()
}

fn record(state: &State, view: JsonValue) -> State {
    let view: TaskView = serde_json::from_value(view).unwrap();
    record_workflow_task_view(state.as_ref(), &view).unwrap()
}

fn background(state: &State) -> Vec<BackgroundWorkflowToolRun> {
    get_background_workflow_tool_runs(state.as_ref()).unwrap()
}

fn found(state: &State, task_id: &str) -> Option<JsonValue> {
    find_background_workflow_tool_run(state.as_ref(), task_id)
        .unwrap()
        .map(|entry| serde_json::to_value(WorkflowToolRun::Background(entry)).unwrap())
}

fn cohorts(state: &State) -> Vec<String> {
    background(state)
        .iter()
        .map(|entry| get_task_cohort_id(&entry.task).to_string())
        .collect()
}

fn registry(runs: JsonValue) -> JsonObject {
    json!({ "eve.workflowTool": { "version": 3, "runs": runs } })
        .as_object()
        .cloned()
        .unwrap()
}

fn registry_error(state: JsonObject) -> String {
    get_background_workflow_tool_runs(Some(&state))
        .unwrap_err()
        .to_string()
}

#[test]
fn returns_an_empty_index_when_the_key_is_absent() {
    assert!(background(&Some(JsonObject::new())).is_empty());
    assert!(background(&None).is_empty());
}

#[test]
fn records_a_task_and_finds_it_by_id() {
    let state = register(&None, base());
    assert_eq!(found(&state, "task_a"), Some(base()));
    assert_eq!(found(&state, "task_other"), None);
}

#[test]
fn keeps_activity_identity_in_the_persisted_task_index() {
    let identity = json!({
        "callId": "call-1",
        "id": "work:task",
        "kind": "task",
        "name": "research",
        "parentId": "work:root",
        "rootSessionId": "root-session",
        "rootTurnId": "root-turn",
    });
    let mut entry = base();
    entry["task"]["activityWorkIdentity"] = identity.clone();
    let state = register(&None, entry);
    let restored: State = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(
        found(&restored, "task_a").unwrap()["task"]["activityWorkIdentity"],
        identity
    );
}

#[test]
fn keeps_subagent_metadata_in_the_persisted_task_index() {
    let subagent =
        json!({ "agentId": "ag_worker", "kind": "subagent", "mode": "remote", "name": "research" });
    let mut entry = base();
    entry["task"]["metadata"] = subagent.clone();
    let state = register(&None, entry);
    assert_eq!(
        found(&state, "task_a").unwrap()["task"]["metadata"],
        subagent
    );
}

#[test]
fn keeps_a_terminal_view_when_replayed_activity_presentation_changes() {
    let identity = |label: &str| {
        json!({
            "callId": "call-1",
            "id": "work:task",
            "kind": "task",
            "label": label,
            "name": "research",
            "parentId": "work:root",
            "rootSessionId": "root-session",
            "rootTurnId": "root-turn",
        })
    };
    let mut first = base();
    first["task"]["activityWorkIdentity"] = identity("First label");
    let mut state = register(&None, first);
    state = record(&state, terminal("task_a", "completed"));
    let mut replay = base();
    replay["address"] = json!({ "runId": "run-2", "hookToken": "task:token-2" });
    replay["task"]["activityWorkIdentity"] = identity("Second label");
    state = register(&state, replay);

    let entry = found(&state, "task_a").unwrap();
    assert_eq!(
        entry["task"]["activityWorkIdentity"]["label"],
        json!("Second label")
    );
    assert_eq!(
        entry["task"]["outcome"],
        json!({ "status": "completed", "lastOutput": { "type": "result", "data": "done" } })
    );
}

#[test]
fn replaces_the_entry_on_replayed_creation_instead_of_duplicating_it() {
    let mut state = register(&None, base());
    let mut replay = base();
    replay["address"] = json!({ "runId": "run-2", "hookToken": "task:token-2" });
    state = register(&state, replay);
    let entries = background(&state);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].address.run_id, "run-2");
}

#[test]
fn durably_joins_overlapping_work_across_turns() {
    let initial = register(&None, task("task_a", "turn-1"));
    let second = task("task_b", "turn-2");
    let state = register(&initial, second.clone());
    let entries = background(&state);
    assert_eq!(cohorts(&state), vec!["task_a", "task_a"]);
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.origin.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-1", "turn-2"]
    );
    assert_eq!(entries[0].task.cohort_id, None);
    assert_eq!(entries[1].task.cohort_id.as_deref(), Some("task_a"));
    let restored: State = serde_json::from_str(&serde_json::to_string(&initial).unwrap()).unwrap();
    assert_eq!(register(&restored, second), state);
    assert_eq!(background(&initial).len(), 1);
}

#[test]
fn keeps_a_sibling_in_a_pending_cohort_then_starts_a_new_cohort_after_settlement() {
    for status in ["completed", "failed", "cancelled"] {
        let mut state = register(&None, task("task_a", "turn-1"));
        state = register(&state, task("task_b", "turn-1"));
        state = record(&state, terminal("task_a", status));
        state = register(&state, task("task_c", "turn-2"));
        assert_eq!(
            cohorts(&state),
            vec!["task_a", "task_a", "task_a"],
            "{status}"
        );
        let session_cohorts: Vec<String> = get_session_task_cohorts(state.as_ref())
            .unwrap()
            .into_iter()
            .map(|(_, cohort)| cohort)
            .collect();
        assert_eq!(session_cohorts, vec!["task_a", "task_a", "task_a"]);
        for task_id in ["task_b", "task_c"] {
            state = record(&state, terminal(task_id, status));
        }
        // Even another creation in the same turn must not reopen a settled cohort.
        state = register(&state, task("task_d", "turn-2"));
        assert_eq!(
            cohorts(&state),
            vec!["task_a", "task_a", "task_a", "task_d"],
            "{status}"
        );
    }
}

#[test]
fn preserves_replayed_membership_creation_provenance_order_and_settlement() {
    let mut state = register(&None, task("task_a", "turn-1"));
    state = register(&state, task("task_b", "turn-2"));
    for task_id in ["task_a", "task_b"] {
        state = record(&state, terminal(task_id, "completed"));
    }
    state = register(&state, task("task_c", "turn-3"));
    let mut replay_a = task("task_a", "turn-1");
    replay_a["origin"]["stepIndex"] = json!(9);
    replay_a["address"]["runId"] = json!("run-replayed");
    state = register(&state, replay_a);
    let mut replay_b = task("task_b", "turn-2");
    replay_b["origin"]["stepIndex"] = json!(9);
    state = register(&state, replay_b);

    let summary: Vec<JsonValue> = background(&state)
        .iter()
        .map(|entry| {
            json!({
                "taskId": entry.task.task_id,
                "cohortId": get_task_cohort_id(&entry.task),
                "turnId": entry.origin.turn_id,
                "stepIndex": entry.origin.step_index,
                "settled": entry.task.outcome.is_some(),
            })
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            json!({ "taskId": "task_a", "cohortId": "task_a", "turnId": "turn-1", "stepIndex": 0, "settled": true }),
            json!({ "taskId": "task_b", "cohortId": "task_a", "turnId": "turn-2", "stepIndex": 0, "settled": true }),
            json!({ "taskId": "task_c", "cohortId": "task_c", "turnId": "turn-3", "stepIndex": 0, "settled": false }),
        ]
    );
    assert_eq!(
        found(&state, "task_a").unwrap()["address"]["runId"],
        json!("run-replayed")
    );
    state = register(&state, task("task_d", "turn-4"));
    assert_eq!(
        found(&state, "task_d").unwrap()["task"]["cohortId"],
        json!("task_c")
    );
}

#[test]
fn rejects_an_invalid_additive_cohort_identity() {
    for cohort_id in [json!(""), json!(null), json!(42)] {
        let mut entry = task("task_a", "turn-1");
        entry["task"]["cohortId"] = cohort_id.clone();
        let error = registry_error(registry(json!([entry])));
        assert!(
            error.contains("Corrupt workflow tool run registry"),
            "{cohort_id}: {error}"
        );
    }
}

#[test]
fn validates_retained_outcomes_when_they_are_consumed() {
    let outcome =
        json!({ "lastOutput": { "data": "done", "type": "result" }, "status": "completed" });
    let mut with_outcome = base();
    with_outcome["task"]["outcome"] = outcome.clone();
    let state = register(&None, with_outcome);
    assert_eq!(found(&state, "task_a").unwrap()["task"]["outcome"], outcome);
    for invalid in [
        json!({ "status": "working" }),
        json!({ "status": "completed" }),
        json!({ "lastOutput": { "data": "wrong", "type": "result" }, "status": "failed" }),
        json!({ "lastOutput": { "data": "wrong", "type": "result" }, "status": "cancelled" }),
        json!({
            "inputRequests": [{ "requestId": "stale" }],
            "lastOutput": { "data": "done", "type": "result" },
            "status": "completed",
        }),
    ] {
        let mut entry = base();
        entry["task"]["outcome"] = invalid.clone();
        let entries =
            get_background_workflow_tool_runs(Some(&registry(json!([entry.clone()])))).unwrap();
        assert_eq!(entries[0].address.run_id, "run-1");
        assert_eq!(entries[0].address.hook_token, "task:token-1");
        let error = read_workflow_task_view(&entries[0].task)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Corrupt workflow task result"),
            "{invalid}: {error}"
        );
        let error = register_workflow_tool_run(None, run(entry))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Corrupt workflow task result"),
            "{invalid}: {error}"
        );
    }
}

#[test]
fn keeps_the_parent_s_first_outcome_across_duplicates_and_competing_deliveries() {
    for status in ["completed", "failed", "cancelled"] {
        let session = register(&None, task("task_a", "turn-1"));
        let usage = json!({ "inputTokens": 3, "outputTokens": 5, "cacheReadTokens": 0, "cacheWriteTokens": 0 });
        let mut first = terminal("task_a", status);
        first["usage"] = usage.clone();
        let state = record(&session, first.clone());
        for late in ["completed", "failed", "cancelled"] {
            assert_eq!(
                record(&state, terminal("task_a", late)),
                state,
                "{status}/{late}"
            );
        }
        let entry = find_background_workflow_tool_run(state.as_ref(), "task_a")
            .unwrap()
            .unwrap();
        let expected = if status == "cancelled" {
            json!({ "status": status, "usage": usage })
        } else {
            json!({ "status": status, "usage": usage, "lastOutput": first["lastOutput"] })
        };
        assert_eq!(
            serde_json::to_value(WorkflowToolRun::Background(entry.clone())).unwrap()["task"]["outcome"],
            expected
        );
        assert_eq!(
            serde_json::to_value(read_workflow_task_view(&entry.task).unwrap()).unwrap(),
            first
        );
    }
}

#[test]
fn rejects_an_incoming_result_with_metadata_belonging_to_a_different_task() {
    let state = register(&None, task("task_a", "turn-1"));
    let mut view = terminal("task_a", "cancelled");
    view["metadata"] = json!({ "kind": "tool", "name": "other" });
    let view: TaskView = serde_json::from_value(view).unwrap();
    let error = record_workflow_task_view(state.as_ref(), &view)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("Task view metadata does not match"),
        "{error}"
    );
}

#[test]
fn throws_on_a_corrupt_index_instead_of_treating_it_as_absent() {
    let error = registry_error(registry(json!([{ "taskId": 42 }])));
    assert!(
        error.contains("Corrupt workflow tool run registry"),
        "{error}"
    );
}

#[test]
fn rejects_missing_creator_context() {
    let mut entry = task("task_a", "turn-1");
    entry["task"]
        .as_object_mut()
        .unwrap()
        .remove("dispatchContext");
    let error = registry_error(registry(json!([entry])));
    assert!(
        error.contains("Corrupt workflow tool run registry"),
        "{error}"
    );
}

#[test]
fn rejects_reassigning_a_task_id_to_another_originating_turn() {
    let state = register(&None, task("task_a", "turn-1"));
    let error = register_workflow_tool_run(state.as_ref(), run(task("task_a", "turn-2")))
        .unwrap_err()
        .to_string();
    assert!(error.contains("Task ids must be unique"), "{error}");
}

#[test]
fn rejects_unrecognized_task_dispatch_context_fields() {
    let mut entry = base();
    entry["task"]["dispatchContext"] = json!({
        "auth": { "current": null, "initiator": null },
        "unexpected": "receiver-context",
    });
    let error = registry_error(registry(json!([entry])));
    assert!(
        error.contains("Corrupt workflow tool run registry"),
        "{error}"
    );
}

#[test]
fn rejects_an_unsupported_registry_version() {
    let state = json!({ "eve.workflowTool": { "version": 99, "runs": [] } })
        .as_object()
        .cloned()
        .unwrap();
    assert!(registry_error(state).contains("Corrupt workflow tool run registry"));
}

#[test]
fn derive_task_id_is_deterministic_for_the_same_originating_call_and_distinct_otherwise() {
    let input = DeriveTaskIdInput {
        call_id: "call-1",
        parent_session_id: "session-1",
        parent_turn_id: "turn-1",
    };
    let id = derive_task_id(input.clone());
    assert_eq!(derive_task_id(input.clone()), id);
    assert!(id.starts_with("task_") && id.len() == 5 + 24, "{id}");
    assert!(
        id[5..]
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_ne!(
        derive_task_id(DeriveTaskIdInput {
            call_id: "call-2",
            ..input
        }),
        id
    );
}
