//! `harness/workflow-tool-run-registry.test.ts`, ported 1:1 against the shared registry in
//! `adam-tasks` (eve keeps it under `harness/`).

use adam_protocol::{JsonObject, TaskDeliveryPolicy, TaskView};
use adam_tasks::{
    WorkflowToolRun, find_blocking_workflow_tool_run, get_session_task_cohorts,
    get_workflow_tool_runs, read_workflow_task_view, record_workflow_task_view,
    register_workflow_tool_run, remove_blocking_workflow_tool_runs, resolve_task_delivery_context,
};
use serde_json::{Value as JsonValue, json};

fn waiting(turn_id: &str) -> JsonValue {
    json!({
        "lifetime": "turn",
        "callId": "same-call",
        "toolName": "research",
        "origin": { "turnId": turn_id, "stepIndex": 0 },
        "address": { "runId": format!("run-{turn_id}"), "hookToken": format!("hook-{turn_id}") },
    })
}

fn task(task_id: &str) -> JsonValue {
    let mut entry = waiting("turn-a");
    entry["callId"] = json!(task_id);
    entry["lifetime"] = json!("session");
    entry["address"] =
        json!({ "runId": format!("run-{task_id}"), "hookToken": format!("hook-{task_id}") });
    entry["task"] = json!({
        "taskId": task_id,
        "metadata": { "kind": "tool", "name": "research" },
        "dispatchContext": { "auth": { "current": null, "initiator": null } },
    });
    entry
}

fn run(value: JsonValue) -> WorkflowToolRun {
    serde_json::from_value(value).unwrap()
}

fn register(state: Option<JsonObject>, value: JsonValue) -> Option<JsonObject> {
    register_workflow_tool_run(state.as_ref(), run(value)).unwrap()
}

fn view(value: JsonValue) -> TaskView {
    serde_json::from_value(value).unwrap()
}

fn registry(runs: JsonValue) -> JsonObject {
    json!({ "eve.workflowTool": { "version": 3, "runs": runs } })
        .as_object()
        .cloned()
        .unwrap()
}

fn runs_json(state: Option<&JsonObject>) -> Vec<JsonValue> {
    get_workflow_tool_runs(state)
        .unwrap()
        .into_iter()
        .map(|entry| serde_json::to_value(entry).unwrap())
        .collect()
}

fn error_of(state: JsonObject) -> String {
    get_workflow_tool_runs(Some(&state))
        .unwrap_err()
        .to_string()
}

#[test]
fn stores_blocking_and_background_runs_together_under_eve_workflow_tool() {
    let state = register(register(None, waiting("turn-a")), task("task-a"));
    assert_eq!(
        JsonValue::Object(state.unwrap()),
        json!({ "eve.workflowTool": { "version": 3, "runs": [waiting("turn-a"), task("task-a")] } })
    );
}

#[test]
fn clears_only_one_turn_while_retaining_another_turn_live_tasks_and_completed_payloads() {
    let mut state = register(None, waiting("turn-a"));
    state = register(state, waiting("turn-b"));
    state = register(state, task("task-a"));
    state = register(state, task("task-b"));
    state = record_workflow_task_view(
        state.as_ref(),
        &view(json!({
            "taskId": "task-a",
            "metadata": { "kind": "tool", "name": "research" },
            "status": "completed",
            "lastOutput": { "type": "result", "data": "first" },
        })),
    )
    .unwrap();
    state = remove_blocking_workflow_tool_runs(state.as_ref(), "turn-a", None).unwrap();

    let entries: Vec<(JsonValue, JsonValue)> = runs_json(state.as_ref())
        .into_iter()
        .map(|entry| (entry["lifetime"].clone(), entry["callId"].clone()))
        .collect();
    assert_eq!(
        entries,
        vec![
            (json!("turn"), json!("same-call")),
            (json!("session"), json!("task-a")),
            (json!("session"), json!("task-b")),
        ]
    );
    assert_eq!(
        find_blocking_workflow_tool_run(state.as_ref(), "same-call", Some("turn-a")).unwrap(),
        None
    );
    assert_eq!(
        find_blocking_workflow_tool_run(state.as_ref(), "same-call", Some("turn-b")).unwrap(),
        match run(waiting("turn-b")) {
            WorkflowToolRun::Blocking(run) => Some(run),
            other => panic!("expected a blocking run, got {other:?}"),
        }
    );
    let pending = resolve_task_delivery_context(
        state.as_ref(),
        "task-a:ready:completed",
        TaskDeliveryPolicy::Cohort,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        serde_json::to_value(pending.phase).unwrap(),
        json!("pending")
    );
    state = record_workflow_task_view(
        state.as_ref(),
        &view(json!({
            "taskId": "task-b",
            "metadata": { "kind": "tool", "name": "research" },
            "status": "failed",
            "lastOutput": { "type": "error", "data": "second" },
        })),
    )
    .unwrap();
    let cleared = remove_blocking_workflow_tool_runs(state.as_ref(), "turn-b", None).unwrap();
    let restored: JsonObject =
        serde_json::from_str(&serde_json::to_string(&cleared).unwrap()).unwrap();
    let before_report = serde_json::to_string(&restored).unwrap();
    let report = resolve_task_delivery_context(
        Some(&restored),
        "task-b:ready:failed",
        TaskDeliveryPolicy::Cohort,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        serde_json::to_value(report.phase).unwrap(),
        json!("settled")
    );
    assert!(report.context.contains("first"), "{}", report.context);
    assert!(report.context.contains("second"), "{}", report.context);
    let cohorts: Vec<String> = get_session_task_cohorts(Some(&restored))
        .unwrap()
        .into_iter()
        .map(|(_, cohort)| cohort)
        .collect();
    assert_eq!(cohorts, vec!["task-a", "task-a"]);
    let unchanged = remove_blocking_workflow_tool_runs(Some(&restored), "turn-a", None).unwrap();
    assert_eq!(serde_json::to_string(&unchanged).unwrap(), before_report);
}

#[test]
fn preserves_malformed_historical_results_during_unrelated_ownership_mutations() {
    let mut retained = task("old");
    retained["task"]["outcome"] = json!({ "status": "completed" });
    let mut state = Some(registry(json!([retained.clone()])));
    state = register(state, waiting("turn-b"));
    state = register(state, task("live"));
    state = record_workflow_task_view(
        state.as_ref(),
        &view(json!({
            "taskId": "live",
            "metadata": { "kind": "tool", "name": "research" },
            "status": "cancelled",
        })),
    )
    .unwrap();
    state = remove_blocking_workflow_tool_runs(state.as_ref(), "turn-b", None).unwrap();

    let entries = runs_json(state.as_ref());
    assert_eq!(entries[0], retained);
    let adam_tasks::WorkflowToolRun::Background(old) = run(retained) else {
        panic!("expected a background run");
    };
    let error = read_workflow_task_view(&old.task).unwrap_err().to_string();
    assert!(error.contains("Corrupt workflow task result"), "{error}");
    assert_eq!(entries.len(), 2);
}

#[test]
fn retains_creator_auth_and_opaque_selections_without_sharing_parsed_mutable_containers() {
    let principal = json!({
        "attributes": { "roles": ["researcher"], "team": "eve" },
        "authenticator": "test",
        "principalId": "alice",
        "principalType": "user",
    });
    let mut retained = task("task-a");
    retained["task"]["dispatchContext"] = json!({
        "auth": { "current": principal, "initiator": principal },
        "sessionDynamicSubagentSelections": { "researcher": { "futureSelection": true } },
    });
    // Rust ownership already rules out shared mutable containers; the parsed entry must equal
    // the retained one, keep its background lifetime, and carry the opaque selection verbatim.
    let parsed = runs_json(Some(&registry(json!([retained.clone()]))));
    assert_eq!(parsed[0], retained);
    assert_eq!(parsed[0]["lifetime"], json!("session"));
    assert_eq!(
        parsed[0]["task"]["dispatchContext"]["sessionDynamicSubagentSelections"]["researcher"],
        json!({ "futureSelection": true })
    );
}

#[test]
fn reads_creator_auth_and_dynamic_selections_restored_in_the_workflow_vm() {
    let mut entry = task("task-a");
    entry["task"]["dispatchContext"] = json!({
        "auth": {
            "current": {
                "attributes": { "roles": ["researcher"] },
                "authenticator": "test",
                "principalId": "alice",
                "principalType": "user",
            },
            "initiator": null,
        },
        "sessionDynamicSubagentSelections": { "researcher": { "futureSelection": true } },
        "turnDynamicSubagentSelections": {},
    });
    let state = registry(json!([entry.clone()]));
    // eve re-parses the state inside a workflow VM; adam's equivalent is a serialized round trip.
    let restored: JsonObject =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(runs_json(Some(&restored)), vec![entry]);
    register_workflow_tool_run(Some(&restored), run(waiting("turn-b"))).unwrap();
}

#[test]
fn rejects_malformed_retained_creator_authority() {
    let contexts = [
        json!({ "auth": { "current": null } }),
        json!({ "auth": { "current": null, "initiator": null, "injected": true } }),
        json!({ "auth": {
            "current": {
                "attributes": { "roles": [null] },
                "authenticator": "test",
                "principalId": "alice",
                "principalType": "user",
            },
            "initiator": null,
        } }),
        json!({ "auth": {
            "current": {
                "attributes": { "roles": ["researcher", 1] },
                "authenticator": "test",
                "principalId": "alice",
                "principalType": "user",
            },
            "initiator": null,
        } }),
        json!({ "auth": {
            "current": {
                "attributes": {},
                "authenticator": "test",
                "principalId": "alice",
                "principalType": "user",
                "injected": true,
            },
            "initiator": null,
        } }),
        json!({ "auth": { "current": null, "initiator": null }, "sessionDynamicSubagentSelections": [] }),
    ];
    for dispatch_context in contexts {
        let mut entry = task("task-a");
        entry["task"]["dispatchContext"] = dispatch_context.clone();
        let error = match get_workflow_tool_runs(Some(&registry(json!([entry])))) {
            Ok(_) => format!("accepted {dispatch_context}"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("Corrupt workflow tool run registry"),
            "{dispatch_context}: {error}"
        );
    }
}

#[test]
fn rejects_duplicate_originating_call_identities_even_without_task_payloads() {
    let error = error_of(registry(json!([waiting("turn-a"), waiting("turn-a")])));
    assert!(error.contains("Run identities must be unique"), "{error}");
}

#[test]
fn rejects_corrupt_terminal_usage() {
    for cost in [json!("Infinity"), json!("NaN"), json!(-1), json!("0")] {
        let mut entry = task("task-a");
        entry["task"]["outcome"] = json!({
            "status": "completed",
            "lastOutput": { "type": "result", "data": "done" },
            "usage": {
                "cacheReadTokens": 0,
                "cacheWriteTokens": 0,
                "inputTokens": 1,
                "outputTokens": 1,
                "costUsd": cost,
            },
        });
        let parsed: Result<WorkflowToolRun, _> = serde_json::from_value(entry);
        let error = match parsed {
            Err(error) => error.to_string(),
            Ok(WorkflowToolRun::Background(run)) => {
                read_workflow_task_view(&run.task).unwrap_err().to_string()
            }
            Ok(other) => panic!("expected a background run, got {other:?}"),
        };
        assert!(
            error.contains("Corrupt workflow task result") || error.contains("invalid type"),
            "{cost}: {error}"
        );
    }
}

#[test]
fn does_not_change_lifetime_on_replay() {
    let state = register(None, waiting("turn-a"));
    let mut replayed = task("task-a");
    replayed["callId"] = json!("same-call");
    let error = register_workflow_tool_run(state.as_ref(), run(replayed))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("Replayed invocation changed its ownership"),
        "{error}"
    );
}

#[test]
fn rejects_the_task_only_index_from_main() {
    let state = json!({ "eve.tasks": { "version": 2, "tasks": [] } })
        .as_object()
        .cloned()
        .unwrap();
    assert!(error_of(state).contains("Unsupported workflow tool run state"));
}

#[test]
fn rejects_the_separate_blocking_run_store_from_main() {
    let state = json!({ "eve.runtime.workflowToolRuns": [] })
        .as_object()
        .cloned()
        .unwrap();
    assert!(error_of(state).contains("Unsupported workflow tool run state"));
}
