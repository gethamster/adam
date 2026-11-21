//! `harness/workflow-tool-runs.test.ts`.

use adam_protocol::{
    JsonObject, TaskMetadata, TaskResultOutput, TaskView, TaskViewState, ToolResultActionResult,
};
use adam_tasks::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn record() -> WorkflowToolRun {
    WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
        call_id: "call_1".into(),
        tool_name: "deploy".into(),
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id: "turn-1".into(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            run_id: "wrun_1".into(),
            hook_token: "eve:workflow-tool-run:abc".into(),
        },
        extra: Default::default(),
    })
}

fn blocking(run: WorkflowToolRun) -> BlockingWorkflowToolRun {
    match run {
        WorkflowToolRun::Blocking(run) => run,
        other => panic!("expected blocking run, got {other:?}"),
    }
}

fn state(value: serde_json::Value) -> JsonObject {
    value.as_object().cloned().unwrap()
}

#[test]
fn rejects_the_previous_registry_format_before_using_its_run_records() {
    let raw = state(
        json!({"eve.workflowTool": {"version": 1, "runs": [serde_json::to_value(record()).unwrap()]}}),
    );
    let error = get_blocking_workflow_tool_runs(Some(&raw), None).unwrap_err();
    assert!(
        error
            .message()
            .contains("Corrupt workflow tool run registry")
    );
}

#[test]
fn records_finds_and_removes_runs_by_call_id() {
    let recorded =
        register_workflow_tool_run(Some(&state(json!({"other": true}))), record()).unwrap();
    assert_eq!(
        get_blocking_workflow_tool_runs(recorded.as_ref(), None).unwrap(),
        vec![blocking(record())]
    );
    assert_eq!(
        find_blocking_workflow_tool_run(recorded.as_ref(), "call_1", Some("turn-1")).unwrap(),
        Some(blocking(record()))
    );
    let mut replacement = blocking(record());
    replacement.address.run_id = "wrun_2".into();
    let replaced =
        register_workflow_tool_run(recorded.as_ref(), replacement.clone().into()).unwrap();
    assert_eq!(
        get_blocking_workflow_tool_runs(replaced.as_ref(), None).unwrap(),
        vec![replacement]
    );

    let removed =
        remove_blocking_workflow_tool_runs(replaced.as_ref(), "turn-1", Some("call_1")).unwrap();
    assert!(
        get_blocking_workflow_tool_runs(removed.as_ref(), None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(removed, Some(state(json!({"other": true}))));
    assert_eq!(
        remove_blocking_workflow_tool_runs(removed.as_ref(), "turn-1", Some("call_1")).unwrap(),
        removed
    );
}

#[test]
fn drops_the_state_map_entirely_when_nothing_else_is_recorded() {
    let recorded = register_workflow_tool_run(None, record()).unwrap();
    assert!(recorded.is_some());
    assert_eq!(
        remove_blocking_workflow_tool_runs(recorded.as_ref(), "turn-1", None).unwrap(),
        None
    );
    assert_eq!(
        remove_blocking_workflow_tool_runs(None, "turn-1", None).unwrap(),
        None
    );
}

#[test]
fn binds_inbox_tool_results_to_the_recorded_run_by_call_id_and_tool_name() {
    let seeded = state(
        json!({"eve.harness.emission": {"turnId": "turn-1", "sequence": 0, "stepIndex": 0, "sessionStarted": true}}),
    );
    let recorded = register_workflow_tool_run(Some(&seeded), record()).unwrap();
    let result = ToolResultActionResult {
        parent_call_id: None,
        call_id: "call_1".into(),
        is_error: None,
        kind: Default::default(),
        output: json!(1),
        tool_name: "deploy".into(),
    };
    assert!(
        is_inbox_tool_result_from_recorded_workflow_tool_run(recorded.as_ref(), &result).unwrap()
    );
    let mut other_tool = result.clone();
    other_tool.tool_name = "other".into();
    assert!(
        !is_inbox_tool_result_from_recorded_workflow_tool_run(recorded.as_ref(), &other_tool)
            .unwrap()
    );
    let mut other_call = result.clone();
    other_call.call_id = "call_2".into();
    assert!(
        !is_inbox_tool_result_from_recorded_workflow_tool_run(recorded.as_ref(), &other_call)
            .unwrap()
    );
    assert!(!is_inbox_tool_result_from_recorded_workflow_tool_run(None, &result).unwrap());
}

#[test]
fn finds_a_paused_call_after_authorization_has_ended_the_visible_turn() {
    let recorded = register_workflow_tool_run(None, record()).unwrap();
    assert_eq!(
        find_blocking_workflow_tool_run(recorded.as_ref(), "call_1", None).unwrap(),
        Some(blocking(record()))
    );
    let mut overlapping = blocking(record());
    overlapping.origin.turn_id = "another-turn".into();
    let overlapping = register_workflow_tool_run(recorded.as_ref(), overlapping.into()).unwrap();
    assert_eq!(
        find_blocking_workflow_tool_run(overlapping.as_ref(), "call_1", None).unwrap(),
        None
    );
    assert_eq!(
        find_blocking_workflow_tool_run(overlapping.as_ref(), "call_1", Some("turn-1")).unwrap(),
        Some(blocking(record()))
    );
}

#[test]
fn rejects_malformed_state() {
    let raw = state(json!({"eve.workflowTool": {"version": 3, "runs": {"not": "an array"}}}));
    assert!(
        get_blocking_workflow_tool_runs(Some(&raw), None)
            .unwrap_err()
            .message()
            .contains("Corrupt workflow tool run registry")
    );
    let legacy = state(json!({"eve.tasks": {}}));
    assert!(
        get_workflow_tool_runs(Some(&legacy))
            .unwrap_err()
            .message()
            .starts_with("Unsupported workflow tool run state")
    );
}

fn background(task_id: &str, turn_id: &str) -> BackgroundWorkflowToolRun {
    BackgroundWorkflowToolRun {
        call_id: format!("call-{task_id}"),
        tool_name: "worker".into(),
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id: turn_id.into(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            run_id: format!("run-{task_id}"),
            hook_token: format!("inbox-{task_id}"),
        },
        task: WorkflowTaskPayload::new(
            task_id,
            TaskMetadata {
                kind: "subagent".into(),
                name: "worker".into(),
                extra: Default::default(),
            },
            TaskAgentDispatchContext::anonymous(),
        ),
        extra: Default::default(),
    }
}

#[test]
fn pending_background_predicate_filters_exact_origin_and_ignores_blocking_runs() {
    let recorded = register_workflow_tool_run(None, record()).unwrap();
    assert!(!has_pending_background_workflow_tool_runs(recorded.as_ref(), None).unwrap());
    let recorded =
        register_workflow_tool_run(recorded.as_ref(), background("old", "old").into()).unwrap();
    assert!(has_pending_background_workflow_tool_runs(recorded.as_ref(), None).unwrap());
    assert!(!has_pending_background_workflow_tool_runs(recorded.as_ref(), Some("fresh")).unwrap());
    assert!(!has_pending_background_workflow_tool_runs(None, None).unwrap());
    for status in ["completed", "failed", "cancelled"] {
        let mut run = background("owned", "fresh");
        run.task.outcome = Some(if status == "cancelled" {
            json!({"status":status})
        } else {
            json!({"status":status,"lastOutput":{"type":if status=="completed" {"result"} else {"error"},"data":"done"}})
        });
        let recorded = register_workflow_tool_run(recorded.as_ref(), run.into()).unwrap();
        assert!(
            !has_pending_background_workflow_tool_runs(recorded.as_ref(), Some("fresh")).unwrap()
        );
    }
}

#[test]
fn a_working_entry_does_not_hide_a_later_corrupt_applicable_outcome() {
    let recorded = register_workflow_tool_run(None, background("working", "turn").into()).unwrap();
    let mut recorded =
        register_workflow_tool_run(recorded.as_ref(), background("corrupt", "turn").into())
            .unwrap()
            .expect("native registered state");
    let corrupt = recorded.get_mut("eve.workflowTool").unwrap()["runs"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|run| run["callId"] == "call-corrupt")
        .unwrap();
    corrupt
        .get_mut("task")
        .expect("native registered task payload")
        .as_object_mut()
        .unwrap()
        .insert("outcome".into(), json!({"status":"completed"}));
    assert!(has_pending_background_workflow_tool_runs(Some(&recorded), Some("turn")).is_err());
    assert!(
        !has_pending_background_workflow_tool_runs(Some(&recorded), Some("unrelated")).unwrap()
    );
    let invalid = state(json!({"eve.workflowTool":{"version":3,"runs":"invalid"}}));
    assert!(has_pending_background_workflow_tool_runs(Some(&invalid), None).is_err());
}

#[test]
fn creator_dynamic_observations_survive_replay_without_entering_public_task_context() {
    let mut opening = background("task_private", "turn-1");
    let observations = json!({"privateObservation":"opening-tenant-observation"});
    opening.task.dispatch_context.dynamic_evaluation_state = Some(observations.clone());
    let stored = register_workflow_tool_run(None, opening.into()).unwrap();
    let mut replay = background("task_private", "turn-1");
    replay.task.dispatch_context.dynamic_evaluation_state =
        Some(json!({"privateObservation":"new-parent-scope"}));
    let stored = register_workflow_tool_run(stored.as_ref(), replay.into()).unwrap();
    let records = get_background_workflow_tool_runs(stored.as_ref()).unwrap();
    assert_eq!(
        records[0].task.dispatch_context.dynamic_evaluation_state,
        Some(observations)
    );
    let public =
        adam_tasks::delivery_context::resolve_initiating_task_context(stored.as_ref(), "turn-1")
            .unwrap()
            .unwrap()
            .context;
    assert!(!public.contains("privateObservation"));
    assert!(!public.contains("opening-tenant-observation"));
    assert!(!public.contains("dynamicEvaluationState"));
}

#[test]
fn joins_a_new_task_to_the_pending_cohort_and_retains_facts_across_replay() {
    let first = register_workflow_tool_run(None, background("task_1", "turn-1").into()).unwrap();
    let second =
        register_workflow_tool_run(first.as_ref(), background("task_2", "turn-2").into()).unwrap();
    let runs = get_background_workflow_tool_runs(second.as_ref()).unwrap();
    assert_eq!(runs[0].task.cohort_id, None);
    assert_eq!(runs[1].task.cohort_id.as_deref(), Some("task_1"));

    let view = TaskView {
        task_id: "task_1".into(),
        metadata: runs[0].task.metadata.clone(),
        usage: None,
        state: TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: json!("done"),
            },
        },
    };
    let settled = record_workflow_task_view(second.as_ref(), &view).unwrap();
    let recorded = find_background_workflow_tool_run(settled.as_ref(), "task_1")
        .unwrap()
        .unwrap();
    assert_eq!(
        read_workflow_task_view(&recorded.task).unwrap(),
        Some(view.clone())
    );

    // A replayed registration keeps the parent-owned outcome and cohort.
    let mut replay = background("task_1", "turn-1");
    replay.address.run_id = "run-task_1-replayed".into();
    let replayed = register_workflow_tool_run(settled.as_ref(), replay.into()).unwrap();
    let recorded = find_background_workflow_tool_run(replayed.as_ref(), "task_1")
        .unwrap()
        .unwrap();
    assert_eq!(recorded.address.run_id, "run-task_1-replayed");
    assert_eq!(
        read_workflow_task_view(&recorded.task).unwrap(),
        Some(view.clone())
    );

    // A late second outcome cannot replace the settled one.
    let mut late = view.clone();
    late.state = TaskViewState::Cancelled;
    assert_eq!(
        record_workflow_task_view(replayed.as_ref(), &late).unwrap(),
        replayed
    );

    // Task identity changes are rejected.
    let mut renamed = background("task_9", "turn-1");
    renamed.call_id = "call-task_1".into();
    assert_eq!(
        register_workflow_tool_run(replayed.as_ref(), renamed.into())
            .unwrap_err()
            .message(),
        "Replayed invocation changed its task identity."
    );
    let mut retooled = background("task_1", "turn-1");
    retooled.tool_name = "other".into();
    assert_eq!(
        register_workflow_tool_run(replayed.as_ref(), retooled.into())
            .unwrap_err()
            .message(),
        "Replayed invocation changed its ownership or tool identity."
    );
}

#[test]
fn rejects_invalid_terminal_views_and_metadata_mismatches() {
    let recorded = register_workflow_tool_run(None, background("task_1", "turn-1").into()).unwrap();
    let working = TaskView {
        task_id: "task_1".into(),
        metadata: TaskMetadata {
            kind: "subagent".into(),
            name: "worker".into(),
            extra: Default::default(),
        },
        usage: None,
        state: TaskViewState::Working,
    };
    assert_eq!(
        record_workflow_task_view(recorded.as_ref(), &working)
            .unwrap_err()
            .message(),
        "Invalid terminal workflow task view."
    );
    let mut mismatched = working.clone();
    mismatched.metadata.name = "other".into();
    mismatched.state = TaskViewState::Cancelled;
    assert_eq!(
        record_workflow_task_view(recorded.as_ref(), &mismatched)
            .unwrap_err()
            .message(),
        "Task view metadata does not match invocation \"task_1\"."
    );
    let mut corrupt = background("task_1", "turn-1");
    corrupt.task.outcome =
        Some(json!({"status": "completed", "lastOutput": {"type": "error", "data": 1}}));
    assert_eq!(
        read_workflow_task_view(&corrupt.task)
            .unwrap_err()
            .message(),
        "Corrupt workflow task result \"task_1\": invalid outcome."
    );
}

#[test]
fn round_trips_runs_through_json_with_additive_fields() {
    let mut run = background("task_1", "turn-1");
    run.extra.insert("note".into(), json!("kept"));
    run.task
        .extra
        .insert("executor".into(), json!({"kind": "local"}));
    let value = serde_json::to_value(WorkflowToolRun::Background(run.clone())).unwrap();
    assert_eq!(value["lifetime"], json!("session"));
    assert_eq!(value["note"], json!("kept"));
    assert_eq!(value["task"]["executor"], json!({"kind": "local"}));
    let back: WorkflowToolRun = serde_json::from_value(value).unwrap();
    assert_eq!(back, WorkflowToolRun::Background(run));
    assert!(serde_json::from_value::<WorkflowToolRun>(json!({"callId": "c", "toolName": "t", "lifetime": "turn", "origin": {"turnId": "x", "stepIndex": -1}, "address": {"runId": "r", "hookToken": "h"}})).is_err());
}

/// eve keeps additive origin/address fields verbatim; a replayed registration keeps the recorded
/// origin and overlays the new address onto the recorded one (`{ ...previous.address, ...entry.address }`).
#[test]
fn keeps_additive_origin_and_address_fields_through_parse_and_replay() {
    let raw = json!({
        "callId": "call_1",
        "toolName": "deploy",
        "lifetime": "turn",
        "origin": { "turnId": "turn-1", "stepIndex": 0, "futureOrigin": true },
        "address": { "runId": "wrun_1", "hookToken": "tok", "futureAddress": { "v": 2 } },
    });
    let run: WorkflowToolRun = serde_json::from_value(raw.clone()).expect("parses");
    assert_eq!(run.origin().extra["futureOrigin"], json!(true));
    assert_eq!(run.address().extra["futureAddress"], json!({ "v": 2 }));
    assert_eq!(serde_json::to_value(&run).unwrap(), raw);

    let state = register_workflow_tool_run(None, run).unwrap().unwrap();
    let replayed: WorkflowToolRun = serde_json::from_value(json!({
        "callId": "call_1",
        "toolName": "deploy",
        "lifetime": "turn",
        "origin": { "turnId": "turn-1", "stepIndex": 3 },
        "address": { "runId": "wrun_2", "hookToken": "tok2" },
    }))
    .unwrap();
    let state = register_workflow_tool_run(Some(&state), replayed)
        .unwrap()
        .unwrap();
    assert_eq!(
        state["eve.workflowTool"]["runs"][0],
        json!({
            "callId": "call_1",
            "toolName": "deploy",
            "lifetime": "turn",
            "origin": { "turnId": "turn-1", "stepIndex": 0, "futureOrigin": true },
            "address": { "runId": "wrun_2", "hookToken": "tok2", "futureAddress": { "v": 2 } },
        })
    );
}

#[test]
fn selects_one_original_blocking_turn_and_refuses_ambiguous_owners() {
    use adam_tasks::workflow_tool_runs::get_unique_blocking_workflow_turn;
    assert_eq!(get_unique_blocking_workflow_turn(None).unwrap(), None);
    let first = register_workflow_tool_run(None, record()).unwrap();
    assert_eq!(
        get_unique_blocking_workflow_turn(first.as_ref())
            .unwrap()
            .as_deref(),
        Some("turn-1")
    );
    let mut another = blocking(record());
    another.call_id = "call_2".into();
    another.address.run_id = "wrun_2".into();
    another.address.hook_token = "eve:workflow-tool-run:second".into();
    let same =
        register_workflow_tool_run(first.as_ref(), WorkflowToolRun::Blocking(another.clone()))
            .unwrap();
    assert_eq!(
        get_unique_blocking_workflow_turn(same.as_ref())
            .unwrap()
            .as_deref(),
        Some("turn-1")
    );
    another.origin.turn_id = "turn-2".into();
    let different =
        register_workflow_tool_run(first.as_ref(), WorkflowToolRun::Blocking(another)).unwrap();
    assert_eq!(
        get_unique_blocking_workflow_turn(different.as_ref()).unwrap(),
        None
    );
}
