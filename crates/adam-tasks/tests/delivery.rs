//! `tasks/delivery-policy.test.ts`, `tasks/delivery-context.test.ts`, `tasks/session-task-cohorts.test.ts`.

use adam_protocol::{
    JsonObject, JsonValue, TaskErrorOutput, TaskMetadata, TaskResultOutput, TaskView, TaskViewState,
};
use adam_tasks::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn metadata() -> TaskMetadata {
    TaskMetadata {
        kind: "report-probe".into(),
        name: "report_probe".into(),
        extra: Default::default(),
    }
}

#[test]
fn resolves_delivery_policies_by_phase() {
    let cases = [
        (
            TaskDeliveryPhase::Initiating,
            true,
            true,
            Some(CONDITIONAL_DELIVERY_INSTRUCTION),
            true,
        ),
        (
            TaskDeliveryPhase::Initiating,
            true,
            false,
            Some(TASK_DELIVERY_INITIATING_INSTRUCTION),
            false,
        ),
        (
            TaskDeliveryPhase::Settled,
            false,
            true,
            Some(TASK_DELIVERY_SETTLED_INSTRUCTION),
            false,
        ),
    ];
    for (phase, is_first_turn, has_schedule_provenance, instruction, allows_empty_delivery) in cases
    {
        assert_eq!(
            resolve_delivery_policy(ResolveDeliveryPolicyInput {
                task_delivery_policy: Some(TaskDeliveryPolicy::Cohort),
                has_schedule_provenance,
                has_output_schema: false,
                is_child: false,
                is_first_turn,
                task_delivery_phase: Some(phase),
            }),
            DeliveryPolicy {
                allows_empty_delivery,
                instruction
            }
        );
    }
}

/// "allows auto to withhold a %s report" (`pending`, `settled`).
#[test]
fn allows_auto_to_withhold_a_pending_or_settled_report() {
    for phase in [TaskDeliveryPhase::Pending, TaskDeliveryPhase::Settled] {
        assert_eq!(
            resolve_delivery_policy(ResolveDeliveryPolicyInput {
                task_delivery_policy: Some(TaskDeliveryPolicy::Auto),
                task_delivery_phase: Some(phase),
                has_schedule_provenance: false,
                has_output_schema: false,
                is_child: false,
                is_first_turn: false,
            }),
            DeliveryPolicy {
                allows_empty_delivery: true,
                instruction: Some(TASK_DELIVERY_AUTO_INSTRUCTION),
            },
            "{phase:?}"
        );
    }
}

#[test]
fn allows_an_empty_pending_wake_without_instructing_the_model_to_stay_silent() {
    assert_eq!(
        resolve_delivery_policy(ResolveDeliveryPolicyInput {
            task_delivery_policy: Some(TaskDeliveryPolicy::Cohort),
            has_schedule_provenance: false,
            has_output_schema: false,
            is_child: false,
            is_first_turn: false,
            task_delivery_phase: Some(TaskDeliveryPhase::Pending),
        }),
        DeliveryPolicy {
            allows_empty_delivery: true,
            instruction: None
        }
    );
}

#[test]
fn keeps_structured_output_and_child_sessions_mandatory() {
    for (has_output_schema, is_child) in [(true, false), (false, true)] {
        assert_eq!(
            resolve_delivery_policy(ResolveDeliveryPolicyInput {
                task_delivery_policy: Some(TaskDeliveryPolicy::Cohort),
                has_schedule_provenance: true,
                has_output_schema,
                is_child,
                is_first_turn: true,
                task_delivery_phase: Some(TaskDeliveryPhase::Initiating),
            }),
            DeliveryPolicy {
                allows_empty_delivery: false,
                instruction: None
            }
        );
    }
}

#[test]
fn acknowledges_background_work_launched_on_a_later_turn() {
    assert_eq!(
        resolve_delivery_policy(ResolveDeliveryPolicyInput {
            task_delivery_policy: Some(TaskDeliveryPolicy::Cohort),
            has_output_schema: false,
            has_schedule_provenance: true,
            is_child: false,
            is_first_turn: false,
            task_delivery_phase: Some(TaskDeliveryPhase::Initiating),
        }),
        DeliveryPolicy {
            allows_empty_delivery: false,
            instruction: Some(TASK_DELIVERY_INITIATING_INSTRUCTION)
        }
    );
}

#[test]
fn initiating_instruction_requires_one_launch_acknowledgement() {
    let text = TASK_DELIVERY_INITIATING_INSTRUCTION;
    assert!(text.contains(TASK_DELIVERY_CONTEXT_LABEL));
    assert!(text.contains("runtime-authored"));
    assert!(text.contains("continue independently after this turn"));
    assert!(text.contains("including starting any remaining background work"));
    assert!(text.contains("When no further tool calls are needed in this turn"));
    assert!(text.contains("one brief user-facing acknowledgement"));
    assert!(!text.contains(EMPTY_DELIVERY_SENTINEL));
}

#[test]
fn settled_instruction_unconditionally_forbids_the_sentinel_and_requires_one_combined_response() {
    let text = TASK_DELIVERY_SETTLED_INSTRUCTION;
    assert!(text.contains(TASK_DELIVERY_CONTEXT_LABEL));
    assert!(text.contains("runtime-authored"));
    assert!(text.contains("terminal output"));
    assert!(text.contains(&format!("Do not reply with {EMPTY_DELIVERY_SENTINEL}")));
    assert!(text.contains("one user-facing response"));
    assert!(!text.contains("When no task"));
}

#[test]
fn recognizes_task_owned_deliveries_independently_of_their_payload() {
    let delivery = get_background_task_delivery(&json!({
        "kind": "deliver",
        "payloads": [{"message": "Background task task_1 completed."}],
        "taskDeliveryId": "task_1:ready:completed"
    }))
    .unwrap();
    assert_eq!(delivery.1, "task_1:ready:completed");
    assert_eq!(
        delivery.0.task_delivery_id.as_deref(),
        Some("task_1:ready:completed")
    );
    assert!(
        get_background_task_delivery(
            &json!({"kind": "deliver", "payloads": [{"message": "Hello."}]})
        )
        .is_none()
    );
}

fn task_entry(
    task_id: &str,
    created_by_turn_id: &str,
    outcome: Option<&TaskView>,
) -> BackgroundWorkflowToolRun {
    let mut task =
        WorkflowTaskPayload::new(task_id, metadata(), TaskAgentDispatchContext::anonymous());
    task.outcome = outcome.map(|view| {
        let mut value = serde_json::to_value(view).unwrap();
        let object = value.as_object_mut().unwrap();
        object.remove("taskId");
        object.remove("metadata");
        value
    });
    BackgroundWorkflowToolRun {
        call_id: task_id.into(),
        tool_name: metadata().name,
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id: created_by_turn_id.into(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            run_id: format!("run-{task_id}"),
            hook_token: format!("inbox-{task_id}"),
        },
        task,
        extra: Default::default(),
    }
}

fn with_cohort(mut entry: BackgroundWorkflowToolRun, cohort_id: &str) -> BackgroundWorkflowToolRun {
    entry.task.cohort_id = Some(cohort_id.into());
    entry
}

fn task_state(tasks: Vec<BackgroundWorkflowToolRun>) -> JsonObject {
    let runs: Vec<JsonValue> = tasks
        .into_iter()
        .map(|entry| serde_json::to_value(WorkflowToolRun::Background(entry)).unwrap())
        .collect();
    let mut state = JsonObject::new();
    state.insert(
        "eve.workflowTool".into(),
        json!({"version": 3, "runs": runs}),
    );
    state
}

fn completed(task_id: &str, data: JsonValue) -> TaskView {
    TaskView {
        task_id: task_id.into(),
        metadata: metadata(),
        usage: None,
        state: TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data,
            },
        },
    }
}

#[test]
fn projects_the_active_turns_accepted_background_tasks_as_initiating() {
    let state = task_state(vec![
        task_entry("task_1", "turn_1", None),
        with_cohort(task_entry("task_2", "turn_2", None), "task_1"),
    ]);
    assert_eq!(
        resolve_initiating_task_context(Some(&state), "turn_1").unwrap(),
        Some(InitiatingTaskContext {
            context: "[Task state]\n{\"tasks\":[{\"name\":\"report_probe\",\"status\":\"pending\",\"taskId\":\"task_1\"}]}".into(),
        })
    );
}

#[test]
fn recognizes_an_indexed_invocation_without_an_executor_binding() {
    let state = task_state(vec![task_entry("task_1", "turn_1", None)]);
    assert!(
        resolve_initiating_task_context(Some(&state), "turn_1")
            .unwrap()
            .is_some()
    );
    assert!(
        resolve_initiating_task_context(Some(&state), "turn_9")
            .unwrap()
            .is_none()
    );
}

/// "auto retains earlier outputs and pending siblings for a later combined report". eve's second
/// call passes a batch of ids and reads the first; adam's resolver takes that first id directly.
#[test]
fn auto_retains_earlier_outputs_and_pending_siblings_for_a_later_combined_report() {
    let first = TaskView {
        state: TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: json!("first"),
            },
        },
        ..completed("task_1", json!(null))
    };
    let second = TaskView {
        task_id: "task_2".into(),
        state: TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: json!("second"),
            },
        },
        ..first.clone()
    };
    let state = task_state(vec![
        task_entry("task_1", "turn_1", Some(&first)),
        with_cohort(task_entry("task_2", "turn_2", Some(&second)), "task_1"),
        with_cohort(task_entry("task_3", "turn_3", None), "task_1"),
    ]);
    let result = resolve_task_delivery_context(
        Some(&state),
        "task_2:ready:completed",
        TaskDeliveryPolicy::Auto,
    )
    .unwrap()
    .unwrap();
    assert_eq!(result.phase, CohortPhase::Pending);
    assert_eq!(result.root_turn_id, "turn_2");
    let payload: JsonValue =
        serde_json::from_str(&result.context[TASK_DELIVERY_CONTEXT_LABEL.len()..]).unwrap();
    assert_eq!(
        payload,
        json!({"tasks": [
            {"name": "report_probe", "output": {"type": "result", "data": "first"}, "status": "completed", "taskId": "task_1"},
            {"name": "report_probe", "output": {"type": "result", "data": "second"}, "status": "completed", "taskId": "task_2"},
            {"name": "report_probe", "status": "pending", "taskId": "task_3"}
        ]})
    );
    assert_eq!(
        resolve_task_delivery_context(
            Some(&state),
            "task_2:ready:completed",
            TaskDeliveryPolicy::Auto
        )
        .unwrap(),
        Some(result)
    );
}

/// "auto keeps an advisory wake pending until the delivered task is terminal".
#[test]
fn auto_keeps_an_advisory_wake_pending_until_the_delivered_task_is_terminal() {
    let state = task_state(vec![task_entry("task_1", "turn_1", None)]);
    let result =
        resolve_task_delivery_context(Some(&state), "task_1:message:1", TaskDeliveryPolicy::Auto)
            .unwrap()
            .unwrap();
    assert_eq!(result.phase, CohortPhase::Pending);
}

#[test]
fn includes_completed_siblings_while_a_cross_turn_cohort_is_pending() {
    let first = completed("task_1", json!({"result": "first"}));
    let state = task_state(vec![
        task_entry("task_1", "turn_1", Some(&first)),
        with_cohort(task_entry("task_2", "turn_2", None), "task_1"),
        task_entry("task_3", "turn_1", None),
    ]);
    assert_eq!(
        resolve_task_delivery_context(Some(&state), "task_1:ready:completed", TaskDeliveryPolicy::Cohort).unwrap(),
        Some(TaskDeliveryContext {
            context: "[Task state]\n{\"tasks\":[{\"name\":\"report_probe\",\"status\":\"completed\",\"taskId\":\"task_1\"},{\"name\":\"report_probe\",\"status\":\"pending\",\"taskId\":\"task_2\"}]}".into(),
            phase: CohortPhase::Pending,
            root_turn_id: "turn_1".into(),
        })
    );
}

#[test]
fn includes_every_output_once_the_parent_has_received_the_whole_terminal_cohort() {
    let first = completed("task_1", json!({"result": "first"}));
    let second = completed("task_2", json!({"result": "second"}));
    let state = task_state(vec![
        task_entry("task_1", "turn_1", Some(&first)),
        with_cohort(task_entry("task_2", "turn_2", Some(&second)), "task_1"),
    ]);
    assert_eq!(
        resolve_task_delivery_context(Some(&state), "task_2:ready:completed", TaskDeliveryPolicy::Cohort).unwrap(),
        Some(TaskDeliveryContext {
            context: "[Task state]\n{\"tasks\":[{\"name\":\"report_probe\",\"output\":{\"type\":\"result\",\"data\":{\"result\":\"first\"}},\"status\":\"completed\",\"taskId\":\"task_1\"},{\"name\":\"report_probe\",\"output\":{\"type\":\"result\",\"data\":{\"result\":\"second\"}},\"status\":\"completed\",\"taskId\":\"task_2\"}]}".into(),
            phase: CohortPhase::Settled,
            root_turn_id: "turn_2".into(),
        })
    );
}

#[test]
fn includes_failure_and_cancellation_in_the_terminal_cohort_but_not_an_earlier_settled_report() {
    let failed = TaskView {
        task_id: "task_failed".into(),
        metadata: metadata(),
        usage: None,
        state: TaskViewState::Failed {
            last_output: TaskErrorOutput {
                output_type: Default::default(),
                data: json!("Worker failed"),
            },
        },
    };
    let cancelled = TaskView {
        task_id: "task_cancelled".into(),
        metadata: metadata(),
        usage: None,
        state: TaskViewState::Cancelled,
    };
    let previous = completed("task_previous", json!("Already reported"));
    let state = task_state(vec![
        task_entry("task_previous", "turn_1", Some(&previous)),
        task_entry("task_failed", "turn_1", Some(&failed)),
        with_cohort(
            task_entry("task_cancelled", "turn_2", Some(&cancelled)),
            "task_failed",
        ),
    ]);
    let result = resolve_task_delivery_context(
        Some(&state),
        "task_cancelled:ready:cancelled",
        TaskDeliveryPolicy::Cohort,
    )
    .unwrap()
    .unwrap();
    assert_eq!(result.phase, CohortPhase::Settled);
    assert_eq!(result.root_turn_id, "turn_2");
    let payload: JsonValue =
        serde_json::from_str(&result.context[format!("{TASK_DELIVERY_CONTEXT_LABEL}\n").len()..])
            .unwrap();
    assert_eq!(
        payload,
        json!({"tasks": [
            {"name": "report_probe", "output": {"type": "error", "data": "Worker failed"}, "status": "failed", "taskId": "task_failed"},
            {"name": "report_probe", "status": "cancelled", "taskId": "task_cancelled"}
        ]})
    );
    assert!(!result.context.contains("Already reported"));
    assert!(!result.context.contains("inbox-"));
    assert!(!result.context.contains("cohortId"));
    assert!(!result.context.contains("createdByTurnId"));
}

#[test]
fn returns_no_context_when_the_delivery_is_not_owned_by_the_session_task_index() {
    let state = task_state(vec![task_entry("task_1", "turn_1", None)]);
    assert_eq!(
        resolve_task_delivery_context(
            Some(&state),
            "task_unknown:ready:completed",
            TaskDeliveryPolicy::Cohort,
        )
        .unwrap(),
        None
    );
}

#[test]
fn cohort_lookup_projects_the_same_identities_as_the_full_task_index() {
    let runs: Vec<JsonValue> = ["turn-1", "turn-2", "turn-2"]
        .iter()
        .enumerate()
        .map(|(index, turn)| {
            let mut task = json!({
                "taskId": format!("task_{index}"),
                "dispatchContext": {"auth": {"current": null, "initiator": null}},
                "metadata": {"kind": "subagent", "name": "worker"}
            });
            if index == 1 {
                task["cohortId"] = json!("task_0");
            }
            json!({
                "callId": format!("task_{index}"),
                "toolName": "worker",
                "lifetime": "session",
                "origin": {"turnId": turn, "stepIndex": 0},
                "address": {"runId": format!("run-{index}"), "hookToken": format!("inbox-{index}")},
                "task": task
            })
        })
        .collect();
    let mut state = JsonObject::new();
    state.insert(
        "eve.workflowTool".into(),
        json!({"version": 3, "runs": runs}),
    );
    let expected: Vec<(String, String)> = get_background_workflow_tool_runs(Some(&state))
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry.task.task_id.clone(),
                get_task_cohort_id(&entry.task).to_string(),
            )
        })
        .collect();
    assert_eq!(get_session_task_cohorts(Some(&state)).unwrap(), expected);
    assert_eq!(
        expected,
        vec![
            ("task_0".to_string(), "task_0".to_string()),
            ("task_1".to_string(), "task_0".to_string()),
            ("task_2".to_string(), "task_2".to_string())
        ]
    );
}

#[test]
fn returns_no_cohorts_when_the_task_index_is_absent() {
    assert!(get_session_task_cohorts(None).unwrap().is_empty());
    assert!(
        get_session_task_cohorts(Some(&JsonObject::new()))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn rejects_invalid_registry_state() {
    for raw in [
        json!(null),
        json!({"version": 99, "runs": []}),
        json!({"version": 1, "runs": null}),
        json!({"version": 1, "runs": [null]}),
    ] {
        let mut state = JsonObject::new();
        state.insert("eve.workflowTool".into(), raw);
        let error = get_session_task_cohorts(Some(&state)).unwrap_err();
        assert!(
            error
                .message()
                .contains("Corrupt workflow tool run registry"),
            "{error}"
        );
    }
}

#[test]
fn marks_task_produced_input_before_delivery_results_are_coalesced() {
    use adam_protocol::{StepInput, UserContent, UserMessageKind};

    let marked = mark_background_task_step_input(StepInput {
        message: Some(UserContent::text("Task completed.")),
        ..Default::default()
    });
    assert_eq!(
        marked.framework_message_kind,
        Some(UserMessageKind::ExecutionBackgroundTask)
    );
    assert_eq!(marked.message, Some(UserContent::text("Task completed.")));

    let context_only = StepInput {
        context: Some(vec!["Task state".into()]),
        ..Default::default()
    };
    assert_eq!(
        mark_background_task_step_input(context_only.clone()),
        context_only
    );
}

#[test]
fn clear_discards_unread_delivery_without_erasing_task_truth_or_fresh_cohort_work() {
    use adam_tasks::workflow_tool_runs::{discard_task_results_for_clear, task_results_discarded};
    let view = completed("old", json!("old secret result"));
    let mut old = with_cohort(task_entry("old", "turn_0", Some(&view)), "shared");
    old.task
        .extra
        .insert("futureTaskField".into(), json!({"retain":true}));
    let before = task_state(vec![old.clone()]);
    let cleared = discard_task_results_for_clear(Some(&before))
        .unwrap()
        .unwrap();
    assert_eq!(
        discard_task_results_for_clear(Some(&cleared)).unwrap(),
        Some(cleared.clone())
    );
    let mut retained = get_background_workflow_tool_runs(Some(&cleared))
        .unwrap()
        .remove(0);
    assert!(task_results_discarded(&retained.task).unwrap());
    retained.task.extra.remove("resultDiscardedByClear");
    assert_eq!(
        retained, old,
        "task status, output, requester and unknown data remain truthful"
    );
    let reopened: JsonObject =
        serde_json::from_slice(&serde_json::to_vec(&cleared).unwrap()).unwrap();
    assert!(
        resolve_task_delivery_context(
            Some(&reopened),
            "old:ready:completed",
            TaskDeliveryPolicy::Auto
        )
        .unwrap()
        .is_none()
    );
    let fresh = with_cohort(task_entry("fresh", "turn_1", None), "shared");
    let state = register_workflow_tool_run(Some(&reopened), fresh.into())
        .unwrap()
        .unwrap();
    let context = resolve_task_delivery_context(
        Some(&state),
        "fresh:ready:working",
        TaskDeliveryPolicy::Auto,
    )
    .unwrap()
    .unwrap();
    assert!(context.context.contains("fresh"));
    assert!(!context.context.contains("old secret result"));
    assert!(!context.context.contains("\"taskId\":\"old\""));
}

#[test]
fn a_malformed_clear_marker_refuses_projection_instead_of_releasing_old_outputs() {
    let mut entry = task_entry("old", "turn_0", None);
    entry
        .task
        .extra
        .insert("resultDiscardedByClear".into(), json!("true"));
    let state = task_state(vec![entry]);
    assert!(
        resolve_task_delivery_context(Some(&state), "old:ready:working", TaskDeliveryPolicy::Auto)
            .is_err()
    );
    assert!(adam_tasks::workflow_tool_runs::discard_task_results_for_clear(Some(&state)).is_err());
}
