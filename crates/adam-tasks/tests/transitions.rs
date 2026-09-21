//! `tasks/transitions.test.ts` and `tasks/types.test.ts`.

use adam_protocol::{
    JsonValue, TaskCommand, TaskMetadata, TaskStatus, TaskView, TaskViewState,
    WorkflowToolExecution, WorkflowToolRunOutcome, WorkflowToolRunOutcomeMessage,
    WorkflowToolRunRef, read_task_input_request_id, read_task_usage, same_task_metadata,
};
use adam_tasks::{TaskTransitionResult, apply_task_transition};
use serde_json::json;

fn metadata(kind: &str, name: &str, extra: JsonValue) -> TaskMetadata {
    TaskMetadata {
        kind: kind.into(),
        name: name.into(),
        extra: extra.as_object().cloned().unwrap_or_default(),
    }
}

fn view(state: TaskViewState) -> TaskView {
    TaskView {
        task_id: "task-1".into(),
        metadata: metadata("tool", "export", json!({})),
        usage: None,
        state,
    }
}

fn outcome(output: JsonValue) -> WorkflowToolRunOutcomeMessage {
    WorkflowToolRunOutcomeMessage {
        from: WorkflowToolRunRef {
            call_id: "call".into(),
            execution: WorkflowToolExecution::Background,
            input: Default::default(),
            run_id: "run".into(),
            sequence: 0,
            step_index: 0,
            tool_name: "export".into(),
            turn_id: "turn".into(),
            task_id: None,
        },
        result: WorkflowToolRunOutcome::Completed { output },
    }
}

#[test]
fn moves_through_input_answer_and_completion() {
    let blocked = apply_task_transition(
        view(TaskViewState::Working),
        TaskCommand::RequireInput {
            input_requests: vec![json!({"prompt": "Continue?", "requestId": "req-1"})],
        },
    );
    assert_eq!(blocked.action(), "accepted");
    assert_eq!(blocked.view().status(), TaskStatus::InputRequired);
    let resumed = apply_task_transition(
        blocked.into_view(),
        TaskCommand::Answered {
            request_ids: vec!["req-1".into()],
        },
    );
    assert_eq!(resumed.action(), "accepted");
    assert_eq!(resumed.view().status(), TaskStatus::Working);
    let completed = apply_task_transition(resumed.into_view(), outcome(json!({"answer": 42})));
    assert_eq!(completed.action(), "accepted");
    assert_eq!(
        serde_json::to_value(completed.view()).unwrap()["lastOutput"],
        json!({"type": "result", "data": {"answer": 42}})
    );
    assert_eq!(completed.view().status(), TaskStatus::Completed);
}

#[test]
fn rejects_malformed_input_batches() {
    for input_requests in [
        vec![],
        vec![json!({"prompt": "missing id"})],
        vec![json!({"requestId": "same"}), json!({"requestId": "same"})],
    ] {
        let result = apply_task_transition(
            view(TaskViewState::Working),
            TaskCommand::RequireInput { input_requests },
        );
        assert_eq!(result.action(), "rejected");
    }
}

#[test]
fn keeps_terminal_states_final_and_cancellation_idempotent() {
    let cancelled = apply_task_transition(
        view(TaskViewState::Working),
        TaskCommand::Cancel { usage: None },
    );
    assert_eq!(cancelled.action(), "accepted");
    assert_eq!(cancelled.view().status(), TaskStatus::Cancelled);
    let cancelled = cancelled.into_view();
    assert_eq!(
        apply_task_transition(cancelled.clone(), TaskCommand::Cancel { usage: None }).action(),
        "noop"
    );
    let late = apply_task_transition(cancelled, outcome(json!("late")));
    match late {
        TaskTransitionResult::Rejected { reason, .. } => assert_eq!(
            reason,
            "Task \"task-1\" is already cancelled; \"outcome\" cannot change a terminal task."
        ),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn partial_answers_keep_the_remaining_requests() {
    let blocked = view(TaskViewState::InputRequired {
        input_requests: vec![json!({"requestId": "a"}), json!({"requestId": "b"})],
    });
    let partial = apply_task_transition(
        blocked.clone(),
        TaskCommand::Answered {
            request_ids: vec!["a".into()],
        },
    );
    assert_eq!(partial.action(), "accepted");
    assert_eq!(
        partial.view().state,
        TaskViewState::InputRequired {
            input_requests: vec![json!({"requestId": "b"})]
        }
    );
    assert_eq!(
        apply_task_transition(
            blocked,
            TaskCommand::Answered {
                request_ids: vec!["zzz".into()]
            }
        )
        .action(),
        "noop"
    );
}

#[test]
fn compares_only_generic_metadata_identity() {
    assert!(same_task_metadata(
        &metadata("tool", "export", json!({})),
        &metadata("tool", "export", json!({}))
    ));
    assert!(!same_task_metadata(
        &metadata("tool", "export", json!({})),
        &metadata("tool", "import", json!({}))
    ));
    assert!(!same_task_metadata(
        &metadata(
            "subagent",
            "research",
            json!({"agentId": "ag_1", "mode": "remote"})
        ),
        &metadata(
            "subagent",
            "research",
            json!({"agentId": "ag_2", "mode": "remote"})
        ),
    ));
}

#[test]
fn reads_opaque_input_request_ids() {
    assert_eq!(
        read_task_input_request_id(&json!({"prompt": "Continue?", "requestId": "req-1"})),
        Some("req-1")
    );
    assert_eq!(
        read_task_input_request_id(&json!({"prompt": "Continue?"})),
        None
    );
}

#[test]
fn accepts_complete_non_negative_usage_and_drops_malformed_usage() {
    let usage = json!({"cacheReadTokens": 1, "cacheWriteTokens": 2, "costUsd": 0.25, "inputTokens": 3, "outputTokens": 4});
    let parsed = read_task_usage(&usage).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), usage);
    let mut negative = usage.clone();
    negative["inputTokens"] = json!(-1);
    assert!(read_task_usage(&negative).is_none());
    assert!(read_task_usage(&json!({"inputTokens": 1})).is_none());
}
