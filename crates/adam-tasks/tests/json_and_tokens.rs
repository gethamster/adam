//! `tasks/json.test.ts`, `tasks/task-inbox-token.test.ts`, `tasks/notification.ts`.

use adam_protocol::{TaskMetadata, TaskResultOutput, TaskUsage, TaskView, TaskViewState};
use adam_tasks::{
    format_task_notification, read_task_id_from_inbox_token, task_view_to_json, task_views_to_json,
};
use serde_json::json;

#[test]
fn projects_only_the_model_visible_task_fields() {
    let view = TaskView {
        task_id: "task-1".into(),
        metadata: TaskMetadata {
            kind: "subagent".into(),
            name: "researcher".into(),
            extra: json!({"agentId": "agent-1", "mode": "remote", "private": true})
                .as_object()
                .cloned()
                .unwrap(),
        },
        usage: Some(TaskUsage {
            cache_read_tokens: 1,
            cache_write_tokens: 2,
            input_tokens: 3,
            output_tokens: 4,
            cost_usd: None,
        }),
        state: TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: json!({"answer": 42}),
            },
        },
    };
    let projected = task_view_to_json(&view).unwrap();
    assert_eq!(
        projected,
        json!({
            "metadata": {"agentId": "agent-1", "kind": "subagent", "mode": "remote", "name": "researcher"},
            "taskId": "task-1",
            "lastOutput": {"data": {"answer": 42}, "type": "result"},
            "status": "completed"
        })
    );
    assert_eq!(
        serde_json::to_string(&projected).unwrap(),
        "{\"metadata\":{\"agentId\":\"agent-1\",\"kind\":\"subagent\",\"mode\":\"remote\",\"name\":\"researcher\"},\"taskId\":\"task-1\",\"lastOutput\":{\"data\":{\"answer\":42},\"type\":\"result\"},\"status\":\"completed\"}"
    );
    assert_eq!(
        task_views_to_json(std::slice::from_ref(&view)).unwrap(),
        json!({"tasks": [projected]})
    );
    let mut invalid = view;
    invalid.metadata.extra.insert("mode".into(), json!("other"));
    assert!(task_view_to_json(&invalid).is_err());
}

#[test]
fn reads_an_ordinary_task_token_and_rejects_executor_suffixes() {
    let token = format!("task:task_abc:{}", "a".repeat(32));
    assert_eq!(read_task_id_from_inbox_token(&token), Some("task_abc"));
    assert_eq!(
        read_task_id_from_inbox_token(&format!("{token}:executor:{}", "b".repeat(16))),
        None
    );
    assert_eq!(
        read_task_id_from_inbox_token(&format!("{token}:other:{}", "b".repeat(16))),
        None
    );
    assert_eq!(
        read_task_id_from_inbox_token("task:task_:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        None
    );
    assert_eq!(read_task_id_from_inbox_token("task:task_abc:ZZZZ"), None);
}

#[test]
fn formats_notifications_per_status() {
    let view = |state| TaskView {
        task_id: "task_1".into(),
        metadata: TaskMetadata {
            kind: "tool".into(),
            name: "export".into(),
            extra: Default::default(),
        },
        usage: None,
        state,
    };
    assert_eq!(
        format_task_notification(&view(TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: json!({"ok": true})
            }
        })),
        "Background task task_1 (export) is completed.\n\nResult:\n{\"ok\":true}"
    );
    assert_eq!(
        format_task_notification(&view(TaskViewState::InputRequired {
            input_requests: vec![]
        })),
        "Background task task_1 (export) needs input."
    );
    assert_eq!(
        format_task_notification(&view(TaskViewState::Cancelled)),
        "Background task task_1 (export) is cancelled."
    );
}
