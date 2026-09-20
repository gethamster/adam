//! `tasks/notification.ts`.

use adam_protocol::{JsonValue, TaskView, TaskViewState};

pub fn format_task_notification(view: &TaskView) -> String {
    let subject = format!("Background task {} ({})", view.task_id, view.metadata.name);
    match &view.state {
        TaskViewState::InputRequired { .. } => format!("{subject} needs input."),
        TaskViewState::Completed { last_output } => {
            format!(
                "{subject} is completed.\n\nResult:\n{}",
                format_task_output(&last_output.data)
            )
        }
        TaskViewState::Failed { last_output } => {
            format!(
                "{subject} failed.\n\nError:\n{}",
                format_task_output(&last_output.data)
            )
        }
        TaskViewState::Working | TaskViewState::Cancelled => format!("{subject} is cancelled."),
    }
}

pub fn format_task_output(output: &JsonValue) -> String {
    match output {
        JsonValue::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| "null".to_string()),
    }
}
