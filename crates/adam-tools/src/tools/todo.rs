//! The `todo` tool (`tools/provided/todo.ts`, `execution/tools/todo.ts`).

use std::sync::Arc;

use adam_context::{context_key, ensure_context, get_context, set_context};
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_protocol::{ModelMessage, UserMessageKind};
use serde::{Deserialize, Serialize};

use crate::schema::{
    array, described, integer_min, optional, required, schema_object, strict_object, string,
    string_enum,
};
use crate::{parse_input, to_output};

/// Label prepended to the preserved task list after compaction (`compaction-prompt.ts`).
pub const TODO_COMPACTION_PRESERVATION_LABEL: &str =
    "[Your task list was preserved across context compaction]";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TodoPriority {
    High,
    Medium,
    Low,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TodoStatus {
    Pending,
    InProgress,
    Completed,
    Cancelled,
}

/// Single item in the todo list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TodoItem {
    pub content: String,
    pub priority: TodoPriority,
    pub status: TodoStatus,
}

/// Durable state for the framework todo tool.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TodoState {
    pub items: Vec<TodoItem>,
}

context_key!(pub static TODO_STATE_KEY: TodoState = "eve.todo");

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TodoToolInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub todos: Option<Vec<TodoItem>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TodoCounts {
    pub cancelled: u64,
    pub completed: u64,
    pub in_progress: u64,
    pub pending: u64,
    pub total: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TodoToolOutput {
    pub counts: TodoCounts,
    pub todos: Vec<TodoItem>,
}

fn todo_item_schema() -> adam_protocol::JsonValue {
    strict_object(&[
        required(
            "content",
            described(string(), "Brief description of the task."),
        ),
        required(
            "priority",
            described(
                string_enum(&["high", "medium", "low"]),
                "Priority level of the task.",
            ),
        ),
        required(
            "status",
            described(
                string_enum(&["pending", "in_progress", "completed", "cancelled"]),
                "Current status of the task.",
            ),
        ),
    ])
}

pub fn todo_input_schema() -> adam_protocol::JsonObject {
    schema_object(strict_object(&[optional(
        "todos",
        described(
            array(todo_item_schema()),
            "The updated todo list. Omit to read the current list without modifying it.",
        ),
    )]))
}

pub fn todo_output_schema() -> adam_protocol::JsonObject {
    let count = integer_min(0);
    schema_object(strict_object(&[
        required(
            "counts",
            strict_object(&[
                required("cancelled", count.clone()),
                required("completed", count.clone()),
                required("in_progress", count.clone()),
                required("pending", count.clone()),
                required("total", count),
            ]),
        ),
        required("todos", array(todo_item_schema())),
    ]))
}

pub const TODO_DESCRIPTION: &str = "Use this tool to create and manage a structured task list for the current session.\nThis helps you track progress, organize complex tasks, and demonstrate thoroughness.\n\nWhen to use:\n- Complex multistep tasks requiring 3 or more distinct steps\n- When the user provides multiple tasks or a numbered list\n- After receiving new instructions, to capture requirements\n- After completing a task, to mark it complete and add follow-ups\n\nWhen NOT to use:\n- Single, straightforward tasks that need no tracking\n- Purely conversational or informational requests\n\nUsage:\n- Call with `todos` to replace the entire list (full replacement write)\n- Call without `todos` to read the current list\n- Both return the full current list with status counts\n- Mark tasks in_progress when you start, completed when done\n- Only have ONE task in_progress at a time";

fn format_todo_result(state: &TodoState) -> TodoToolOutput {
    let mut counts = TodoCounts {
        total: state.items.len() as u64,
        ..Default::default()
    };
    for item in &state.items {
        match item.status {
            TodoStatus::Cancelled => counts.cancelled += 1,
            TodoStatus::Completed => counts.completed += 1,
            TodoStatus::InProgress => counts.in_progress += 1,
            TodoStatus::Pending => counts.pending += 1,
        }
    }
    TodoToolOutput {
        counts,
        todos: state.items.clone(),
    }
}

/// Executes the framework todo tool: omit `todos` to read, provide it to replace the list.
pub fn execute_todo_tool(input: &TodoToolInput) -> Result<TodoToolOutput, ToolError> {
    if let Some(todos) = &input.todos {
        let state = TodoState {
            items: todos.clone(),
        };
        set_context(&TODO_STATE_KEY, state.clone())
            .map_err(|error| ToolError::message(error.to_string()))?;
        return Ok(format_todo_result(&state));
    }
    let current = ensure_context(&TODO_STATE_KEY, TodoState::default)
        .map_err(|error| ToolError::message(error.to_string()))?;
    Ok(format_todo_result(&current))
}

fn format_todo_summary(state: &TodoState) -> Option<String> {
    if state.items.is_empty() {
        return None;
    }
    let lines: Vec<String> = state
        .items
        .iter()
        .map(|item| {
            let check = match item.status {
                TodoStatus::Completed => "x",
                TodoStatus::Cancelled => "-",
                _ => " ",
            };
            let priority = match item.priority {
                TodoPriority::High => "high",
                TodoPriority::Medium => "medium",
                TodoPriority::Low => "low",
            };
            format!("- [{check}] [{priority}] {}", item.content)
        })
        .collect();
    Some(format!(
        "{TODO_COMPACTION_PRESERVATION_LABEL}\n{}",
        lines.join("\n")
    ))
}

/// The message that re-injects the current todo list after compaction, or `None` when there is
/// no pending or in-progress work to preserve.
pub fn get_todo_compaction_message() -> Option<ModelMessage> {
    let state = get_context(&TODO_STATE_KEY).ok().flatten()?;
    if !state
        .items
        .iter()
        .any(|item| matches!(item.status, TodoStatus::Pending | TodoStatus::InProgress))
    {
        return None;
    }
    let summary = format_todo_summary(&state)?;
    Some(ModelMessage::framework_user(
        UserMessageKind::ContextState,
        summary,
    ))
}

/// The framework `todo` tool definition.
pub fn todo() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        TODO_DESCRIPTION,
        todo_input_schema(),
        Arc::new(|input, _ctx| {
            Box::pin(async move {
                let input: TodoToolInput = if input.is_null() {
                    TodoToolInput::default()
                } else {
                    parse_input(input)?
                };
                let result = execute_todo_tool(&input)?;
                Ok(ToolOutcome::Value(to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(todo_output_schema());
    definition
}
