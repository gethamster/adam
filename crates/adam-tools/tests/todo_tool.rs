//! Port of eve's `execution/tools/todo.test.ts`: `execute_todo_tool` reads and replaces the
//! durable list, and `get_todo_compaction_message` re-injects only active work.

use adam_context::{ContextContainer, ContextReaderExt, share, with_context};
use adam_protocol::ModelMessage;
use adam_tools::tools::todo::{
    TODO_STATE_KEY, TodoItem, TodoPriority, TodoState, TodoStatus, TodoToolInput, TodoToolOutput,
    execute_todo_tool, get_todo_compaction_message,
};
use serde_json::json;

fn item(content: &str, priority: TodoPriority, status: TodoStatus) -> TodoItem {
    TodoItem {
        content: content.into(),
        priority,
        status,
    }
}

fn sample_todos() -> Vec<TodoItem> {
    vec![
        item("Fix the bug", TodoPriority::High, TodoStatus::InProgress),
        item("Write tests", TodoPriority::Medium, TodoStatus::Pending),
        item("Update docs", TodoPriority::Low, TodoStatus::Completed),
    ]
}

/// eve's `runInContext`: seeds the todo state, runs the tool, returns the context and result.
fn run_in_context(input: TodoToolInput, state: Option<TodoState>) -> (TodoState, TodoToolOutput) {
    let mut ctx = ContextContainer::new();
    ctx.set(&TODO_STATE_KEY, state.unwrap_or_default());
    let shared = share(ctx);
    let result = with_context(&shared, || execute_todo_tool(&input)).expect("todo result");
    let state = shared
        .lock()
        .require(&TODO_STATE_KEY)
        .cloned()
        .expect("todo state");
    (state, result)
}

fn read() -> TodoToolInput {
    TodoToolInput { todos: None }
}

fn write(todos: Vec<TodoItem>) -> TodoToolInput {
    TodoToolInput { todos: Some(todos) }
}

fn counts(output: &TodoToolOutput) -> serde_json::Value {
    serde_json::to_value(&output.counts).unwrap()
}

// --- executeTodoTool: read (no todos param) ---------------------------------------------------

#[test]
fn returns_empty_list_when_no_state_exists() {
    let (_, result) = run_in_context(read(), None);
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({
            "counts": { "cancelled": 0, "completed": 0, "in_progress": 0, "pending": 0, "total": 0 },
            "todos": [],
        })
    );
}

#[test]
fn returns_current_list_when_state_has_items() {
    let (_, result) = run_in_context(
        read(),
        Some(TodoState {
            items: sample_todos(),
        }),
    );
    assert_eq!(result.todos.len(), 3);
    assert_eq!(
        counts(&result),
        json!({ "cancelled": 0, "completed": 1, "in_progress": 1, "pending": 1, "total": 3 })
    );
}

/// The runtime wrapper coerces nullish model input to `{}`, so the executor sees an empty input.
#[test]
fn handles_empty_input_gracefully() {
    let input: TodoToolInput = serde_json::from_value(json!({})).unwrap();
    let (_, result) = run_in_context(input, None);
    assert!(result.todos.is_empty());
}

// --- executeTodoTool: write (todos param provided) --------------------------------------------

#[test]
fn replaces_the_entire_list() {
    let (state, result) = run_in_context(write(sample_todos()), None);
    assert_eq!(result.todos, sample_todos());
    assert_eq!(result.counts.total, 3);
    assert_eq!(state.items, sample_todos());
}

#[test]
fn clears_the_list_when_empty_array_provided() {
    let (state, result) = run_in_context(
        write(Vec::new()),
        Some(TodoState {
            items: sample_todos(),
        }),
    );
    assert!(result.todos.is_empty());
    assert_eq!(result.counts.total, 0);
    assert!(state.items.is_empty());
}

#[test]
fn overwrites_previous_state() {
    let new_todos = vec![item("New task", TodoPriority::High, TodoStatus::Pending)];
    let (state, _) = run_in_context(
        write(new_todos.clone()),
        Some(TodoState {
            items: sample_todos(),
        }),
    );
    assert_eq!(state.items, new_todos);
    assert_eq!(state.items.len(), 1);
}

// --- executeTodoTool: counts ------------------------------------------------------------------

#[test]
fn counts_each_status_correctly() {
    use TodoPriority::{High, Low, Medium};
    use TodoStatus::{Cancelled, Completed, InProgress, Pending};
    let todos = vec![
        item("a", High, Pending),
        item("b", High, Pending),
        item("c", Medium, InProgress),
        item("d", Low, Completed),
        item("e", Low, Completed),
        item("f", Low, Completed),
        item("g", Medium, Cancelled),
    ];
    let (_, result) = run_in_context(write(todos), None);
    assert_eq!(
        counts(&result),
        json!({ "cancelled": 1, "completed": 3, "in_progress": 1, "pending": 2, "total": 7 })
    );
}

// --- getTodoCompactionMessage -----------------------------------------------------------------

fn call_hook(state: Option<TodoState>) -> Option<ModelMessage> {
    let mut ctx = ContextContainer::new();
    if let Some(state) = state {
        ctx.set(&TODO_STATE_KEY, state);
    }
    with_context(&share(ctx), get_todo_compaction_message)
}

#[test]
fn returns_the_full_summary_when_the_list_contains_active_work() {
    let message = call_hook(Some(TodoState {
        items: vec![
            item("Fix bug", TodoPriority::High, TodoStatus::Completed),
            item("Write tests", TodoPriority::Medium, TodoStatus::Pending),
            item("Cancelled task", TodoPriority::Low, TodoStatus::Cancelled),
        ],
    }))
    .expect("a compaction message");

    assert!(message.is_framework_user_message());
    let value = serde_json::to_value(&message).unwrap();
    assert_eq!(value["kind"], "context.state");
    assert_eq!(value["role"], "user");
    let text = value["content"].as_str().expect("text content");
    assert!(text.contains("[Your task list was preserved"), "{text}");
    assert!(text.contains("[x] [high] Fix bug"), "{text}");
    assert!(text.contains("[ ] [medium] Write tests"), "{text}");
    assert!(text.contains("[-] [low] Cancelled task"), "{text}");
}

#[test]
fn returns_undefined_when_every_item_is_terminal() {
    assert!(
        call_hook(Some(TodoState {
            items: vec![
                item("Fix bug", TodoPriority::High, TodoStatus::Completed),
                item("Skip docs", TodoPriority::Low, TodoStatus::Cancelled),
            ],
        }))
        .is_none()
    );
}

#[test]
fn returns_undefined_for_an_empty_list() {
    assert!(call_hook(Some(TodoState::default())).is_none());
}

#[test]
fn returns_undefined_when_no_state_has_been_set() {
    assert!(call_hook(None).is_none());
}
