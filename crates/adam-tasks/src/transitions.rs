//! `tasks/transitions.ts`: the pure transition function for the background invocation view.

use std::collections::HashSet;

use adam_protocol::{
    TaskCommand, TaskErrorOutput, TaskInputRequest, TaskResultOutput, TaskView, TaskViewState,
    WorkflowToolRunOutcome, WorkflowToolRunOutcomeMessage, read_task_input_request_id,
};

use crate::outcome::workflow_tool_run_failure_output;

/// A command applied to a task view: an admission/cancel/input command, or the run's outcome.
// `WorkflowToolRunOutcomeMessage` carries a `WorkflowToolRunRef` (now with an optional
// `task_id` for a background run) plus its outcome payload; boxing it would only add an
// indirection for a value this module immediately destructures.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum TaskTransitionCommand {
    Command(TaskCommand),
    Outcome(WorkflowToolRunOutcomeMessage),
}

impl TaskTransitionCommand {
    fn kind(&self) -> &'static str {
        match self {
            TaskTransitionCommand::Outcome(_) => "outcome",
            TaskTransitionCommand::Command(TaskCommand::RejectDispatch { .. }) => "reject-dispatch",
            TaskTransitionCommand::Command(TaskCommand::Cancel { .. }) => "cancel",
            TaskTransitionCommand::Command(TaskCommand::RequireInput { .. }) => "require-input",
            TaskTransitionCommand::Command(TaskCommand::Ready) => "ready",
            TaskTransitionCommand::Command(TaskCommand::Answered { .. }) => "answered",
        }
    }
}

impl From<TaskCommand> for TaskTransitionCommand {
    fn from(command: TaskCommand) -> Self {
        TaskTransitionCommand::Command(command)
    }
}

impl From<WorkflowToolRunOutcomeMessage> for TaskTransitionCommand {
    fn from(message: WorkflowToolRunOutcomeMessage) -> Self {
        TaskTransitionCommand::Outcome(message)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskTransitionResult {
    Accepted { view: TaskView },
    Noop { view: TaskView },
    Rejected { view: TaskView, reason: String },
}

impl TaskTransitionResult {
    pub fn action(&self) -> &'static str {
        match self {
            TaskTransitionResult::Accepted { .. } => "accepted",
            TaskTransitionResult::Noop { .. } => "noop",
            TaskTransitionResult::Rejected { .. } => "rejected",
        }
    }
    pub fn view(&self) -> &TaskView {
        match self {
            TaskTransitionResult::Accepted { view }
            | TaskTransitionResult::Noop { view }
            | TaskTransitionResult::Rejected { view, .. } => view,
        }
    }
    pub fn into_view(self) -> TaskView {
        match self {
            TaskTransitionResult::Accepted { view }
            | TaskTransitionResult::Noop { view }
            | TaskTransitionResult::Rejected { view, .. } => view,
        }
    }
}

fn base(view: &TaskView, state: TaskViewState) -> TaskView {
    TaskView {
        task_id: view.task_id.clone(),
        metadata: view.metadata.clone(),
        usage: None,
        state,
    }
}

/// Pure transition function for the background invocation view.
pub fn apply_task_transition(
    view: TaskView,
    command: impl Into<TaskTransitionCommand>,
) -> TaskTransitionResult {
    let command = command.into();
    if view.status().is_terminal() {
        if matches!(
            command,
            TaskTransitionCommand::Command(TaskCommand::Cancel { .. })
        ) && matches!(view.state, TaskViewState::Cancelled)
        {
            return TaskTransitionResult::Noop { view };
        }
        let reason = format!(
            "Task \"{}\" is already {}; \"{}\" cannot change a terminal task.",
            view.task_id,
            status_name(&view),
            command.kind()
        );
        return TaskTransitionResult::Rejected { view, reason };
    }

    match command {
        TaskTransitionCommand::Outcome(message) => {
            let state = match &message.result {
                WorkflowToolRunOutcome::Completed { output } => TaskViewState::Completed {
                    last_output: TaskResultOutput {
                        output_type: Default::default(),
                        data: output.clone(),
                    },
                },
                WorkflowToolRunOutcome::Failed { .. } => TaskViewState::Failed {
                    last_output: TaskErrorOutput {
                        output_type: Default::default(),
                        data: workflow_tool_run_failure_output(&message).expect("failed outcome"),
                    },
                },
                WorkflowToolRunOutcome::Cancelled { .. } => TaskViewState::Cancelled,
            };
            TaskTransitionResult::Accepted {
                view: base(&view, state),
            }
        }
        TaskTransitionCommand::Command(TaskCommand::RejectDispatch { data }) => {
            TaskTransitionResult::Accepted {
                view: base(
                    &view,
                    TaskViewState::Failed {
                        last_output: TaskErrorOutput {
                            output_type: Default::default(),
                            data,
                        },
                    },
                ),
            }
        }
        TaskTransitionCommand::Command(TaskCommand::Cancel { usage }) => {
            let mut next = base(&view, TaskViewState::Cancelled);
            next.usage = usage;
            TaskTransitionResult::Accepted { view: next }
        }
        TaskTransitionCommand::Command(TaskCommand::RequireInput { input_requests }) => {
            if !is_valid_input_request_batch(&input_requests) {
                let reason = format!(
                    "Task \"{}\" received an invalid input request batch.",
                    view.task_id
                );
                return TaskTransitionResult::Rejected { view, reason };
            }
            TaskTransitionResult::Accepted {
                view: base(&view, TaskViewState::InputRequired { input_requests }),
            }
        }
        TaskTransitionCommand::Command(TaskCommand::Ready) => {
            TaskTransitionResult::Accepted { view }
        }
        TaskTransitionCommand::Command(TaskCommand::Answered { request_ids }) => {
            let TaskViewState::InputRequired { input_requests } = &view.state else {
                return TaskTransitionResult::Noop { view };
            };
            let answered: HashSet<&str> = request_ids.iter().map(String::as_str).collect();
            let remaining: Vec<TaskInputRequest> = input_requests
                .iter()
                .filter(|request| {
                    read_task_input_request_id(request).is_none_or(|id| !answered.contains(id))
                })
                .cloned()
                .collect();
            if remaining.len() == input_requests.len() {
                return TaskTransitionResult::Noop { view };
            }
            if !remaining.is_empty() {
                let mut next = view.clone();
                next.state = TaskViewState::InputRequired {
                    input_requests: remaining,
                };
                return TaskTransitionResult::Accepted { view: next };
            }
            TaskTransitionResult::Accepted {
                view: base(&view, TaskViewState::Working),
            }
        }
    }
}

fn status_name(view: &TaskView) -> &'static str {
    match view.state {
        TaskViewState::Working => "working",
        TaskViewState::InputRequired { .. } => "input_required",
        TaskViewState::Completed { .. } => "completed",
        TaskViewState::Failed { .. } => "failed",
        TaskViewState::Cancelled => "cancelled",
    }
}

fn is_valid_input_request_batch(requests: &[TaskInputRequest]) -> bool {
    if requests.is_empty() {
        return false;
    }
    let mut seen = HashSet::new();
    requests
        .iter()
        .all(|request| match read_task_input_request_id(request) {
            Some(id) if !id.is_empty() => seen.insert(id),
            _ => false,
        })
}
