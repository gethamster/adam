//! Task lifecycle wire types (`tasks/types.ts`). Kernel logic lives in `adam-tasks`.

use serde::{Deserialize, Serialize};

use crate::json::{JsonValue, json_values_equal};
use crate::session::SubagentAuthorizationEventHookPayload;
use crate::token_usage::TokenUsage;
use crate::workflow_tool::WorkflowToolAgentRequest;

/// Durable lifecycle status for one unit of background work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Working,
    InputRequired,
    Completed,
    Failed,
    Cancelled,
}

impl TaskStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Cancelled
        )
    }
    pub fn is_ready(self) -> bool {
        self == TaskStatus::InputRequired || self.is_terminal()
    }
}

pub fn is_terminal_task_status(status: TaskStatus) -> bool {
    status.is_terminal()
}
pub fn is_ready_task_status(status: TaskStatus) -> bool {
    status.is_ready()
}

/// Executor-neutral identity shown for one task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskMetadata {
    pub kind: String,
    pub name: String,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, JsonValue>,
}

pub fn same_task_metadata(left: &TaskMetadata, right: &TaskMetadata) -> bool {
    json_values_equal(
        &serde_json::to_value(left).expect("serializes"),
        &serde_json::to_value(right).expect("serializes"),
    )
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum TaskOutput {
    Result { data: JsonValue },
    Error { data: JsonValue },
}

/// An outstanding request carried opaquely by the task lifecycle.
pub type TaskInputRequest = JsonValue;

/// Provider usage retained for accounting (same shape as [`TokenUsage`]).
pub type TaskUsage = TokenUsage;

/// Reads valid provider usage without making task settlement depend on it.
pub fn read_task_usage(value: &JsonValue) -> Option<TaskUsage> {
    let object = value.as_object()?;
    let axis = |key: &str| {
        object
            .get(key)
            .and_then(JsonValue::as_f64)
            .filter(|n| n.is_finite() && *n >= 0.0)
    };
    let cache_read = axis("cacheReadTokens")?;
    let cache_write = axis("cacheWriteTokens")?;
    let input = axis("inputTokens")?;
    let output = axis("outputTokens")?;
    Some(TaskUsage {
        cache_read_tokens: cache_read as u64,
        cache_write_tokens: cache_write as u64,
        input_tokens: input as u64,
        output_tokens: output as u64,
        cost_usd: axis("costUsd"),
    })
}

/// Reads the request identity from one opaque request.
pub fn read_task_input_request_id(request: &TaskInputRequest) -> Option<&str> {
    request.as_object()?.get("requestId")?.as_str()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskView {
    pub task_id: String,
    pub metadata: TaskMetadata,
    /// Retained for accounting, excluded from model-visible JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TaskUsage>,
    #[serde(flatten)]
    pub state: TaskViewState,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum TaskViewState {
    Working,
    InputRequired {
        #[serde(rename = "inputRequests")]
        input_requests: Vec<TaskInputRequest>,
    },
    Completed {
        #[serde(rename = "lastOutput")]
        last_output: TaskResultOutput,
    },
    Failed {
        #[serde(rename = "lastOutput")]
        last_output: TaskErrorOutput,
    },
    Cancelled,
}

impl TaskViewState {
    pub fn status(&self) -> TaskStatus {
        match self {
            TaskViewState::Working => TaskStatus::Working,
            TaskViewState::InputRequired { .. } => TaskStatus::InputRequired,
            TaskViewState::Completed { .. } => TaskStatus::Completed,
            TaskViewState::Failed { .. } => TaskStatus::Failed,
            TaskViewState::Cancelled => TaskStatus::Cancelled,
        }
    }
}

impl TaskView {
    pub fn status(&self) -> TaskStatus {
        self.state.status()
    }
}

crate::literal_marker!(ResultOutputType = "result");
crate::literal_marker!(ErrorOutputType = "error");

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskResultOutput {
    #[serde(rename = "type", default)]
    pub output_type: ResultOutputType,
    pub data: JsonValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskErrorOutput {
    #[serde(rename = "type", default)]
    pub output_type: ErrorOutputType,
    pub data: JsonValue,
}

/// Admission, cancellation, and input state changes for a background invocation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum TaskCommand {
    RejectDispatch {
        data: JsonValue,
    },
    Cancel {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<TaskUsage>,
    },
    RequireInput {
        #[serde(rename = "inputRequests")]
        input_requests: Vec<TaskInputRequest>,
    },
    Ready,
    Answered {
        #[serde(rename = "requestIds")]
        request_ids: Vec<String>,
    },
}

crate::literal_marker!(TaskCommandKind = "task-command");
crate::literal_marker!(InputResponseKind = "input-response");

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskCommandHookPayload {
    #[serde(default)]
    pub kind: TaskCommandKind,
    pub command: TaskCommand,
}

/// One human answer routed through the task that owns the blocked executor.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskInboundAnswerInput {
    /// Public attribution already accepted by a trusted remote answer route; never execution auth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_responder: Option<crate::session::ResponderIdentity>,
    /// Retained static destination metadata; contains resolver identity, never resolved headers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_target: Option<crate::workflow_tool::RemoteWorkflowAnswerTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<JsonValue>,
    pub child_continuation_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_session_inbox: Option<crate::inbox::SessionInboxAddress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_response_url: Option<String>,
    pub input_responses: Vec<crate::input::InputResponse>,
    #[serde(default)]
    pub kind: InputResponseKind,
    pub task_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TaskRunInboundPayload {
    Command(TaskCommandHookPayload),
    Answer(TaskInboundAnswerInput),
}

/// Generic task-owned request sent through the parent session payload.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskInputRequestDelivery {
    /// Preserved runtime provenance for a child prompt; absent for the workflow's own ask hook.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_owner: Option<crate::session::SubagentInputRequestOwner>,
    pub reply_to: String,
    pub sequence: u64,
    pub step_index: u64,
    pub task_id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<TaskInputRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests: Option<Vec<TaskInputRequest>>,
}

impl TaskInputRequestDelivery {
    /// The batch this delivery carries, whether authored as one request or many.
    pub fn requests(&self) -> Vec<&TaskInputRequest> {
        match (&self.request, &self.requests) {
            (Some(one), _) => vec![one],
            (None, Some(many)) => many.iter().collect(),
            (None, None) => Vec::new(),
        }
    }
}

/// Child authorization event projected through the parent channel. Display only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskAuthorizationEventDelivery {
    pub hook_payload: SubagentAuthorizationEventHookPayload,
    pub task_id: String,
}

const TASK_AUTHORIZATION_REQUEST_ID_PREFIX: &str = "task:authorization";

/// Stable id shared by one authorization attempt's events, used to dedupe deliveries.
pub fn task_authorization_request_id(event: &crate::session::SubagentAuthorizationEvent) -> String {
    use crate::session::SubagentAuthorizationEvent as E;
    match event {
        E::ApprovalCandidate(data) => {
            format!("{TASK_AUTHORIZATION_REQUEST_ID_PREFIX}:{}", data.request_id)
        }
        E::ApprovalSettled(data) => {
            format!("{TASK_AUTHORIZATION_REQUEST_ID_PREFIX}:{}", data.request_id)
        }
        E::AuthorizationRequired(data) => {
            format!(
                "{TASK_AUTHORIZATION_REQUEST_ID_PREFIX}:{}",
                data.attempt_id.as_deref().unwrap_or(&data.name)
            )
        }
        E::AuthorizationCompleted(data) => {
            format!(
                "{TASK_AUTHORIZATION_REQUEST_ID_PREFIX}:{}",
                data.attempt_id.as_deref().unwrap_or(&data.name)
            )
        }
    }
}

/// Agent spawn or settlement a task-owned workflow tool run asks its parent to apply.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskAgentRequestDelivery {
    pub reply_to: String,
    pub request: WorkflowToolAgentRequest,
    pub task_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn task_view_flattens_status_state() {
        let view = TaskView {
            task_id: "t".into(),
            metadata: TaskMetadata {
                kind: "subagent".into(),
                name: "researcher".into(),
                extra: Default::default(),
            },
            usage: None,
            state: TaskViewState::Completed {
                last_output: TaskResultOutput {
                    output_type: ResultOutputType,
                    data: json!({"ok": true}),
                },
            },
        };
        let value = serde_json::to_value(&view).unwrap();
        assert_eq!(
            value,
            json!({"taskId": "t", "metadata": {"kind": "subagent", "name": "researcher"}, "status": "completed", "lastOutput": {"type": "result", "data": {"ok": true}}})
        );
        let back: TaskView = serde_json::from_value(value).unwrap();
        assert_eq!(back, view);
        assert_eq!(back.status(), TaskStatus::Completed);
    }

    #[test]
    fn reads_usage_defensively() {
        assert!(read_task_usage(&json!({"cacheReadTokens": 1, "cacheWriteTokens": 0, "inputTokens": 5, "outputTokens": 2})).is_some());
        assert!(read_task_usage(&json!({"cacheReadTokens": -1, "cacheWriteTokens": 0, "inputTokens": 5, "outputTokens": 2})).is_none());
        assert!(read_task_usage(&json!("x")).is_none());
        assert_eq!(
            read_task_input_request_id(&json!({"requestId": "r"})),
            Some("r")
        );
    }
}
