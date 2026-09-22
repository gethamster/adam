//! The durable input of one workflow tool run (`execution/tools/workflow/types.ts`).

use std::collections::BTreeMap;

use adam_definitions::tool::WorkflowAgentMetadata;
use adam_protocol::{
    ActivityObserverConfig, JsonObject, JsonValue, SessionAuth, SessionParent, SessionTurn,
    TaskView, WorkflowToolExecution, WorkflowToolRunOwner,
};
use serde::{Deserialize, Serialize};

/// Session identity a workflow body sees (`SessionContext["session"]`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowToolRunSession {
    pub auth: SessionAuth,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<SessionParent>,
    pub turn: SessionTurn,
}

/// The serializable input of the workflow-tool-run workflow.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowToolRunInput {
    /// Callable agent metadata snapshotted at dispatch (`resolveWorkflowAgentMetadata`), which
    /// the body reads back as `ctx.agents()`. The body runs in its own durable run and cannot
    /// reach the compiled bundle, so the owner resolves this before starting the run.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub agents: BTreeMap<String, WorkflowAgentMetadata>,
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execute_input: Option<JsonValue>,
    /// Hook token the owner resumes to cancel this run.
    pub hook_token: String,
    pub input: JsonObject,
    pub owner: WorkflowToolRunOwner,
    pub session: WorkflowToolRunSession,
    pub step_index: u64,
    pub tool_name: String,
    pub workflow_id: String,
    #[serde(default = "blocking")]
    pub execution: WorkflowToolExecution,
    /// Task this run executes when its lifetime is the session's (background).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// The task's view as the parent recorded it at dispatch (`initialView`); the background
    /// owner advances it through `apply_task_transition` and reports it to the parent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_view: Option<TaskView>,
    /// The background task's own activity observer (`BackgroundWorkflowToolRunInput
    /// .activityObserver`, from `deriveBackgroundTaskActivityObserver`): the owner reports the
    /// task's `work.started` through it when it claims its inbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_observer: Option<ActivityObserverConfig>,
}

fn blocking() -> WorkflowToolExecution {
    WorkflowToolExecution::Blocking
}

/// The address a started run is recorded under.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowToolRunAddress {
    pub hook_token: String,
    pub run_id: String,
}
