//! Unified harness-owned tool definition (`harness/execute-tool.ts`) and the prepared behavior
//! types the runtime stamps on it (`tools/behavior.ts`, prepared half).

use std::sync::Arc;

use adam_definitions::approval::Approval;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{
    RequestInputKind, ToolAvailabilityCondition, ToolError, ToolLabel, ToolOutcome,
    ToolPresentation, WebSearchProvider,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonObject, JsonValue, ModelMessage};
use serde::{Deserialize, Serialize};

/// Grouped durable workflow metadata for one prepared harness tool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedRuntimeWorkflowTask {
    /// Runtime graph id of the agent definition this tool delegates to; absent for authored
    /// workflow tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Registered workflow definition to execute.
    pub workflow_id: String,
}

/// Concrete dispatch identity prepared before a tool reaches the harness.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum PreparedDispatchTarget {
    RemoteAgentCall {
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "remoteAgentName")]
        remote_agent_name: String,
    },
    SelfAgentCall {
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "subagentName")]
        subagent_name: String,
    },
    SubagentCall {
        #[serde(rename = "nodeId")]
        node_id: String,
        #[serde(rename = "subagentName")]
        subagent_name: String,
    },
    TaskCancel,
    WorkflowToolCall {
        #[serde(rename = "workflowId")]
        workflow_id: String,
    },
}

/// Runtime-prepared handling consumed by the harness and execution boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum PreparedToolHandling {
    Dispatch { target: PreparedDispatchTarget },
    ProviderTool { provider: WebSearchProvider },
    RequestInput { request: RequestInputKind },
}

/// Runtime-prepared behavior carried by one harness-visible tool.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedToolBehavior {
    pub availability: Vec<ToolAvailabilityCondition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handling: Option<PreparedToolHandling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<ToolPresentation>,
}

impl PreparedToolBehavior {
    pub fn has_availability(&self, condition: ToolAvailabilityCondition) -> bool {
        self.availability.contains(&condition)
    }
}

/// Runtime-owned action metadata attached to one harness-visible tool.
///
/// `TaskControl` marks `task_cancel`: it carries no child address of its own; the dispatch step
/// resolves targets through the session task index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum HarnessRuntimeActionDefinition {
    TaskControl,
}

/// Framework action a tool projects into instead of a plain tool call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FrameworkAction {
    LoadSkill,
}

/// `execution: "background"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolExecutionMode {
    Background,
}

/// Options passed to a harness tool's `execute` (the AI SDK `ToolExecuteOptions`).
#[derive(Clone, Debug)]
pub struct ToolExecuteOptions {
    pub tool_call_id: String,
    pub abort: CancelToken,
    /// Model-visible messages of the current step, up to the tool call.
    pub messages: Vec<ModelMessage>,
}

/// Executes one harness tool: the raw value, a stream of preliminary snapshots, or an
/// authorization signal.
pub type HarnessExecuteFn = Arc<
    dyn Fn(JsonValue, ToolExecuteOptions) -> BoxFuture<'static, Result<ToolOutcome, ToolError>>
        + Send
        + Sync,
>;
/// Substitutes the JSON input a workflow body receives.
pub type ExecuteInputFn = Arc<dyn Fn(&JsonValue) -> JsonValue + Send + Sync>;
/// Derives the input-scoped approval key.
pub type HarnessApprovalKeyFn = Arc<dyn Fn(&JsonObject) -> Result<String, BoxError> + Send + Sync>;
/// Projects a tool output into the model-facing value (validated later by
/// `normalize_tool_model_output`).
pub type HarnessToModelOutputFn =
    Arc<dyn Fn(JsonValue) -> BoxFuture<'static, Result<JsonValue, BoxError>> + Send + Sync>;

/// Unified harness-owned tool definition.
#[derive(Clone)]
pub struct HarnessToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: JsonObject,
    pub output_schema: Option<JsonObject>,
    pub available_in_subagents: Option<bool>,
    pub label: Option<ToolLabel>,
    pub approval: Option<Approval>,
    pub approval_key: Option<HarnessApprovalKeyFn>,
    pub behavior: Option<PreparedToolBehavior>,
    pub execute: Option<HarnessExecuteFn>,
    /// Optional JSON input substituted when this tool starts its workflow body.
    pub execute_input: Option<ExecuteInputFn>,
    pub execution: Option<ToolExecutionMode>,
    pub framework_action: Option<FrameworkAction>,
    /// Selected agent definition's runtime graph id; absent for authored workflow tools.
    pub node_id: Option<String>,
    /// Advertise only to the root session (the injected `agent` self-delegation tool).
    pub root_only: Option<bool>,
    pub runtime_action: Option<HarnessRuntimeActionDefinition>,
    pub to_model_output: Option<HarnessToModelOutputFn>,
    /// Present when this tool starts an associated durable workflow.
    pub workflow_id: Option<String>,
}

impl HarnessToolDefinition {
    /// A definition with the required fields and every optional hook absent.
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: JsonObject,
    ) -> Self {
        HarnessToolDefinition {
            name: name.into(),
            description: description.into(),
            input_schema,
            output_schema: None,
            available_in_subagents: None,
            label: None,
            approval: None,
            approval_key: None,
            behavior: None,
            execute: None,
            execute_input: None,
            execution: None,
            framework_action: None,
            node_id: None,
            root_only: None,
            runtime_action: None,
            to_model_output: None,
            workflow_id: None,
        }
    }
    pub fn with_execute(mut self, execute: HarnessExecuteFn) -> Self {
        self.execute = Some(execute);
        self
    }
    pub fn is_background(&self) -> bool {
        self.execution == Some(ToolExecutionMode::Background)
    }
    pub fn handling(&self) -> Option<&PreparedToolHandling> {
        self.behavior.as_ref()?.handling.as_ref()
    }
    pub fn availability(&self) -> &[ToolAvailabilityCondition] {
        self.behavior
            .as_ref()
            .map(|behavior| behavior.availability.as_slice())
            .unwrap_or(&[])
    }
    /// Wraps a plain async closure over `(input, options)` as the execute function.
    pub fn execute_fn<F, Fut>(f: F) -> HarnessExecuteFn
    where
        F: Fn(JsonValue, ToolExecuteOptions) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<ToolOutcome, ToolError>> + Send + 'static,
    {
        Arc::new(move |input, options| Box::pin(f(input, options)))
    }
}

impl std::fmt::Debug for HarnessToolDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarnessToolDefinition")
            .field("name", &self.name)
            .field("execution", &self.execution)
            .field("has_execute", &self.execute.is_some())
            .field("workflow_id", &self.workflow_id)
            .field("runtime_action", &self.runtime_action)
            .finish()
    }
}
