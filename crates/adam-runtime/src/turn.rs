//! Serializable tool descriptors prepared for one harness turn (`runtime/sessions/turn.ts`,
//! `tools/behavior.ts` prepared half).

use adam_compiler::manifest::BackgroundExecution;
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::tool::{
    RequestInputKind, ToolAvailabilityCondition, ToolPresentation, WebSearchProvider,
};
use adam_protocol::JsonObject;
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

/// Which prepared tool family an entry belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PreparedRuntimeToolKind {
    AuthoredTool,
    Subagent,
    Remote,
}

/// Serializable model-visible runtime tool prepared for one harness turn.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedRuntimeTool {
    pub kind: PreparedRuntimeToolKind,
    pub name: String,
    pub description: String,
    /// `None` serializes as `null` (a tool without a model-facing schema).
    pub input_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_in_subagents: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<BackgroundExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub behavior: Option<PreparedToolBehavior>,
    pub logical_path: String,
    pub source_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<AgentSourceOwner>,
    /// Graph node for delegation tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<PreparedRuntimeWorkflowTask>,
}

impl PreparedRuntimeTool {
    pub fn is_delegation(&self) -> bool {
        matches!(
            self.kind,
            PreparedRuntimeToolKind::Subagent | PreparedRuntimeToolKind::Remote
        )
    }
    pub fn dispatch_target(&self) -> Option<&PreparedDispatchTarget> {
        match self.behavior.as_ref()?.handling.as_ref()? {
            PreparedToolHandling::Dispatch { target } => Some(target),
            _ => None,
        }
    }
}
