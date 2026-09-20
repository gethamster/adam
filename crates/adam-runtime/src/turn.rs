//! Serializable tool descriptors prepared for one harness turn (`runtime/sessions/turn.ts`,
//! `tools/behavior.ts` prepared half).

use adam_compiler::manifest::BackgroundExecution;
use adam_compiler::source_graph::AgentSourceOwner;
use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};

/// Prepared tool behavior types live in `adam-harness` (`harness/execute-tool.ts`); the runtime
/// stamps them onto prepared tools and re-exports them so callers keep the `turn::` path.
pub use adam_harness::execute_tool::{
    PreparedDispatchTarget, PreparedRuntimeWorkflowTask, PreparedToolBehavior, PreparedToolHandling,
};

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
