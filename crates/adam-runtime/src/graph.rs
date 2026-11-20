//! The runtime-owned recursive agent graph (`runtime/graph.ts`).

use std::collections::HashMap;
use std::sync::Arc;

use crate::bootstrap::RuntimeTurnAgent;
use crate::hook_registry::RuntimeHookRegistry;
use crate::sandbox_registry::RuntimeSandboxRegistry;
use crate::subagent_registry::RuntimeSubagentRegistry;
use crate::tool_registry::RuntimeToolRegistry;
use crate::types::{ResolvedAgent, ResolvedChannelDefinition};

/// Stable node id used by the runtime-owned graph bundle for the root agent.
pub const ROOT_RUNTIME_AGENT_NODE_ID: &str = "__root__";

/// One resolved runtime-owned agent node in the recursive compiled graph.
pub struct ResolvedRuntimeAgentNode {
    /// Live root and node request policies, rebound from the compiled module map.
    pub approval: Option<adam_definitions::approval::ApprovalPolicy>,
    /// This node's live usage guard, falling back to the root when not authored locally.
    pub session_usage_limit: Option<adam_definitions::agent::SessionUsageLimit>,
    pub agent: ResolvedAgent,
    /// The merged set of channels the host should mount for this node.
    pub channels: Vec<ResolvedChannelDefinition>,
    pub hook_registry: RuntimeHookRegistry,
    pub node_id: String,
    pub sandbox_registry: parking_lot::RwLock<RuntimeSandboxRegistry>,
    pub source_id: Option<String>,
    pub subagent_registry: RuntimeSubagentRegistry,
    pub tool_registry: RuntimeToolRegistry,
    pub turn_agent: parking_lot::RwLock<RuntimeTurnAgent>,
}

impl std::fmt::Debug for ResolvedRuntimeAgentNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedRuntimeAgentNode")
            .field("node_id", &self.node_id)
            .field("tools", &self.tool_registry.prepared_tools.len())
            .field("subagents", &self.subagent_registry.prepared_tools.len())
            .finish()
    }
}

impl ResolvedRuntimeAgentNode {
    pub fn turn_agent(&self) -> RuntimeTurnAgent {
        self.turn_agent.read().clone()
    }
    pub fn sandbox_registry(&self) -> RuntimeSandboxRegistry {
        self.sandbox_registry.read().clone()
    }
}

/// Recursive runtime-owned compiled graph bundle shared across root and child execution.
#[derive(Clone, Debug)]
pub struct ResolvedAgentGraphBundle {
    /// Source-scoped runtime factories retained for cold callback reconstruction.
    pub module_map: Arc<adam_compiler::module_map::CompiledModuleMap>,
    pub nodes_by_node_id: HashMap<String, Arc<ResolvedRuntimeAgentNode>>,
    pub root: Arc<ResolvedRuntimeAgentNode>,
}

/// Resolves one runtime-owned agent node from the compiled recursive graph.
pub fn get_resolved_runtime_agent_node(
    bundle: &ResolvedAgentGraphBundle,
    node_id: Option<&str>,
) -> Result<Arc<ResolvedRuntimeAgentNode>, crate::BoxError> {
    match node_id {
        None => Ok(bundle.root.clone()),
        Some(id) if id == ROOT_RUNTIME_AGENT_NODE_ID => Ok(bundle.root.clone()),
        Some(id) => bundle
            .nodes_by_node_id
            .get(id)
            .cloned()
            .ok_or_else(|| format!("Missing runtime agent node for node id \"{id}\".").into()),
    }
}
