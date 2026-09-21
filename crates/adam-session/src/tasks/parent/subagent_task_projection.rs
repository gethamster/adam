//! Projecting one background workflow-tool call onto its subagent task identity
//! (`execution/tasks/parent/subagent-task-projection.ts`).

use adam_context::ContextReaderExt;
use adam_context::{ContextContainer, ContextReader, keys::DurableDynamicSubagentSelectionValue};
use adam_harness::handles::operation_id::derive_agent_operation_id;
use adam_harness::handles::store::{AgentIdentity, AgentOperation, derive_agent_id};
use adam_protocol::{JsonObject, JsonValue, TaskMetadata};
use adam_runtime::lifecycles::dynamic_subagent_lifecycle::get_dynamic_subagent_selection;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::types::ResolvedRuntimeDelegationNode;

/// Whether the projected task dispatches locally or to a remote deployment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubagentTaskMode {
    Local,
    Remote,
}

impl SubagentTaskMode {
    pub fn as_str(self) -> &'static str {
        match self {
            SubagentTaskMode::Local => "local",
            SubagentTaskMode::Remote => "remote",
        }
    }
}

/// The parent-controlled ownership data minted for a *fresh* agent, before the child exists
/// (`createSubagentReceiptIdentity`; the same derivation `adam-subagents`'
/// `mint_start_operation` performs for dispatch).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubagentTaskIdentity {
    pub identity: AgentIdentity,
    pub operation: AgentOperation,
}

/// What one background subagent call projects to (`SubagentTaskProjection`).
#[derive(Clone, Debug, PartialEq)]
pub struct SubagentTaskProjection {
    /// Absent for a continuation call (`agentId` already in the tool input).
    pub identity: Option<SubagentTaskIdentity>,
    pub agent_id: String,
    pub mode: SubagentTaskMode,
    pub name: String,
}

impl SubagentTaskProjection {
    /// The task metadata this projection records (`projection.metadata`).
    pub fn metadata(&self) -> TaskMetadata {
        let mut extra = JsonObject::new();
        extra.insert("agentId".into(), JsonValue::String(self.agent_id.clone()));
        extra.insert(
            "mode".into(),
            JsonValue::String(self.mode.as_str().to_string()),
        );
        TaskMetadata {
            kind: "subagent".into(),
            name: self.name.clone(),
            extra,
        }
    }

    /// The receipt half the tool returns (`projection.receipt`).
    pub fn receipt_agent_id(&self) -> &str {
        &self.agent_id
    }
}

/// Everything [`project_subagent_task`] needs.
pub struct ProjectSubagentTaskInput<'a> {
    pub ctx: &'a ContextContainer,
    pub input: &'a JsonObject,
    pub name: &'a str,
    pub node_id: &'a str,
    pub call_id: &'a str,
    pub parent_session_id: &'a str,
    pub parent_turn_id: &'a str,
}

/// Projects one background subagent call onto its task identity (`projectSubagentTask`).
pub fn project_subagent_task(input: ProjectSubagentTaskInput<'_>) -> SubagentTaskProjection {
    let mode = read_subagent_task_mode(input.ctx, input.node_id);
    let continuation = input
        .input
        .get("agentId")
        .and_then(JsonValue::as_str)
        .filter(|value| !value.trim().is_empty());
    if let Some(agent_id) = continuation {
        return SubagentTaskProjection {
            identity: None,
            agent_id: agent_id.to_string(),
            mode,
            name: input.name.to_string(),
        };
    }
    let operation_id =
        derive_agent_operation_id(input.call_id, input.parent_session_id, input.parent_turn_id);
    let identity = AgentIdentity {
        id: derive_agent_id(input.name, &operation_id),
        name: input.name.to_string(),
        node_id: input.node_id.to_string(),
    };
    let agent_id = identity.id.clone();
    SubagentTaskProjection {
        identity: Some(SubagentTaskIdentity {
            identity,
            operation: AgentOperation::Start {
                id: operation_id,
                call_id: input.call_id.to_string(),
                parent_turn_id: input.parent_turn_id.to_string(),
            },
        }),
        agent_id,
        mode,
        name: input.name.to_string(),
    }
}

/// Whether the node this task targets dispatches locally or remotely (`readSubagentTaskMode`):
/// a dynamic selection wins over the bundle's registered definition.
pub fn read_subagent_task_mode(ctx: &dyn ContextReader, node_id: &str) -> SubagentTaskMode {
    if let Some(dynamic) = get_dynamic_subagent_selection(ctx, node_id) {
        return match dynamic {
            DurableDynamicSubagentSelectionValue::Remote { .. } => SubagentTaskMode::Remote,
            DurableDynamicSubagentSelectionValue::Subagent { .. } => SubagentTaskMode::Local,
        };
    }
    let Some(bundle) = ctx.get(&BUNDLE_KEY) else {
        return SubagentTaskMode::Local;
    };
    match bundle.subagent_registry().subagents_by_node_id.get(node_id) {
        Some(registered) => match registered.definition {
            ResolvedRuntimeDelegationNode::Remote(_) => SubagentTaskMode::Remote,
            ResolvedRuntimeDelegationNode::Subagent(_) => SubagentTaskMode::Local,
        },
        None => SubagentTaskMode::Local,
    }
}
