//! The runtime turn agent (`runtime/agent/bootstrap.ts`).

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_definitions::agent::Reasoning;
use adam_definitions::instructions::InstructionsRole;
use adam_protocol::{JsonObject, ModelMessage, UserMessageKind};
use serde::{Deserialize, Serialize};

pub use adam_model::bootstrap::{BOOTSTRAP_RUNTIME_MODEL_ID, BOOTSTRAP_RUNTIME_SYSTEM_PROMPT};

use crate::prompt::{ComposeRuntimeBasePromptInput, compose_runtime_base_prompt};
use crate::skills::AvailableSkillDescription;
use crate::turn::{PreparedDispatchTarget, PreparedRuntimeTool};
use crate::types::{ResolvedAgent, ResolvedAgentModel, RuntimeDynamicModelReference};
use crate::workspace::WorkspaceRuntimeSpec;

/// How the turn agent selects its model.
#[derive(Clone, Debug, PartialEq)]
pub enum RuntimeTurnAgentModel {
    Static(CompiledRuntimeModelReference),
    Dynamic(RuntimeDynamicModelReference),
    /// The node's config comes from a dynamic subagent resolver; the model is selected at
    /// session start.
    ConfigResolver,
}

/// Minimal runtime-owned agent shape prepared for one harness turn.
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeTurnAgent {
    pub available_skills: Vec<AvailableSkillDescription>,
    pub id: String,
    pub instructions: Vec<String>,
    pub initial_messages: Vec<ModelMessage>,
    /// Optional model used only for compaction summaries; the harness uses the active turn model
    /// when omitted.
    pub compaction_model: Option<CompiledRuntimeModelReference>,
    pub node_id: Option<String>,
    pub output_schema: Option<JsonObject>,
    pub reasoning: Option<Reasoning>,
    pub tools: Vec<PreparedRuntimeTool>,
    pub workspace_spec: WorkspaceRuntimeSpec,
    pub model: RuntimeTurnAgentModel,
}

/// Serializable projection of a turn agent stored in durable state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeTurnAgentSnapshot {
    pub id: String,
    pub instructions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    pub tools: Vec<PreparedRuntimeTool>,
}

impl RuntimeTurnAgent {
    pub fn snapshot(&self) -> RuntimeTurnAgentSnapshot {
        RuntimeTurnAgentSnapshot {
            id: self.id.clone(),
            instructions: self.instructions.clone(),
            node_id: self.node_id.clone(),
            tools: self.tools.clone(),
        }
    }
}

/// Inputs for [`create_resolved_runtime_turn_agent`].
pub struct CreateTurnAgentInput<'a> {
    pub agent: &'a ResolvedAgent,
    pub dynamic_subagents_available: bool,
    pub id: Option<&'a str>,
    pub node_id: Option<&'a str>,
    pub tools: Vec<PreparedRuntimeTool>,
}

/// Creates the runtime-owned turn-preparation shape from a resolved authored agent and the
/// authored tool descriptors prepared for the harness.
pub fn create_resolved_runtime_turn_agent(
    input: CreateTurnAgentInput<'_>,
) -> Result<RuntimeTurnAgent, crate::BoxError> {
    let agent = input.agent;
    let config = agent.config.as_ref();
    let id = input
        .id
        .map(str::to_string)
        .or_else(|| config.map(|c| c.name.clone()))
        .ok_or("Expected a path-derived agent id while resolving agent resources.")?;
    let subagent_declared_tool = input.tools.iter().any(PreparedRuntimeTool::is_delegation);
    let subagent_framework_root_tool = input.tools.iter().any(|tool| {
        matches!(
            tool.dispatch_target(),
            Some(PreparedDispatchTarget::SelfAgentCall { .. })
        )
    });
    let instructions = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
        connections: &agent.connections,
        legacy_connection_tools:
            crate::lifecycles::connection_announcement::uses_legacy_connection_tools(
                &agent.dynamic_tool_resolvers,
            ),
        instructions: &agent.instructions,
        skills: &agent.skills,
        subagents_available: input.dynamic_subagents_available
            || subagent_declared_tool
            || subagent_framework_root_tool,
        tools_available: !input.tools.is_empty(),
        workspace_spec: Some(&agent.workspace_spec),
    });
    let model = match config.map(|c| &c.model) {
        None => RuntimeTurnAgentModel::ConfigResolver,
        Some(ResolvedAgentModel::Static(reference)) => {
            RuntimeTurnAgentModel::Static(reference.clone())
        }
        Some(ResolvedAgentModel::Dynamic(reference)) => {
            RuntimeTurnAgentModel::Dynamic(reference.clone())
        }
    };
    Ok(RuntimeTurnAgent {
        available_skills: agent
            .skills
            .iter()
            .map(|skill| AvailableSkillDescription {
                description: skill.description.clone(),
                name: skill.name.clone(),
                has_files: None,
            })
            .collect(),
        id,
        initial_messages: agent
            .instructions
            .iter()
            .filter(|entry| {
                entry.role == InstructionsRole::User && !entry.content.trim().is_empty()
            })
            .map(|entry| {
                ModelMessage::framework_user(
                    UserMessageKind::ContextInstruction,
                    entry.content.trim().to_string(),
                )
            })
            .collect(),
        instructions,
        compaction_model: config
            .and_then(|c| c.compaction.as_ref())
            .and_then(|c| c.model.clone()),
        node_id: input.node_id.map(str::to_string),
        output_schema: config.and_then(|c| c.output_schema.clone()),
        reasoning: config.and_then(|c| c.reasoning),
        tools: input.tools,
        workspace_spec: agent.workspace_spec.clone(),
        model,
    })
}
