//! Base prompt composition (`runtime/prompt/compose.ts`, `runtime/prompt/connections.ts`).

use crate::skills::{AvailableSkillDescription, format_available_skills_section};
use crate::types::{
    ResolvedConnectionDefinition, ResolvedInstructionsDefinition, ResolvedSkillDefinition,
};
use crate::workspace::{WorkspaceRuntimeSpec, create_workspace_prompt_section};
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::instructions::InstructionsRole;

pub const PARALLEL_ACTION_INSTRUCTION: &str = "Tool execution\nA single tool or subagent call runs as one serial action. If you call multiple independent tools or subagents in one response, eve treats that batch as parallel work. Only batch work that is independent and does not rely on another call in the same response.";

pub const AGENT_MESSAGING_INSTRUCTION: &str = "Agent messaging\nSubagent calls start durable background tasks and return immediately with a task receipt. After delegating, continue helping the user or end your turn. The task will notify you when it completes, fails, needs input, or sends an update; completion and failure notifications include the task's result. Agents you have already delegated to remain visible in the framework-authored `<agents>` conversation note. To steer delegated work, send the updated instruction to the original subagent tool with that agentId. If availability=busy, this steers its active turn at the next safe boundary, preserving the same taskId, child session, and pending approvals. Forward user steering to the affected child promptly; an acknowledgement alone does not update its work. Leave unrelated background work running. If availability=available, the same call continues the idle child. Calling a subagent without agentId starts a new agent session. Use task_cancel with its taskId to stop work without sending a replacement instruction.";

/// Input for composing the base authored instructions prompt for one resolved agent.
#[derive(Default)]
pub struct ComposeRuntimeBasePromptInput<'a> {
    /// Retained for source compatibility; catalogs are announced as durable context messages.
    pub connections: &'a [ResolvedConnectionDefinition],
    /// Old compiled search resolvers still advertise qualified tools after discovery.
    pub legacy_connection_tools: bool,
    pub instructions: &'a [ResolvedInstructionsDefinition],
    pub skills: &'a [ResolvedSkillDefinition],
    pub subagents_available: bool,
    pub tools_available: bool,
    pub workspace_spec: Option<&'a WorkspaceRuntimeSpec>,
}

/// Composes the authored base prompt without flattening skills into always-on instructions.
pub fn compose_runtime_base_prompt(input: ComposeRuntimeBasePromptInput<'_>) -> Vec<String> {
    let mut blocks = create_instructions_prompt_blocks(input.instructions);
    if let Some(spec) = input.workspace_spec
        && let Some(section) = create_workspace_prompt_section(spec)
    {
        blocks.push(section);
    }
    if input.tools_available {
        blocks.push(PARALLEL_ACTION_INSTRUCTION.to_string());
    }
    if input.subagents_available {
        blocks.push(AGENT_MESSAGING_INSTRUCTION.to_string());
    }
    if input.legacy_connection_tools && !input.connections.is_empty() {
        blocks.push(format_connections_section(input.connections));
    }
    let skills: Vec<AvailableSkillDescription> = input
        .skills
        .iter()
        .map(|skill| AvailableSkillDescription {
            description: skill.description.clone(),
            name: skill.name.clone(),
            has_files: None,
        })
        .collect();
    if let Some(section) = format_available_skills_section(&skills, None) {
        blocks.push(section);
    }
    blocks
}

fn create_instructions_prompt_blocks(
    instructions: &[ResolvedInstructionsDefinition],
) -> Vec<String> {
    let system: Vec<&ResolvedInstructionsDefinition> = instructions
        .iter()
        .filter(|entry| entry.role == InstructionsRole::System && !entry.content.trim().is_empty())
        .collect();
    if system.is_empty() {
        return Vec::new();
    }
    let name = match system.as_slice() {
        [only] if !matches!(only.owner, AgentSourceOwner::Extension { .. }) => only.name.as_str(),
        _ => "instructions",
    };
    let content = system
        .iter()
        .map(|entry| entry.content.as_str())
        .collect::<Vec<_>>()
        .join("\n\n")
        .trim()
        .to_string();
    vec![format!("Instructions ({name})\n{content}")]
}

/// Legacy formatter retained for callers composing prompts for persisted dynamic-search tools.
pub fn format_connections_section(connections: &[ResolvedConnectionDefinition]) -> String {
    let mut lines = vec![
        "## Connections".to_string(),
        String::new(),
        "You have direct access to the following external services through connected MCP servers and OpenAPI HTTP APIs.".to_string(),
        "When the user's request relates to any of these services, use them instead of web search or general knowledge.".to_string(),
        String::new(),
        "Available connections:".to_string(),
    ];
    lines.extend(
        connections
            .iter()
            .map(|c| format!("- {}: {}", c.connection_name, c.description)),
    );
    lines.push(String::new());
    lines.push("Use connection_search to discover specific tools within a connection. Discovered tools become directly callable by their qualified name (e.g. linear__list_issues) in your next response.".to_string());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instructions(
        name: &str,
        content: &str,
        owner: AgentSourceOwner,
    ) -> ResolvedInstructionsDefinition {
        ResolvedInstructionsDefinition {
            content: content.into(),
            name: name.into(),
            owner,
            role: InstructionsRole::System,
            logical_path: format!("{name}.md"),
            source_id: name.into(),
            is_module: false,
        }
    }

    #[test]
    fn composes_blocks_in_eve_order() {
        let blocks = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            instructions: &[instructions(
                "instructions",
                "Be helpful.",
                AgentSourceOwner::Application,
            )],
            tools_available: true,
            subagents_available: true,
            workspace_spec: Some(&WorkspaceRuntimeSpec {
                root_entries: vec!["README.md".into()],
            }),
            ..Default::default()
        });
        assert_eq!(blocks.len(), 4);
        assert_eq!(blocks[0], "Instructions (instructions)\nBe helpful.");
        assert!(blocks[1].starts_with("Workspace\n"));
        assert_eq!(blocks[2], PARALLEL_ACTION_INSTRUCTION);
        assert_eq!(blocks[3], AGENT_MESSAGING_INSTRUCTION);

        let merged = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            instructions: &[
                instructions("instructions", "A", AgentSourceOwner::Application),
                instructions("instructions/extra", "B", AgentSourceOwner::Application),
            ],
            ..Default::default()
        });
        assert_eq!(merged, vec!["Instructions (instructions)\nA\n\nB"]);
        let extension = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            instructions: &[instructions(
                "crm__instructions",
                "C",
                AgentSourceOwner::extension("crm", "crm-ext"),
            )],
            ..Default::default()
        });
        assert_eq!(extension, vec!["Instructions (instructions)\nC"]);
        assert!(compose_runtime_base_prompt(ComposeRuntimeBasePromptInput::default()).is_empty());
    }
}

#[cfg(test)]
#[path = "prompt_compose_tests.rs"]
mod compose_tests;
