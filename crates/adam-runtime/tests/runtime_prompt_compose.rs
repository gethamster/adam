//! Port of eve's `test/runtime-prompt-compose.test.ts` ("composeRuntimeBasePrompt").

use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::instructions::InstructionsRole;
use adam_runtime::prompt::{ComposeRuntimeBasePromptInput, compose_runtime_base_prompt};
use adam_runtime::types::ResolvedInstructionsDefinition;
use adam_runtime::workspace::WorkspaceRuntimeSpec;

const TOOL_EXECUTION: &str = "Tool execution\nA single tool or subagent call runs as one serial action. If you call multiple independent tools or subagents in one response, eve treats that batch as parallel work. Only batch work that is independent and does not rely on another call in the same response.";

/// eve's instructions entry: `name` and `logical_path` authored, `role`/`sourceKind` given.
fn entry(
    name: &str,
    logical_path: &str,
    content: &str,
    role: InstructionsRole,
    is_module: bool,
) -> ResolvedInstructionsDefinition {
    ResolvedInstructionsDefinition {
        content: content.into(),
        name: name.into(),
        owner: AgentSourceOwner::Application,
        role,
        logical_path: logical_path.into(),
        source_id: logical_path.into(),
        is_module,
    }
}

fn workspace_section() -> String {
    [
        "Workspace",
        "- You have access to authored files mounted at the workspace root for this run.",
        "- The live workspace root visible to `bash` in this run is `/workspace`.",
        "- Root entries under /workspace/:",
        "  - skills/",
        "- Treat `/workspace` as the workspace root for this run unless a `bash` call shows otherwise.",
        "- For questions about workspace paths or file availability, verify with `bash` first using commands like `pwd`, `ls`, and `find`.",
        "- If the required `bash` verification fails, report that failure directly instead of answering from this overview.",
        "- Use the `bash` tool with `ls`, `find`, and `rg` to inspect deeper contents when needed.",
        "- Do not claim these files are unavailable unless a workspace or tool call actually fails.",
    ]
    .join("\n")
}

fn skills_workspace() -> WorkspaceRuntimeSpec {
    WorkspaceRuntimeSpec {
        root_entries: vec!["skills/".into()],
    }
}

#[test]
fn composes_the_authored_instructions_prompt_into_one_runtime_instruction_block() {
    let instructions = [entry(
        "instructions",
        "instructions.md",
        "You are a weather assistant.\n",
        InstructionsRole::System,
        false,
    )];
    assert_eq!(
        compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            instructions: &instructions,
            ..Default::default()
        }),
        vec!["Instructions (instructions)\nYou are a weather assistant.".to_string()]
    );
}

#[test]
fn adds_a_parallel_tool_execution_instruction_when_tools_are_available() {
    assert_eq!(
        compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            tools_available: true,
            ..Default::default()
        }),
        vec![TOOL_EXECUTION.to_string()]
    );
}

#[test]
fn drops_the_instructions_block_when_the_authored_content_normalizes_to_empty() {
    let instructions = [entry(
        "instructions",
        "instructions.md",
        "   \n",
        InstructionsRole::System,
        false,
    )];
    assert!(
        compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            instructions: &instructions,
            ..Default::default()
        })
        .is_empty()
    );
}

#[test]
fn keeps_user_entries_out_of_the_system_prompt_and_preserves_multi_file_formatting() {
    let instructions = [
        entry(
            "instructions/10-first",
            "instructions/10-first.md",
            "First system block.",
            InstructionsRole::System,
            false,
        ),
        entry(
            "instructions/20-user",
            "instructions/20-user.ts",
            "Durable user context.",
            InstructionsRole::User,
            true,
        ),
        entry(
            "instructions/30-second",
            "instructions/30-second.ts",
            "Second system block.",
            InstructionsRole::System,
            true,
        ),
    ];
    assert_eq!(
        compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            instructions: &instructions,
            ..Default::default()
        }),
        vec![
            "Instructions (instructions)\nFirst system block.\n\nSecond system block.".to_string()
        ]
    );
}

#[test]
fn keeps_the_existing_system_only_prompt_bytes_across_ordered_entries() {
    let instructions = [
        entry(
            "instructions/a",
            "instructions/a.ts",
            "  First system block.  ",
            InstructionsRole::System,
            true,
        ),
        entry(
            "instructions/b",
            "instructions/b.ts",
            "\tSecond system block.\n",
            InstructionsRole::System,
            true,
        ),
    ];
    let prompt = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
        instructions: &instructions,
        ..Default::default()
    });
    assert_eq!(
        prompt[0],
        "Instructions (instructions)\nFirst system block.  \n\n\tSecond system block."
    );
}

#[test]
fn adds_a_shallow_workspace_awareness_section_when_authored_project_files_are_mounted() {
    let workspace = skills_workspace();
    assert_eq!(
        compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            workspace_spec: Some(&workspace),
            ..Default::default()
        }),
        vec![workspace_section()]
    );
}

#[test]
fn does_not_inject_runtime_owned_delivery_or_sandbox_guidance() {
    assert!(compose_runtime_base_prompt(ComposeRuntimeBasePromptInput::default()).is_empty());
}

#[test]
fn orders_workspace_and_tool_execution_sections_predictably() {
    let workspace = skills_workspace();
    assert_eq!(
        compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
            tools_available: true,
            workspace_spec: Some(&workspace),
            ..Default::default()
        }),
        vec![workspace_section(), TOOL_EXECUTION.to_string()]
    );
}
