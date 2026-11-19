//! Port of eve's `runtime/prompt/compose.test.ts` ("composeRuntimeBasePrompt").

use super::*;

fn prompt(subagents_available: bool) -> Vec<String> {
    compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
        subagents_available,
        ..Default::default()
    })
}

fn contains(prompt: &[String], needle: &str) -> bool {
    prompt.iter().any(|entry| entry.contains(needle))
}

#[test]
fn includes_agent_messaging_instructions_when_subagents_are_available() {
    let prompt = prompt(true);
    assert!(contains(&prompt, "agentId"));
    assert!(contains(&prompt, "<agents>"));
}

#[test]
fn instructs_parents_to_rely_on_notifications_instead_of_polling() {
    let prompt = prompt(true);
    assert!(contains(&prompt, "return immediately with a task receipt"));
    assert!(contains(&prompt, "notifications include the task's result"));
    assert!(!contains(&prompt, "task_peek"));
    assert!(!contains(&prompt, "task_sleep"));
    assert!(contains(&prompt, "notify you"));
}

#[test]
fn describes_steering_as_updating_the_existing_task_without_cancellation() {
    let prompt = prompt(true).join("\n");
    assert!(prompt.contains("steers its active turn at the next safe boundary"));
    assert!(prompt.contains("preserving the same taskId, child session, and pending approvals"));
    assert!(!prompt.contains("cancels its previous task"));
}

#[test]
fn omits_agent_messaging_instructions_when_subagents_are_unavailable() {
    let prompt = prompt(false);
    assert!(!contains(&prompt, "agentId"));
    assert!(!contains(&prompt, "<agents>"));
}

#[test]
fn connection_catalog_changes_do_not_change_cached_system_prompt() {
    use adam_definitions::{
        connection::{ConnectionDefinition, McpClientConnectionDefinition},
        source_ref::ModuleSourceRef,
    };
    let definition = ConnectionDefinition::Mcp(McpClientConnectionDefinition {
        url: "https://example.test/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Private catalog".into(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        tools: None,
    });
    let connection = crate::lifecycles::resolve_dynamic_connection_value(
        definition,
        "private-catalog".into(),
        &ModuleSourceRef::new("catalog", "connections/catalog.rs"),
    );
    let authored = [];
    let baseline = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
        instructions: &authored,
        ..Default::default()
    });
    let connected = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
        connections: std::slice::from_ref(&connection),
        instructions: &authored,
        ..Default::default()
    });
    assert_eq!(connected, baseline);
    let legacy = compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
        connections: &[connection],
        legacy_connection_tools: true,
        ..Default::default()
    });
    assert!(
        legacy
            .join("\n")
            .contains("Discovered tools become directly callable by their qualified name")
    );
}
