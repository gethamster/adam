//! Port of eve's `runtime/agent/bootstrap.test.ts`
//! ("createResolvedRuntimeTurnAgent agent-messaging gating").

mod common;

use std::sync::Arc;

use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::instructions::InstructionsRole;
use adam_protocol::{ModelMessage, UserMessageKind};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::bootstrap::{CreateTurnAgentInput, create_resolved_runtime_turn_agent};
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, with_bundled_compiled_artifacts};
use adam_runtime::turn::PreparedRuntimeTool;
use adam_runtime::types::{ResolvedAgent, ResolvedInstructionsDefinition};
use serde_json::json;

const ROOT: &str = "__root__";

/// A resolved agent with no instructions, connections or skills (eve's
/// `createResolvedAgentForTest`), taken from a memory-compiled graph.
async fn resolved_agent_for_test() -> ResolvedAgent {
    let compiled = common::compile(vec![]);
    let artifacts = BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    };
    let bundle = with_bundled_compiled_artifacts(artifacts, Some("bootstrap-test"), async {
        get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
            .await
            .unwrap()
    })
    .await;
    let mut agent = bundle.node.agent.clone();
    agent.instructions.clear();
    agent.connections.clear();
    agent.skills.clear();
    agent
}

fn framework_agent_tool() -> PreparedRuntimeTool {
    serde_json::from_value(json!({
        "behavior": {
            "availability": ["root-session"],
            "handling": {
                "kind": "dispatch",
                "target": { "kind": "self-agent-call", "nodeId": ROOT, "subagentName": "agent" },
            },
        },
        "description": "Message a persistent agent.",
        "inputSchema": null,
        "kind": "authored-tool",
        "logicalPath": "tools/agent.ts",
        "name": "agent",
        "owner": { "feature": "agent-messaging", "kind": "framework" },
        "sourceId": "framework:tools/agent.ts",
    }))
    .unwrap()
}

fn instructions(
    logical: &str,
    role: InstructionsRole,
    content: &str,
) -> ResolvedInstructionsDefinition {
    ResolvedInstructionsDefinition {
        content: content.into(),
        name: logical.trim_end_matches(".ts").into(),
        owner: AgentSourceOwner::Application,
        role,
        logical_path: logical.into(),
        source_id: logical.into(),
        is_module: true,
    }
}

fn turn_instructions(
    agent: &ResolvedAgent,
    node_id: &str,
    tools: Vec<PreparedRuntimeTool>,
) -> Vec<String> {
    create_resolved_runtime_turn_agent(CreateTurnAgentInput {
        agent,
        dynamic_subagents_available: false,
        id: None,
        node_id: Some(node_id),
        tools,
    })
    .unwrap()
    .instructions
}

fn contains(instructions: &[String], needle: &str) -> bool {
    instructions.iter().any(|entry| entry.contains(needle))
}

#[tokio::test]
async fn partitions_static_user_instructions_into_initial_messages() {
    let mut agent = resolved_agent_for_test().await;
    agent.instructions = vec![
        instructions(
            "instructions/system.ts",
            InstructionsRole::System,
            "System policy.",
        ),
        instructions(
            "instructions/user.ts",
            InstructionsRole::User,
            "  Pinned user context.  ",
        ),
        instructions("instructions/empty.ts", InstructionsRole::User, " \n "),
    ];
    let turn_agent = create_resolved_runtime_turn_agent(CreateTurnAgentInput {
        agent: &agent,
        dynamic_subagents_available: false,
        id: None,
        node_id: Some(ROOT),
        tools: vec![framework_agent_tool()],
    })
    .unwrap();
    assert_eq!(
        turn_agent.initial_messages,
        vec![ModelMessage::framework_user(
            UserMessageKind::ContextInstruction,
            "Pinned user context.".to_string()
        )]
    );
    assert!(
        turn_agent
            .instructions
            .contains(&"Instructions (instructions/system)\nSystem policy.".to_string()),
        "{:?}",
        turn_agent.instructions
    );
}

#[tokio::test]
async fn includes_background_messaging_instructions_for_the_root_framework_agent_tool() {
    let agent = resolved_agent_for_test().await;
    let instructions = turn_instructions(&agent, ROOT, vec![framework_agent_tool()]);
    assert!(contains(&instructions, "task receipt"), "{instructions:?}");
    assert!(
        contains(&instructions, "Tool execution"),
        "{instructions:?}"
    );
    // eve asserts the stale marker "Pass `agentId`" is absent, which is vacuous; this port
    // checks the messaging instruction heading instead, and pins it here.
    assert!(
        contains(&instructions, "Agent messaging"),
        "{instructions:?}"
    );
}

#[tokio::test]
async fn explains_task_derived_busy_agents_in_task_mode() {
    let agent = resolved_agent_for_test().await;
    let instructions = turn_instructions(&agent, ROOT, vec![framework_agent_tool()]);
    assert!(
        contains(&instructions, "availability=busy"),
        "{instructions:?}"
    );
    assert!(contains(&instructions, "taskId"), "{instructions:?}");
}

#[tokio::test]
async fn omits_the_messaging_instruction_when_an_authored_tool_named_agent_shadows_the_framework_tool()
 {
    let agent = resolved_agent_for_test().await;
    let authored: PreparedRuntimeTool = serde_json::from_value(json!({
        "description": "Authored replacement for the framework agent tool.",
        "inputSchema": null,
        "kind": "authored-tool",
        "logicalPath": "tools/agent.ts",
        "name": "agent",
        "owner": { "kind": "application" },
        "sourceId": "tools/agent.ts",
    }))
    .unwrap();
    let instructions = turn_instructions(&agent, ROOT, vec![authored]);
    assert!(
        !contains(&instructions, "Agent messaging"),
        "{instructions:?}"
    );
}

#[tokio::test]
async fn omits_the_messaging_instruction_when_no_agent_tool_was_compiled() {
    let agent = resolved_agent_for_test().await;
    let instructions = turn_instructions(&agent, ROOT, vec![]);
    assert!(
        !contains(&instructions, "Agent messaging"),
        "{instructions:?}"
    );
}

#[tokio::test]
async fn omits_the_messaging_instruction_for_a_non_root_node_without_declared_subagents() {
    let agent = resolved_agent_for_test().await;
    let instructions = turn_instructions(&agent, "subagents/researcher", vec![]);
    assert!(
        !contains(&instructions, "Agent messaging"),
        "{instructions:?}"
    );
}
