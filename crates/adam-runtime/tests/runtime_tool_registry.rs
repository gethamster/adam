//! Port of eve's `test/runtime-tool-registry.test.ts` ("createRuntimeToolRegistry").
//!
//! Prepared descriptors are compared through their JSON form, which is what eve's `toEqual` /
//! `toMatchObject` / `not.toHaveProperty` assertions observe.

use std::sync::Arc;

use adam_compiler::manifest::CompiledToolDefinition;
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, DispatchAction, ToolAvailabilityCondition,
    ToolDefinition, ToolOutcome,
};
use adam_protocol::JsonObject;
use adam_runtime::tool_registry::create_runtime_tool_registry;
use adam_runtime::types::ResolvedToolDefinition;
use adam_runtime::workflow_reference::subagent_tool_execute_workflow_id;
use serde_json::{Value, json};

/// eve's `createResolvedToolDefinition`: an application-owned module tool whose `execute`
/// echoes its input.
fn tool(
    name: &str,
    logical_path: &str,
    behavior: Option<CompiledToolBehavior>,
    description: Option<&str>,
    input_schema: Option<JsonObject>,
) -> ResolvedToolDefinition {
    let description = description.unwrap_or("Get the weather.").to_string();
    let definition = Arc::new(ToolDefinition::new(
        description.clone(),
        input_schema.clone().unwrap_or_default(),
        Arc::new(|input, _ctx| Box::pin(async move { Ok(ToolOutcome::Value(input)) })),
    ));
    let compiled = CompiledToolDefinition {
        available_in_subagents: None,
        behavior,
        description: description.clone(),
        execution: None,
        export_name: None,
        has_execute: true,
        has_model_output_projection: false,
        input_schema,
        logical_path: logical_path.into(),
        name: name.into(),
        output_schema: None,
        requires_approval: false,
        source_id: logical_path.into(),
        workflow_program: None,
        web_search_layout: false,
    };
    ResolvedToolDefinition {
        name: name.into(),
        description,
        definition: Some(definition),
        compiled: Arc::new(compiled),
        owner: AgentSourceOwner::Application,
        source: ModuleSourceRef::new(logical_path, logical_path),
    }
}

fn behavior(
    availability: Vec<ToolAvailabilityCondition>,
    handling: Option<CompiledToolHandling>,
) -> Option<CompiledToolBehavior> {
    Some(CompiledToolBehavior {
        availability,
        handling,
        presentation: None,
        shape: None,
    })
}

fn prepared_json(tools: &[ResolvedToolDefinition], node_id: Option<&str>) -> Vec<Value> {
    create_runtime_tool_registry(tools, node_id, &[])
        .unwrap()
        .prepared_tools
        .iter()
        .map(|prepared| serde_json::to_value(prepared).unwrap())
        .collect()
}

#[test]
fn lowers_authored_tool_schemas_into_serializable_runtime_descriptors() {
    let schema = json!({
        "properties": { "city": { "type": "string" } },
        "required": ["city"],
        "type": "object",
    });
    let prepared = prepared_json(
        &[tool(
            "get_weather",
            "tools/get-weather.ts",
            None,
            Some("Get the current weather for one city."),
            Some(schema.as_object().unwrap().clone()),
        )],
        None,
    );
    assert_eq!(prepared.len(), 1);
    assert_eq!(
        prepared[0]["description"],
        "Get the current weather for one city."
    );
    assert_eq!(prepared[0]["logicalPath"], "tools/get-weather.ts");
    assert_eq!(prepared[0]["name"], "get_weather");
    assert_eq!(prepared[0]["sourceId"], "tools/get-weather.ts");
    assert_eq!(prepared[0]["inputSchema"], schema);
}

#[test]
fn carries_delegated_task_child_availability_into_the_prepared_tool_descriptor() {
    let prepared = prepared_json(
        &[tool(
            "child_only",
            "tools/child_only.ts",
            behavior(vec![ToolAvailabilityCondition::DelegatedTaskChild], None),
            None,
            None,
        )],
        None,
    );
    assert_eq!(
        prepared[0]["behavior"],
        json!({ "availability": ["delegated-task-child"] })
    );
}

#[test]
fn keeps_authored_workflow_execution_metadata_grouped() {
    let workflow_id = "workflow//./agent/tools/deploy//execute";
    let prepared = prepared_json(
        &[tool(
            "deploy",
            "tools/deploy.ts",
            behavior(
                vec![],
                Some(CompiledToolHandling::WorkflowTool {
                    workflow_id: workflow_id.into(),
                }),
            ),
            None,
            None,
        )],
        None,
    );
    let prepared = &prepared[0];
    assert_eq!(
        prepared["behavior"]["handling"],
        json!({ "kind": "dispatch", "target": { "kind": "workflow-tool-call", "workflowId": workflow_id } })
    );
    assert_eq!(prepared["task"], json!({ "workflowId": workflow_id }));
    let object = prepared.as_object().unwrap();
    assert!(!object.contains_key("workflowId"));
    assert!(!object.contains_key("nodeId"));
    assert!(!object.contains_key("resultKind"));
}

#[test]
fn keeps_an_authored_workflow_named_agent_separate_from_self_delegation() {
    let workflow_id = "workflow//./agent/tools/agent//execute";
    let prepared = prepared_json(
        &[tool(
            "agent",
            "tools/agent.ts",
            behavior(
                vec![],
                Some(CompiledToolHandling::WorkflowTool {
                    workflow_id: workflow_id.into(),
                }),
            ),
            None,
            None,
        )],
        None,
    );
    assert_eq!(prepared[0]["task"], json!({ "workflowId": workflow_id }));
    assert_eq!(
        prepared[0]["behavior"]["handling"],
        json!({ "kind": "dispatch", "target": { "kind": "workflow-tool-call", "workflowId": workflow_id } })
    );
}

#[test]
fn uses_the_shared_stable_workflow_for_a_restored_application_owned_agent_tool() {
    let prepared = prepared_json(
        &[tool(
            "agent",
            "tools/agent.ts",
            behavior(
                vec![ToolAvailabilityCondition::RootSession],
                Some(CompiledToolHandling::Dispatch {
                    action: DispatchAction::SelfAgent,
                }),
            ),
            None,
            None,
        )],
        Some("__root__"),
    );
    assert_eq!(
        prepared[0]["task"],
        json!({ "nodeId": "__root__", "workflowId": subagent_tool_execute_workflow_id() })
    );
    assert_eq!(
        prepared[0]["behavior"]["handling"],
        json!({
            "kind": "dispatch",
            "target": { "kind": "self-agent-call", "nodeId": "__root__", "subagentName": "agent" },
        })
    );
}

#[test]
fn rejects_duplicate_authored_tool_names() {
    let error = create_runtime_tool_registry(
        &[
            tool("get_weather", "tools/first.ts", None, None, None),
            tool("get_weather", "tools/second.ts", None, None, None),
        ],
        None,
        &[],
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Found multiple authored tools named \"get_weather\"")
    );
}

#[test]
fn rejects_authored_tool_names_that_collide_with_reserved_runtime_tools() {
    let error = create_runtime_tool_registry(
        &[tool("load_skill", "tools/load-skill.ts", None, None, None)],
        None,
        &["load_skill".to_string()],
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Tool \"load_skill\" collides with another runtime-visible tool name.")
    );
}

#[test]
fn preserves_closed_inline_completion_policy_and_rejects_invalid_loaded_deadlines() {
    let selected = |deadline| {
        tool(
            "protected",
            "tools/protected.rs",
            behavior(
                vec![],
                Some(CompiledToolHandling::Inline {
                    completion_on_abort_ms: deadline,
                }),
            ),
            None,
            None,
        )
    };
    let prepared = prepared_json(&[selected(60_000)], None);
    assert_eq!(
        prepared[0]["behavior"]["handling"],
        json!({"kind":"inline","completionOnAbortMs":60000})
    );
    assert!(
        prepared[0].get("execution").is_none(),
        "private completion policy does not change public inline execution"
    );
    for deadline in [0, 60_001] {
        assert!(create_runtime_tool_registry(&[selected(deadline)], None, &[]).is_err());
    }
}
