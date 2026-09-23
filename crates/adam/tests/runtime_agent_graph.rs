//! Port of eve's `test/runtime-agent-graph.test.ts` ("resolveRuntimeAgentGraph").
//!
//! eve compiles from memory against its real framework sources and resolves the graph. Here
//! `compile_from_memory` runs against adam's real framework registry (`adam-tools`' framework
//! tools and the facade's framework channels), which is why this lives in the facade crate.
//!
//! eve stubs `VERCEL=1` and expects the framework sandbox's backend to be Vercel Sandbox. adam has
//! no Vercel backend: the framework sandbox carries no backend, and the runtime substitutes the
//! deployment's default at session start, which is what the first case checks instead.

use std::sync::Arc;

use adam_compiler::compile_from_memory::{
    CompileFromMemoryInput, CompileFromMemoryToolInput, compile_from_memory,
};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::CompiledModuleMap;
use adam_compiler::source_graph::{AgentSourceOwner, AgentSourceRegistry, ProgrammaticAgentModule};
use adam_definitions::Export;
use adam_definitions::tool::ToolOutcome;
use adam_runtime::resolve_agent_graph::resolve_runtime_agent_graph;
use serde_json::json;

fn framework() -> AgentSourceRegistry {
    adam::tools::framework::framework_registry(".ts", &adam::channels::framework_channel_export)
        .unwrap()
}

#[tokio::test]
async fn hydrates_the_compiler_selected_framework_graph_without_runtime_catalogs() {
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.name = Some("workspace-agent".into());
    let compiled = compile_from_memory(&framework(), &BuiltInModelCatalog::new(), input).unwrap();

    let graph = resolve_runtime_agent_graph(&compiled.manifest, &compiled.module_map)
        .await
        .unwrap();
    let names: Vec<String> = graph
        .root
        .turn_agent()
        .tools
        .iter()
        .map(|tool| tool.name.clone())
        .collect();

    assert_eq!(graph.root.node_id, "__root__");
    assert!(
        graph
            .root
            .sandbox_registry()
            .sandbox
            .definition
            .backend
            .is_none(),
        "the framework sandbox defers to the deployment's default backend"
    );
    let manifest_names: Vec<String> = compiled
        .manifest
        .node
        .resources
        .tools
        .iter()
        .map(|tool| tool.name.clone())
        .collect();
    assert_eq!(names, manifest_names);
    assert!(names.iter().any(|name| name == "web_search"), "{names:?}");
    assert!(
        graph
            .root
            .agent
            .tools
            .iter()
            .all(|tool| matches!(tool.owner, AgentSourceOwner::Framework { .. }))
    );
}

#[tokio::test]
async fn uses_authored_replacement_and_disable_decisions_already_recorded_by_the_compiler() {
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.modules = vec![ProgrammaticAgentModule::default_export(
        "tools/web_fetch.ts",
        || Ok(Export::DisabledTool),
    )];
    let mut bash = CompileFromMemoryToolInput::named("bash");
    bash.description = Some("Application-owned shell.".into());
    bash.execute = Some(Arc::new(|input, _ctx| {
        Box::pin(async move { Ok(ToolOutcome::Value(input)) })
    }));
    input.tools = vec![bash];
    let compiled = compile_from_memory(&framework(), &BuiltInModelCatalog::new(), input).unwrap();

    let graph = resolve_runtime_agent_graph(&compiled.manifest, &compiled.module_map)
        .await
        .unwrap();
    let tools = graph.root.turn_agent().tools;
    let bash: Vec<_> = tools.iter().filter(|tool| tool.name == "bash").collect();

    assert_eq!(bash.len(), 1);
    assert_eq!(bash[0].description, "Application-owned shell.");
    assert_eq!(bash[0].owner, Some(AgentSourceOwner::Application));
    assert!(!tools.iter().any(|tool| tool.name == "web_fetch"));

    let entries = serde_json::to_value(&compiled.manifest.source_composition.entries).unwrap();
    let entries = entries.as_array().unwrap();
    assert!(
        entries.iter().any(|entry| entry["kind"] == "shadowed"
            && entry["winnerSourceId"]
                .as_str()
                .is_some_and(|id| id.contains("tools/bash.ts"))),
        "{entries:#?}"
    );
    assert!(
        entries.iter().any(|entry| entry["kind"] == "disabled"
            && entry["source"]["logicalPath"] == json!("tools/web_fetch.ts")),
        "{entries:#?}"
    );
}

#[tokio::test]
async fn rejects_module_maps_that_diverge_from_the_manifest_bindings() {
    let compiled = compile_from_memory(
        &framework(),
        &BuiltInModelCatalog::new(),
        CompileFromMemoryInput::model("openai/gpt-5.4"),
    )
    .unwrap();
    let mut module_map: CompiledModuleMap = compiled.module_map.clone();
    let root = module_map.nodes.get_mut("__root__").unwrap();
    assert!(
        root.modules.shift_remove_index(0).is_some(),
        "Expected compiled bindings."
    );

    let error = resolve_runtime_agent_graph(&compiled.manifest, &module_map)
        .await
        .err()
        .expect("a diverging module map is rejected");
    assert!(
        error.to_string().contains("do not match its bindings"),
        "{error}"
    );
}
