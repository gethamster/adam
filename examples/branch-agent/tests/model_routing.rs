use std::collections::HashSet;
use std::path::Path;

use adam::agent::ModelRouting;
use adam::model::ToolSpec;
use adam::tool::WebSearchProvider;
use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_context::keys::RuntimeModelReference;
use adam_harness::background_tools::BackgroundToolCallBatch;
use adam_harness::execute_tool::{
    HarnessToolDefinition, PreparedToolBehavior, PreparedToolHandling,
};
use adam_harness::tools::{BuildToolSetInput, build_tool_set_with_provider_tools};
use adam_harness::types::HarnessToolMap;

// Include exactly the authored constructors and source identities used by the binary.
include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

fn compiled_manifest() -> serde_json::Value {
    let fixture = tempfile::tempdir().unwrap();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"));
    let result = adam::compile::compile_linked_in_workspace(
        &ADAM_MANIFEST,
        source.to_str().unwrap(),
        adam_compiler::artifacts::CompilerArtifactLocations {
            published_root: source.to_string_lossy().into_owned(),
            write_root: fixture.path().to_string_lossy().into_owned(),
        },
    )
    .expect("compile the authored branch agent without calling a provider");
    let raw = std::fs::read(result.paths.compiled_manifest_path).unwrap();
    serde_json::from_slice(&raw).unwrap()
}

fn compiled_model() -> CompiledRuntimeModelReference {
    serde_json::from_value(compiled_manifest()["config"]["model"].clone()).unwrap()
}

#[test]
fn branch_agent_uses_the_framework_conversation_lifetime() {
    let manifest = compiled_manifest();
    assert!(
        manifest["config"]["limits"]["sessionTimeoutMs"].is_null(),
        "the interactive branch agent must not impose a short absolute lifetime"
    );
}

#[test]
fn branch_agent_compiles_as_a_direct_anthropic_model() {
    let model = compiled_model();
    assert_eq!(model.id, "anthropic/claude-sonnet-5");
    assert_eq!(
        model.routing,
        ModelRouting::External {
            provider: "anthropic".into()
        }
    );
    let source = model
        .source
        .expect("direct Anthropic routing needs its authored model source");
    assert_eq!(source.logical_path, "agent.rs");
}

#[test]
fn compiled_branch_agent_injects_anthropic_search_into_the_model_tool_set() {
    let model = RuntimeModelReference {
        model: compiled_model(),
        reasoning: None,
    };
    // Exercise the harness boundary that previously injected gateway.exa_search.
    let definition = HarnessToolDefinition {
        name: "web_search".into(),
        description: "Search the web".into(),
        input_schema: Default::default(),
        output_schema: None,
        available_in_subagents: None,
        label: None,
        approval: None,
        approval_key: None,
        behavior: Some(PreparedToolBehavior {
            handling: Some(PreparedToolHandling::ProviderTool {
                provider: WebSearchProvider::Exa,
            }),
            ..Default::default()
        }),
        execute: None,
        execute_input: None,
        execution: None,
        framework_action: None,
        node_id: None,
        root_only: None,
        runtime_action: None,
        to_model_output: None,
        workflow_id: None,
    };
    let mut definitions = HarnessToolMap::new();
    definitions.insert("web_search".into(), definition);
    let approved = HashSet::new();
    let background = BackgroundToolCallBatch::new();
    let tools = build_tool_set_with_provider_tools(
        BuildToolSetInput {
            approved_tools: &approved,
            background_batch: &background,
            capabilities: None,
            disabled_provider_tools: None,
            tools: &definitions,
        },
        &model,
    )
    .unwrap();
    assert!(
        matches!(&tools["web_search"].spec, ToolSpec::Provider { id, .. } if id == "anthropic.web_search_20250305")
    );
}

#[test]
fn compiled_branch_agent_has_no_ambient_tools() {
    let manifest = compiled_manifest();
    let tools = manifest["tools"].as_array().expect("compiled tools");
    let mut names: Vec<_> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "connection_search",
            "edit_document",
            "get_run",
            "read_document",
            "submit_run",
            "system_workflow"
        ]
    );
    let connection = tools
        .iter()
        .find(|tool| tool["name"] == "connection_search")
        .unwrap();
    assert!(connection["behavior"]["handling"]["provider"].is_null());
}
