//! Port of eve's `test/scenarios/compile-agent.scenario.test.ts` case "compiles the provided sleep
//! definition as a workflow tool".
//!
//! It lives here rather than beside the other `compile-agent` ports in `adam-compiler` because it
//! compiles the real provided `sleep()` definition, and `adam-tools` depends on `adam-compiler`
//! (not the other way round). The app is the same memory project + linked-module loader the
//! `adam-compiler` scenario uses. eve's workflow id is
//! `workflow//<package>@<version>//executeSleepTool`; adam's durable sleep workflow is the stable
//! [`SLEEP_WORKFLOW_ID`].

use std::sync::Arc;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::compile_agent_in_workspace;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::testing::test_framework_registry;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_discover::path;
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
use adam_tools::tools::{SLEEP_WORKFLOW_ID, sleep};
use serde_json::json;

#[test]
fn compiles_the_provided_sleep_definition_as_a_workflow_tool() {
    let project = build_memory_agent_project(
        MemoryAgentProjectInput::default()
            .package_name("test-agent")
            .agent_files([
                ("agent.mjs".to_string(), String::new()),
                (
                    "instructions.md".to_string(),
                    "Wait when requested.".to_string(),
                ),
                ("tools/sleep.mjs".to_string(), String::new()),
            ]),
    );
    let mut loader = MapAuthoredModuleLoader::new();
    loader.insert(
        path::join2(&project.agent_root, "agent.mjs"),
        ModuleNamespace::default_export(Export::Agent(Arc::new(AgentDefinition::new(
            "openai/gpt-5.4",
        )))),
    );
    loader.insert(
        path::join2(&project.agent_root, "tools/sleep.mjs"),
        ModuleNamespace::default_export(Export::Tool(Arc::new(sleep()))),
    );
    let framework = test_framework_registry(&project.grammar);
    let catalog = BuiltInModelCatalog::new();
    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &project.source,
        grammar: &project.grammar,
    };
    let write_root = format!(
        "{}/compile-agent-sleep-scenario/.adam",
        env!("CARGO_TARGET_TMPDIR")
    );
    let _ = std::fs::remove_dir_all(&write_root);
    let result = match compile_agent_in_workspace(
        &env,
        &project.app_root,
        CompilerArtifactLocations {
            published_root: path::join2(&project.app_root, ".adam"),
            write_root,
        },
    ) {
        Ok(result) => result,
        Err(error) => panic!("compile failed: {error}"),
    };
    let manifest = serde_json::to_value(&result.manifest).unwrap();
    let sleep_entry = manifest["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["sourceId"] == "tools/sleep.mjs")
        .unwrap_or_else(|| panic!("no sleep tool in {:#}", manifest["tools"]));
    assert_eq!(sleep_entry["name"], "sleep");
    assert_eq!(sleep_entry["logicalPath"], "tools/sleep.mjs");
    assert_eq!(sleep_entry["sourceKind"], "module");
    assert_eq!(
        sleep_entry["behavior"],
        json!({
            "availability": [],
            "handling": { "kind": "workflow-tool", "workflowId": SLEEP_WORKFLOW_ID },
            "shape": { "lifetime": "step", "suspend": "workflow" },
        }),
        "{sleep_entry:#}"
    );
}
