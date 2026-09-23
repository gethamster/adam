//! "publishes relocatable compiler artifacts without workspace-derived step ids" from eve's
//! `test/scenarios/production-build-isolation.scenario.test.ts`.
//!
//! eve runs two `eve build`s of one app, each in its own invocation-owned build workspace, and
//! requires the published compilation state to be identical. Here the same app (with an inline
//! tool and a workflow tool) is compiled twice, each into its own write root, publishing at the
//! app's `.adam`: the published manifest and module-map artifact must be byte-identical and name
//! neither write root.
//!
//! Adapted (no adam equivalent), by eve title: "keeps a real dev server healthy while two real
//! builds overlap in invocation-owned workspaces", "preserves the byte-for-byte last-good output
//! when a later real bundle fails" and "recovers a crashed publication through a real build while
//! a real dev server stays healthy". They exercise eve's Nitro build pipeline: per-invocation
//! build workspaces, `.eve/locks`, and the atomic swap of the bundled `.output` tree. adam's build
//! output is the cargo-built binary (cargo serializes overlapping builds of one target directory)
//! and its compile artifacts are rewritten per compile.

use std::sync::Arc;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::compile_agent_in_workspace;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::testing::{noop_execute, object_schema, stub_tool, test_framework_registry};
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::tool::{ToolDefinition, ToolExecution, ToolOutcome};
use adam_discover::path;
use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};

const WORKFLOW_ID: &str = "workflow//weather_agent/tools/deploy//execute";

#[test]
fn publishes_relocatable_compiler_artifacts_without_workspace_derived_step_ids() {
    let project = build_memory_agent_project(
        MemoryAgentProjectInput::default()
            .package_name("weather-agent")
            .agent_files([
                ("agent.ts", ""),
                ("instructions.md", "You are a weather assistant."),
                ("tools/get_weather.ts", ""),
                ("tools/deploy.ts", ""),
            ]),
    );
    let mut deploy = ToolDefinition::new("Deploy a service.", object_schema(), noop_execute());
    deploy.execution = ToolExecution::Workflow {
        workflow_id: WORKFLOW_ID.into(),
        execute: Arc::new(|_input, _ctx| {
            Box::pin(async { Ok(ToolOutcome::Value(serde_json::json!({}))) })
        }),
    };
    let loader = MapAuthoredModuleLoader::new()
        .with(
            path::join2(&project.agent_root, "agent.ts"),
            ModuleNamespace::default_export(Export::Agent(Arc::new(AgentDefinition::new(
                "openai/gpt-5.4",
            )))),
        )
        .with(
            path::join2(&project.agent_root, "tools/get_weather.ts"),
            ModuleNamespace::default_export(Export::Tool(stub_tool("Get the weather."))),
        )
        .with(
            path::join2(&project.agent_root, "tools/deploy.ts"),
            ModuleNamespace::default_export(Export::Tool(Arc::new(deploy))),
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

    let build = |workspace: &tempfile::TempDir| {
        let write_root = format!("{}/.adam", workspace.path().to_str().unwrap());
        let result = compile_agent_in_workspace(
            &env,
            &project.app_root,
            CompilerArtifactLocations {
                published_root: path::join2(&project.app_root, ".adam"),
                write_root: write_root.clone(),
            },
        )
        .unwrap_or_else(|error| panic!("compile failed: {error}"));
        let manifest =
            std::fs::read_to_string(format!("{write_root}/compile/compiled-agent-manifest.json"))
                .unwrap();
        let module_map =
            std::fs::read_to_string(format!("{write_root}/compile/module-map.json")).unwrap();
        (result, manifest, module_map, write_root)
    };
    let (first_workspace, second_workspace) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (first, first_manifest, first_map, first_root) = build(&first_workspace);
    let (second, second_manifest, second_map, second_root) = build(&second_workspace);

    assert_eq!(second_manifest, first_manifest);
    assert_eq!(second_map, first_map);
    assert_eq!(second.metadata, first.metadata);
    for artifact in [&first_manifest, &first_map] {
        assert!(!artifact.contains(&first_root) && !artifact.contains(&second_root));
    }
    let deploy = first
        .manifest
        .tools
        .iter()
        .find(|tool| tool.name == "deploy")
        .expect("the workflow tool is compiled");
    assert_eq!(
        serde_json::to_value(deploy.behavior.as_ref().unwrap()).unwrap()["handling"]["workflowId"],
        WORKFLOW_ID
    );
}
