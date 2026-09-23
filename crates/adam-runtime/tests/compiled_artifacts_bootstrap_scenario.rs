//! Port of eve's `test/scenarios/compiled-artifacts-bootstrap.scenario.test.ts`
//! ("writeCompiledArtifactsFiles").
//!
//! eve compiles an app, writes a generated JavaScript bootstrap module that installs the bundled
//! compiled artifacts, imports it, and reads them back. adam's equivalent of that bootstrap is
//! installing the compiled manifest, compile metadata and linked module map as the runtime
//! session's bundled artifacts (what `adam serve` does from the artifacts compiled into the
//! binary). Here the app is written to a temporary directory and compiled there.
//!
//! Adapted (no adam equivalent), by eve title: the four cases that generate and import eve's Nitro
//! instrumentation plugin module, "writes instrumentation into a dedicated Nitro plugin instead of
//! inlining it", "registers one provider per file", "generates the provider plugin for built-in
//! destinations without authored files" and "surfaces instrumentation import failures when the
//! Nitro plugin module loads". They assert the generated JavaScript plugin source and the side
//! effects of importing it; adam links `instrumentation/<n>.rs` slots into the binary and boots
//! them in-process (`adam-instrumentation-runtime`'s `boot_instrumentation`), with no generated
//! plugin module to write or import.

mod common;

use std::path::Path;
use std::sync::Arc;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::{CompileAgentResult, compile_agent_in_workspace};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::{CompiledModuleMap, create_programmatic_compiled_module_map};
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::DiskProjectSource;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::loaders::load_compile_metadata;
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, get_active_runtime_session, with_bundled_compiled_artifacts,
};

struct Compiled {
    result: CompileAgentResult,
    module_map: CompiledModuleMap,
    app_root: String,
}

/// Writes `files` (agent-root relative; `agent.ts` is linked as `openai/gpt-5.4`) into a
/// temporary app on disk, as eve's `createAppRoot` does, and compiles it into `<app>/.adam`.
fn compile(package_name: &str, files: &[(&str, &str)], dir: &tempfile::TempDir) -> Compiled {
    let app_root = dir.path().canonicalize().unwrap();
    let app_root = app_root.to_str().unwrap().to_string();
    std::fs::write(
        Path::new(&app_root).join("package.json"),
        serde_json::json!({ "name": package_name }).to_string(),
    )
    .unwrap();
    for (logical_path, content) in files {
        let file = Path::new(&app_root).join("agent").join(logical_path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, content).unwrap();
    }
    let grammar = ModuleGrammar::eve();
    let framework = common::framework_registry();
    let catalog = BuiltInModelCatalog::new();
    let loader = MapAuthoredModuleLoader::new().with(
        format!("{app_root}/agent/agent.ts"),
        ModuleNamespace::default_export(Export::Agent(Arc::new(AgentDefinition::new(
            "openai/gpt-5.4",
        )))),
    );
    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &DiskProjectSource,
        grammar: &grammar,
    };
    let artifacts = format!("{app_root}/.adam");
    let result = compile_agent_in_workspace(
        &env,
        &app_root,
        CompilerArtifactLocations {
            published_root: artifacts.clone(),
            write_root: artifacts,
        },
    )
    .unwrap_or_else(|error| panic!("compile failed: {error}"));
    let module_map =
        create_programmatic_compiled_module_map(&result.manifest, &[&framework], &loader).unwrap();
    Compiled {
        result,
        module_map,
        app_root,
    }
}

#[tokio::test]
async fn installs_compile_metadata_into_bundled_compiled_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let compiled = compile(
        "compiled-artifacts-bootstrap-test-agent",
        &[
            ("agent.ts", ""),
            ("instructions.md", "You are a precise assistant.\n"),
        ],
        &dir,
    );
    let expected = compiled.result.metadata.clone();

    let metadata = with_bundled_compiled_artifacts(
        BundledCompiledArtifacts {
            manifest: Arc::new(compiled.result.manifest),
            metadata: Some(Arc::new(compiled.result.metadata)),
            module_map: Arc::new(compiled.module_map),
        },
        Some("compiled-artifacts-bootstrap"),
        async {
            load_compile_metadata(
                &get_active_runtime_session(),
                &RuntimeCompiledArtifactsSource::bundled(),
            )
        },
    )
    .await
    .unwrap()
    .expect("bundled compile metadata");
    assert_eq!(*metadata, expected);
}

#[test]
fn stages_packaged_skill_files_for_bundled_artifacts_after_the_authored_agent_tree_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let compiled = compile(
        "compiled-artifacts-workspace-bootstrap-test-agent",
        &[
            ("agent.ts", ""),
            ("instructions.md", "You are a precise assistant.\n"),
            (
                "skills/research/SKILL.md",
                "---\ndescription: Research requests.\n---\n\nUse the attached playbook before answering.\n",
            ),
            (
                "skills/research/references/playbook.md",
                "Always confirm the source of truth.\n",
            ),
        ],
        &dir,
    );

    let manifest = serde_json::to_value(&compiled.result.manifest).unwrap();
    assert!(
        manifest["skills"]
            .as_array()
            .unwrap()
            .iter()
            .any(|skill| skill["name"] == "research" && skill["sourceKind"] == "skill-package"),
        "{}",
        manifest["skills"]
    );
    // The bundled snapshot carries no inlined resource bytes: skill files are staged beside it.
    let bundled = manifest.to_string();
    assert!(!bundled.contains("workspaceResources"));
    assert!(!bundled.contains("contentBase64"));
    assert!(!bundled.contains("Always confirm the source of truth."));

    // The deployed tree no longer has the authored agent directory.
    std::fs::remove_dir_all(Path::new(&compiled.app_root).join("agent")).unwrap();
    let staged = std::fs::read_to_string(
        Path::new(&compiled.result.paths.compile_directory_path)
            .join("workspace-resources")
            .join(ROOT_COMPILED_AGENT_NODE_ID)
            .join("skills/research/references/playbook.md"),
    )
    .unwrap();
    assert_eq!(staged, "Always confirm the source of truth.\n");
}
