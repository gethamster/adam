//! The in-binary compile step (`<bin> adam-compile`): freezes the compiled manifest under
//! `.adam/` from the linked constructors.

use std::collections::BTreeMap;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::{
    CompileAgentFailure, CompileAgentResult, compile_agent, compile_agent_in_workspace,
};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_definitions::link::LinkedManifest;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::DiskProjectSource;

use crate::channels::framework_channel_export;
use crate::link::LinkedLoader;

/// The module grammar for a linked manifest: Rust slots plus the recorded extension packages.
pub fn linked_grammar(manifest: &LinkedManifest) -> ModuleGrammar {
    let packages: BTreeMap<String, String> = manifest
        .packages
        .iter()
        .map(|(name, root)| ((*name).to_string(), (*root).to_string()))
        .collect();
    ModuleGrammar::rust_with_packages(packages)
}

/// Runs discovery from `start_path`, compiles against the linked constructors and writes the
/// artifacts under `<app_root>/.adam`.
pub fn compile_linked(
    manifest: &LinkedManifest,
    start_path: &str,
) -> Result<CompileAgentResult, CompileAgentFailure> {
    with_linked_environment(manifest, start_path, |env| compile_agent(env, start_path))
}

/// [`compile_linked`] into a caller-owned workspace (`compileAgentInWorkspace`): artifacts are
/// written under `artifact_locations.write_root`, and the compile metadata records paths under
/// `published_root`. Used for isolated build directories.
pub fn compile_linked_in_workspace(
    manifest: &LinkedManifest,
    start_path: &str,
    artifact_locations: CompilerArtifactLocations,
) -> Result<CompileAgentResult, CompileAgentFailure> {
    with_linked_environment(manifest, start_path, |env| {
        compile_agent_in_workspace(env, start_path, artifact_locations)
    })
}

fn with_linked_environment(
    manifest: &LinkedManifest,
    start_path: &str,
    compile: impl FnOnce(&CompileEnvironment<'_>) -> Result<CompileAgentResult, CompileAgentFailure>,
) -> Result<CompileAgentResult, CompileAgentFailure> {
    let grammar = linked_grammar(manifest);
    let framework_registry =
        adam_tools::framework_registry(grammar.primary_extension, &framework_channel_export)?;
    let loader = LinkedLoader::new(manifest);
    let project_source = DiskProjectSource;
    let discovered = adam_discover::project::resolve_discovery_project(
        adam_discover::DiscoverContext::new(&project_source, &grammar),
        start_path,
    )
    .map_err(adam_compiler::error::CompileError::from)?;
    let catalog = BuiltInModelCatalog::for_app_root(&discovered.app_root);
    let env = CompileEnvironment {
        framework_registry: &framework_registry,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &project_source,
        grammar: &grammar,
    };
    compile(&env)
}
