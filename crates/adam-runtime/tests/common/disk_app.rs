//! A scenario app compiled to disk: eve's `createAppRoot` plus `compileAgent`, read back through a
//! disk [`RuntimeCompiledArtifactsSource`].
//!
//! The app's files live in a memory project (discovery reads it), each authored module's default
//! export is served by a map loader keyed by its source path (adam links modules into the binary
//! instead of importing them), and `compile_agent_in_workspace` writes the artifacts into a
//! temporary app root. The runtime session rebuilds the disk module map from the same linked
//! modules ([`LinkedModuleMapLoader`]), as the dev host does.

use std::collections::HashMap;
use std::sync::Arc;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::{
    CompileAgentFailure, CompileAgentResult, compile_agent_in_workspace,
};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::manifest::CompiledAgentManifest;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::module_map::{CompiledModuleMap, create_programmatic_compiled_module_map};
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_definitions::{BoxError, Export};
use adam_discover::path;
use adam_discover::testing::{
    MemoryAgentProject, MemoryAgentProjectInput, build_memory_agent_project,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{ModuleMapLoader, RuntimeSession};

/// Builds disk module maps from the linked modules (the dev host's loader).
pub struct LinkedModuleMapLoader(pub HashMap<String, ModuleNamespace>);

impl ModuleMapLoader for LinkedModuleMapLoader {
    fn load(
        &self,
        manifest: &CompiledAgentManifest,
        _app_root: &str,
    ) -> Result<CompiledModuleMap, BoxError> {
        let mut loader = MapAuthoredModuleLoader::new();
        for (source_path, namespace) in &self.0 {
            loader.insert(source_path.clone(), namespace.clone());
        }
        let framework = super::framework_registry();
        create_programmatic_compiled_module_map(manifest, &[&framework], &loader)
            .map_err(|error| -> BoxError { error.to_string().into() })
    }
}

/// eve's `createAppRoot(..., { packageName })` plus the authored modules it wrote.
pub struct App {
    dir: tempfile::TempDir,
    package_name: String,
    pub files: Vec<(String, String)>,
    modules: HashMap<String, ModuleNamespace>,
}

impl App {
    pub fn new(package_name: &str) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            package_name: package_name.into(),
            files: Vec::new(),
            modules: HashMap::new(),
        }
    }

    /// An agent-root relative file whose content matters to discovery (markdown).
    pub fn file(mut self, logical_path: &str, content: &str) -> Self {
        self.files.push((logical_path.into(), content.into()));
        self
    }

    /// An agent-root relative module whose default export is `export`.
    pub fn module(mut self, logical_path: &str, export: Export) -> Self {
        self.files.push((logical_path.into(), String::new()));
        self.modules
            .insert(logical_path.into(), ModuleNamespace::default_export(export));
        self
    }

    /// Replaces a linked module's export (an authored edit followed by a rebuild).
    pub fn relink(&mut self, logical_path: &str, export: Export) {
        self.modules
            .insert(logical_path.into(), ModuleNamespace::default_export(export));
    }

    pub fn app_root(&self) -> String {
        self.dir.path().to_str().unwrap().to_string()
    }

    pub fn project(&self) -> MemoryAgentProject {
        build_memory_agent_project(
            MemoryAgentProjectInput::default()
                .package_name(self.package_name.clone())
                .agent_files(self.files.clone()),
        )
    }

    /// Modules keyed by absolute source path under the memory project's agent root.
    pub fn linked(&self) -> HashMap<String, ModuleNamespace> {
        let project = self.project();
        self.modules
            .iter()
            .map(|(logical_path, namespace)| {
                (
                    path::join2(&project.agent_root, logical_path),
                    namespace.clone(),
                )
            })
            .collect()
    }

    // The compiler's own `CompileAgentFailure` is large by design (see `adam-compiler`'s lib).
    #[allow(clippy::result_large_err)]
    pub fn try_compile(&self) -> Result<CompileAgentResult, CompileAgentFailure> {
        let project = self.project();
        let framework = super::framework_registry();
        let catalog = BuiltInModelCatalog::new();
        let mut loader = MapAuthoredModuleLoader::new();
        for (source_path, namespace) in self.linked() {
            loader.insert(source_path, namespace);
        }
        let env = CompileEnvironment {
            framework_registry: &framework,
            source_registries: vec![],
            model_catalog: &catalog,
            authored_loader: &loader,
            project_source: &project.source,
            grammar: &project.grammar,
        };
        compile_agent_in_workspace(
            &env,
            &project.app_root,
            CompilerArtifactLocations {
                published_root: path::join2(&project.app_root, ".adam"),
                write_root: format!("{}/.adam", self.app_root()),
            },
        )
    }

    pub fn compile(&self) -> CompileAgentResult {
        self.try_compile()
            .unwrap_or_else(|error| panic!("compile failed: {error}"))
    }

    pub fn source(&self) -> RuntimeCompiledArtifactsSource {
        RuntimeCompiledArtifactsSource::disk(self.app_root())
    }

    /// A runtime session that rebuilds this app's disk module maps from its linked modules.
    pub fn session(&self) -> Arc<RuntimeSession> {
        let session = RuntimeSession::new("disk-app-test");
        session.set_module_map_loader(Arc::new(LinkedModuleMapLoader(self.linked())));
        session
    }
}
