//! Shared helpers for the per-primitive normalizers (`compiler/normalize-helpers.ts`).

use adam_definitions::Export;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::ProjectSource;

use crate::error::CompileResult;
use crate::loader::{AuthoredModuleLoader, BindingNamespaceLoader};
use crate::model_catalog::ModelCatalog;
use crate::module_lifecycle::NodeModuleEvaluationContext;
use crate::namespace::ModuleNamespace;
use crate::source_graph::{AgentModuleBinding, AgentSourceOwner, AgentSourceRegistry};

/// Anything that can load a selected binding's namespace by source id.
pub trait NamespaceLoader {
    fn load_namespace(&self, source_id: &str) -> CompileResult<ModuleNamespace>;
}

impl NamespaceLoader for BindingNamespaceLoader<'_> {
    fn load_namespace(&self, source_id: &str) -> CompileResult<ModuleNamespace> {
        self.load(source_id)
    }
}

impl NamespaceLoader for NodeModuleEvaluationContext<'_> {
    fn load_namespace(&self, source_id: &str) -> CompileResult<ModuleNamespace> {
        NodeModuleEvaluationContext::load_namespace(self, source_id)
    }
}

/// Shared compile-time environment threaded through every normalize step (`ManifestCompileContext`
/// plus the pieces eve reaches through module imports).
pub struct CompileEnvironment<'a> {
    /// The framework registry; composes at the `framework-default` layer.
    pub framework_registry: &'a AgentSourceRegistry,
    /// Application registries (in-memory compiles, tests).
    pub source_registries: Vec<&'a AgentSourceRegistry>,
    pub model_catalog: &'a dyn ModelCatalog,
    pub authored_loader: &'a dyn AuthoredModuleLoader,
    /// Project reads (sandbox source hashing, workspace member resolution).
    pub project_source: &'a dyn ProjectSource,
    pub grammar: &'a ModuleGrammar,
}

impl<'a> CompileEnvironment<'a> {
    /// Every registry, framework first (eve's `registries` list).
    pub fn registries(&self) -> Vec<&'a AgentSourceRegistry> {
        let mut registries = vec![self.framework_registry];
        registries.extend(self.source_registries.iter().copied());
        registries
    }
}

/// Options for compiling one module-backed definition.
pub struct ModuleBackedDefinitionLoadOptions<'a> {
    pub binding: &'a AgentModuleBinding,
    pub load_namespace: &'a dyn NamespaceLoader,
}

/// Options for compiling one source that may be module- or resource-backed.
pub struct SourceDefinitionCompileOptions<'a> {
    pub binding: Option<&'a AgentModuleBinding>,
    pub load_namespace: Option<&'a dyn NamespaceLoader>,
    pub owner: &'a AgentSourceOwner,
}

pub fn require_module_backed_definition_load_options<'a>(
    options: &SourceDefinitionCompileOptions<'a>,
    logical_path: &str,
) -> CompileResult<ModuleBackedDefinitionLoadOptions<'a>> {
    match (options.binding, options.load_namespace) {
        (Some(binding), Some(load_namespace)) => Ok(ModuleBackedDefinitionLoadOptions {
            binding,
            load_namespace,
        }),
        _ => Err(compile_err!(
            "Module-backed source \"{logical_path}\" requires a compiled binding."
        )),
    }
}

pub struct LoadModuleBackedDefinitionInput<'a> {
    pub binding: &'a AgentModuleBinding,
    pub display_path: Option<&'a str>,
    pub kind: &'a str,
    pub load_namespace: &'a dyn NamespaceLoader,
    pub source: &'a ModuleSourceRef,
}

/// Loads one authored module's selected export, running its factory. `Ok(None)` means the
/// namespace has no such export (eve's `undefined`); the caller reports the shape error.
pub fn load_module_backed_definition(
    input: LoadModuleBackedDefinitionInput<'_>,
) -> CompileResult<Option<Export>> {
    if input.binding.logical_path != input.source.logical_path {
        return Err(compile_err!(
            "Compiled binding \"{}\" targets \"{}\", not \"{}\".",
            input.source.source_id,
            input.binding.logical_path,
            input.source.logical_path
        ));
    }
    let namespace = input
        .load_namespace
        .load_namespace(&input.source.source_id)?;
    match namespace.selected(input.source) {
        None => Ok(None),
        Some(Ok(export)) => Ok(Some(export)),
        Some(Err(error)) => Err(compile_err!(
            "Failed to execute the {} export \"{}\" from \"{}\": {error}",
            input.kind,
            input.source.export_name.as_deref().unwrap_or("default"),
            input.display_path.unwrap_or(&input.source.logical_path)
        )),
    }
}

/// `Expected the <kind> export "<name>" from "<path>" to match the public eve shape.`
pub fn shape_message(kind: &str, source: &ModuleSourceRef) -> String {
    format!(
        "Expected the {kind} export \"{}\" from \"{}\" to match the public eve shape.",
        source.export_name.as_deref().unwrap_or("default"),
        source.logical_path
    )
}

/// Strips the `$schema` key from a serialized JSON Schema (`serializeInputSchema`).
pub fn serialize_schema(schema: &adam_protocol::JsonObject) -> adam_protocol::JsonObject {
    schema
        .iter()
        .filter(|(key, _)| key.as_str() != "$schema")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Event names in a resolver's declaration order.
pub fn event_names<R>(definition: &adam_definitions::dynamic::DynamicDefinition<R>) -> Vec<String> {
    definition
        .event_names()
        .into_iter()
        .map(str::to_string)
        .collect()
}
