//! Module-map lookups shared by every per-primitive resolver (`runtime/resolve-helpers.ts`).

use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;
use adam_definitions::source_ref::{ModuleSourceKind, ModuleSourceRef};

use crate::error::ResolveAgentError;

/// Builds the resolved source ref block shared by every module-backed resolver.
pub fn create_resolved_module_source_ref(
    source_id: &str,
    logical_path: &str,
    export_name: Option<&str>,
) -> ModuleSourceRef {
    ModuleSourceRef {
        source_kind: ModuleSourceKind,
        logical_path: logical_path.to_string(),
        source_id: source_id.to_string(),
        export_name: export_name.map(str::to_string),
    }
}

/// Looks up a compiled module namespace for one node and returns the materialized export the
/// compiled definition references.
pub fn load_resolved_module_export(
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
    source: &ModuleSourceRef,
    kind_label: &str,
) -> Result<Export, ResolveAgentError> {
    let resolved_node_id = node_id.unwrap_or(ROOT_COMPILED_AGENT_NODE_ID);
    let missing = || {
        ResolveAgentError::at(
            format!(
                "Missing compiled module namespace for {kind_label} source \"{}\" in node \"{resolved_node_id}\".",
                source.source_id
            ),
            &source.logical_path,
            &source.source_id,
        )
    };
    let namespace = module_map
        .nodes
        .get(resolved_node_id)
        .and_then(|scope| scope.modules.get(&source.source_id))
        .ok_or_else(missing)?;
    let export = namespace.selected(source).ok_or_else(|| {
        ResolveAgentError::at(
            format!(
                "Expected the {kind_label} module \"{}\" to export \"{}\".",
                source.logical_path,
                source.export_name.as_deref().unwrap_or("default")
            ),
            &source.logical_path,
            &source.source_id,
        )
    })?;
    export.map_err(|error| {
        ResolveAgentError::at(
            format!(
                "Failed to load the {kind_label} export \"{}\" from \"{}\": {error}",
                source.export_name.as_deref().unwrap_or("default"),
                source.logical_path
            ),
            &source.logical_path,
            &source.source_id,
        )
    })
}

/// `Expected the <kind> export "<name>" from "<path>" <predicate>.`
pub fn describe(kind: &str, source: &ModuleSourceRef, predicate: &str) -> String {
    format!(
        "Expected the {kind} export \"{}\" from \"{}\" {predicate}.",
        source.export_name.as_deref().unwrap_or("default"),
        source.logical_path
    )
}
