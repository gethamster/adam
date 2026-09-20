//! Hook resolution (`runtime/resolve-hook.ts`).

use adam_compiler::manifest::CompiledHookDefinition;
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{
    create_resolved_module_source_ref, describe, load_resolved_module_export,
};
use crate::types::ResolvedHookDefinition;

/// Resolves one compiled authored hook into a runtime-owned definition with live handlers.
pub fn resolve_hook_definition(
    definition: &CompiledHookDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedHookDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "hook")?;
    match export {
        Export::Hook(hook) => Ok(ResolvedHookDefinition {
            slug: definition.slug.clone(),
            definition: hook,
            source,
        }),
        other => Err(ResolveAgentError::at(
            format!(
                "Failed to attach hook handlers from \"{}\": {}",
                definition.logical_path,
                describe(
                    "hook",
                    &source,
                    &format!("to return a hook definition (found {})", other.kind())
                )
            ),
            &definition.logical_path,
            &definition.source_id,
        )),
    }
}
