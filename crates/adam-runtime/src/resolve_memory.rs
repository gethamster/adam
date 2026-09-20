//! Memory resolution (`runtime/resolve-memory.ts`).

use adam_compiler::manifest::CompiledMemoryDefinition;
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{create_resolved_module_source_ref, load_resolved_module_export};
use crate::types::ResolvedMemoryDefinition;

pub fn resolve_memory_definition(
    compiled: &CompiledMemoryDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedMemoryDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &compiled.source_id,
        &compiled.logical_path,
        compiled.export_name.as_deref(),
    );
    match load_resolved_module_export(module_map, node_id, &source, "memory")? {
        Export::Memory(definition) => Ok(ResolvedMemoryDefinition {
            definition,
            description: compiled.description.clone(),
            slot: compiled.slot.clone(),
            visibility: compiled.visibility,
            source,
        }),
        _ => Err(ResolveAgentError::at(
            format!(
                "Failed to resolve memory from \"{}\": Expected the memory export \"{}\" from \"{}\" to be created with define_memory().",
                compiled.logical_path,
                compiled.export_name.as_deref().unwrap_or("default"),
                compiled.logical_path
            ),
            &compiled.logical_path,
            &compiled.source_id,
        )),
    }
}
