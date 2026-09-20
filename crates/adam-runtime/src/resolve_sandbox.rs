//! Sandbox resolution (`runtime/resolve-sandbox.ts`).

use adam_compiler::manifest::CompiledSandboxDefinition;
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;
use adam_definitions::sandbox::SandboxDefinition;

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{
    create_resolved_module_source_ref, describe, load_resolved_module_export,
};
use crate::types::ResolvedSandboxDefinition;

/// Resolves one compiled sandbox entry into a runtime-owned definition with live `backend`,
/// `bootstrap` and `on_session` handlers. A parent-selecting sandbox carries no handlers.
pub fn resolve_sandbox_definition(
    definition: &CompiledSandboxDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedSandboxDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let inherits_parent = definition.inherits_parent == Some(true);
    let own = if inherits_parent {
        None
    } else {
        match load_resolved_module_export(module_map, node_id, &source, "sandbox")? {
            Export::Sandbox(sandbox) => match &*sandbox {
                SandboxDefinition::Own(own) => Some(own.clone()),
                SandboxDefinition::Parent(_) => None,
            },
            other => {
                return Err(ResolveAgentError::at(
                    format!(
                        "Failed to attach the sandbox lifecycle handlers from \"{}\": {}",
                        definition.logical_path,
                        describe(
                            "sandbox",
                            &source,
                            &format!("to return a sandbox definition (found {})", other.kind())
                        )
                    ),
                    &definition.logical_path,
                    &definition.source_id,
                ));
            }
        }
    };
    Ok(ResolvedSandboxDefinition {
        backend: own.as_ref().and_then(|own| own.backend.clone()),
        bootstrap: own.as_ref().and_then(|own| own.bootstrap.clone()),
        on_session: own.as_ref().and_then(|own| own.on_session.clone()),
        description: definition.description.clone(),
        inherits_parent,
        revalidation_key: definition.revalidation_key.clone(),
        source_hash: Some(definition.source_hash.clone()),
        source,
    })
}
