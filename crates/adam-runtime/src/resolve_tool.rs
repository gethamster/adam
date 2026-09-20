//! Tool resolution (`runtime/resolve-tool.ts`).

use std::sync::Arc;

use adam_compiler::manifest::CompiledToolDefinition;
use adam_compiler::module_map::CompiledModuleMap;
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::Export;

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{
    create_resolved_module_source_ref, describe, load_resolved_module_export,
};
use crate::types::ResolvedToolDefinition;

/// Resolves one compiled authored tool into a runtime-owned definition with live callbacks
/// reattached from the linked module. A tool without an executor is surfaced without a
/// definition.
pub fn resolve_tool_definition(
    definition: &CompiledToolDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
    owner: AgentSourceOwner,
) -> Result<ResolvedToolDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    if !definition.has_execute {
        return Ok(ResolvedToolDefinition {
            name: definition.name.clone(),
            description: definition.description.clone(),
            definition: None,
            compiled: Arc::new(definition.clone()),
            owner,
            source,
        });
    }
    let export = load_resolved_module_export(module_map, node_id, &source, "tool")?;
    let tool = match export {
        Export::Tool(tool) => tool,
        other => {
            return Err(ResolveAgentError::at(
                format!(
                    "Failed to attach the tool execute function from \"{}\": {}",
                    definition.logical_path,
                    describe(
                        "tool",
                        &source,
                        &format!("to return a tool definition (found {})", other.kind())
                    )
                ),
                &definition.logical_path,
                &definition.source_id,
            ));
        }
    };
    if !tool.has_execute() {
        return Err(ResolveAgentError::at(
            format!(
                "Failed to attach the tool execute function from \"{}\": {}",
                definition.logical_path,
                describe("tool", &source, "to provide an execute function")
            ),
            &definition.logical_path,
            &definition.source_id,
        ));
    }
    Ok(ResolvedToolDefinition {
        name: definition.name.clone(),
        description: definition.description.clone(),
        definition: Some(tool),
        compiled: Arc::new(definition.clone()),
        owner,
        source,
    })
}
