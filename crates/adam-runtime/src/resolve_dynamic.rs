//! Dynamic resolver resolution (`runtime/resolve-dynamic-{tool,skill,instructions,subagent,connection}.ts`).

use std::sync::Arc;

use adam_compiler::manifest::{
    CompiledDynamicConnectionDefinition, CompiledDynamicInstructionsDefinition,
    CompiledDynamicSkillDefinition, CompiledDynamicSubagentDefinition,
    CompiledDynamicToolDefinition,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;
use adam_definitions::source_ref::ModuleSourceRef;

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{
    create_resolved_module_source_ref, describe, load_resolved_module_export,
};
use crate::types::{
    ResolvedDynamicConnectionResolver, ResolvedDynamicInstructionsResolver,
    ResolvedDynamicSkillResolver, ResolvedDynamicSubagentDefinition, ResolvedDynamicToolResolver,
};

fn failure(
    prefix: &str,
    logical_path: &str,
    source_id: &str,
    message: String,
) -> ResolveAgentError {
    ResolveAgentError::at(
        format!("{prefix} \"{logical_path}\": {message}"),
        logical_path,
        source_id,
    )
}

/// Resolves a loaded dynamic tool value into the runtime resolver shape
/// (`resolveLoadedDynamicToolDefinition`).
pub fn resolve_loaded_dynamic_tool_definition(
    value: Export,
    slug: &str,
    source: &ModuleSourceRef,
    extension_namespace: Option<&str>,
    rebind_missing_callbacks: bool,
) -> Result<ResolvedDynamicToolResolver, String> {
    let definition = match value {
        Export::DynamicTools(definition) => definition,
        _ => {
            return Err(describe(
                "dynamic tool",
                source,
                "to be created by dynamic!()",
            ));
        }
    };
    Ok(ResolvedDynamicToolResolver {
        slug: slug.to_string(),
        rebind_missing_callbacks: rebind_missing_callbacks || definition.rebind_missing_callbacks,
        definition,
        extension_namespace: extension_namespace.map(str::to_string),
        source: source.clone(),
    })
}

pub fn resolve_dynamic_tool_definition(
    definition: &CompiledDynamicToolDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedDynamicToolResolver, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "dynamic-tool")?;
    resolve_loaded_dynamic_tool_definition(
        export,
        &definition.slug,
        &source,
        definition.extension_namespace.as_deref(),
        definition.rebind_missing_callbacks == Some(true),
    )
    .map_err(|message| {
        failure(
            "Failed to resolve dynamic tool from",
            &definition.logical_path,
            &definition.source_id,
            message,
        )
    })
}

pub fn resolve_dynamic_skill_definition(
    definition: &CompiledDynamicSkillDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedDynamicSkillResolver, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "dynamic-skill")?;
    let resolved = match export {
        Export::DynamicSkills(resolver) => resolver,
        _ => {
            return Err(failure(
                "Failed to resolve dynamic skill from",
                &definition.logical_path,
                &definition.source_id,
                describe("dynamic skill", &source, "to provide a dynamic evaluator"),
            ));
        }
    };
    Ok(ResolvedDynamicSkillResolver {
        slug: definition.slug.clone(),
        definition: resolved,
        extension_namespace: definition.extension_namespace.clone(),
        source,
    })
}

pub fn resolve_dynamic_instructions_definition(
    definition: &CompiledDynamicInstructionsDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedDynamicInstructionsResolver, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "dynamic-instructions")?;
    let resolved = match export {
        Export::DynamicInstructions(resolver) => resolver,
        _ => {
            return Err(failure(
                "Failed to resolve dynamic instructions from",
                &definition.logical_path,
                &definition.source_id,
                describe(
                    "dynamic instructions",
                    &source,
                    "to provide a dynamic evaluator",
                ),
            ));
        }
    };
    Ok(ResolvedDynamicInstructionsResolver {
        slug: definition.slug.clone(),
        definition: resolved,
        source,
    })
}

pub fn resolve_dynamic_connection_definition(
    definition: &CompiledDynamicConnectionDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedDynamicConnectionResolver, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "dynamic connection")?;
    let resolved = match export {
        Export::DynamicConnections(resolver) => resolver,
        _ => {
            return Err(failure(
                "Failed to resolve dynamic connection from",
                &definition.logical_path,
                &definition.source_id,
                describe("dynamic connection", &source, "to be created by dynamic!()"),
            ));
        }
    };
    Ok(ResolvedDynamicConnectionResolver {
        slug: definition.slug.clone(),
        definition: resolved,
        extension_namespace: definition.extension_namespace.clone(),
        source,
    })
}

pub fn resolve_dynamic_subagent_definition(
    definition: &CompiledDynamicSubagentDefinition,
    module_map: &CompiledModuleMap,
    node_id: &str,
) -> Result<ResolvedDynamicSubagentDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export =
        load_resolved_module_export(module_map, Some(node_id), &source, "dynamic subagent")?;
    normalize_resolved_dynamic_subagent_definition(definition, export).map_err(|message| {
        failure(
            "Failed to resolve dynamic subagent from",
            &definition.logical_path,
            &definition.source_id,
            message,
        )
    })
}

/// Validates a loaded dynamic subagent export (`normalizeResolvedDynamicSubagentDefinition`).
pub fn normalize_resolved_dynamic_subagent_definition(
    definition: &CompiledDynamicSubagentDefinition,
    export: Export,
) -> Result<ResolvedDynamicSubagentDefinition, String> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let message = describe("dynamic subagent", &source, "to be created by dynamic!()");
    let resolved = match export {
        Export::Subagent(adam_definitions::subagent::SubagentExport::Dynamic {
            definition,
            ..
        }) => definition,
        _ => return Err(message),
    };
    Ok(ResolvedDynamicSubagentDefinition {
        definition: Arc::clone(&resolved),
        source,
    })
}

#[cfg(test)]
#[path = "resolve_dynamic_tests.rs"]
mod tests;
