//! Dynamic resolver resolution (`runtime/resolve-dynamic-{tool,skill,instructions,subagent,connection}.ts`).

use std::sync::Arc;

use adam_compiler::manifest::{
    CompiledDynamicConnectionDefinition, CompiledDynamicInstructionsDefinition,
    CompiledDynamicSkillDefinition, CompiledDynamicSubagentDefinition,
    CompiledDynamicToolDefinition,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_definitions::Export;
use adam_definitions::dynamic::{DynamicDefinition, DynamicEvent};
use adam_definitions::source_ref::ModuleSourceRef;

use crate::error::ResolveAgentError;
use crate::resolve_helpers::{
    create_resolved_module_source_ref, describe, load_resolved_module_export,
};
use crate::types::{
    ResolvedDynamicConnectionResolver, ResolvedDynamicInstructionsResolver,
    ResolvedDynamicSkillResolver, ResolvedDynamicSubagentDefinition, ResolvedDynamicToolResolver,
};

/// Validates that every compiled event name has a live handler on the definition.
fn require_handlers<R>(
    definition: &DynamicDefinition<R>,
    event_names: &[String],
    kind: &str,
    source: &ModuleSourceRef,
) -> Result<(), String> {
    for event_name in event_names {
        let Some(event) = DynamicEvent::parse(event_name) else {
            return Err(describe(
                kind,
                source,
                &format!("to provide a handler for event \"{event_name}\""),
            ));
        };
        if !definition.events.contains_key(&event) {
            return Err(describe(
                kind,
                source,
                &format!("to provide a handler for event \"{event_name}\""),
            ));
        }
    }
    Ok(())
}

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
    event_names: Option<&[String]>,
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
    let event_names: Vec<String> = match event_names {
        Some(names) => names.to_vec(),
        None => definition
            .event_names()
            .iter()
            .map(|n| n.to_string())
            .collect(),
    };
    require_handlers(&definition, &event_names, "dynamic tool", source)?;
    Ok(ResolvedDynamicToolResolver {
        slug: slug.to_string(),
        event_names,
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
        Some(&definition.event_names),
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
                describe("dynamic skill", &source, "to provide an events object"),
            ));
        }
    };
    require_handlers(&resolved, &definition.event_names, "dynamic skill", &source).map_err(
        |message| {
            failure(
                "Failed to resolve dynamic skill from",
                &definition.logical_path,
                &definition.source_id,
                message,
            )
        },
    )?;
    Ok(ResolvedDynamicSkillResolver {
        slug: definition.slug.clone(),
        event_names: definition.event_names.clone(),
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
                    "to provide an events object",
                ),
            ));
        }
    };
    require_handlers(
        &resolved,
        &definition.event_names,
        "dynamic instructions",
        &source,
    )
    .map_err(|message| {
        failure(
            "Failed to resolve dynamic instructions from",
            &definition.logical_path,
            &definition.source_id,
            message,
        )
    })?;
    Ok(ResolvedDynamicInstructionsResolver {
        slug: definition.slug.clone(),
        event_names: definition.event_names.clone(),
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
    require_handlers(
        &resolved,
        &definition.event_names,
        "dynamic connection",
        &source,
    )
    .map_err(|message| {
        failure(
            "Failed to resolve dynamic connection from",
            &definition.logical_path,
            &definition.source_id,
            message,
        )
    })?;
    Ok(ResolvedDynamicConnectionResolver {
        slug: definition.slug.clone(),
        event_names: definition.event_names.clone(),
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
    let message = describe(
        "dynamic subagent",
        &source,
        "to provide dynamic!({ events })",
    );
    let resolved = match export {
        Export::Subagent(adam_definitions::subagent::SubagentExport::Dynamic {
            definition,
            ..
        }) => definition,
        _ => return Err(message),
    };
    for event_name in &definition.event_names {
        let Some(event) = DynamicEvent::parse(event_name) else {
            return Err(message);
        };
        if !resolved.events.contains_key(&event) {
            return Err(message);
        }
    }
    Ok(ResolvedDynamicSubagentDefinition {
        event_names: definition.event_names.clone(),
        definition: Arc::clone(&resolved),
        source,
    })
}

#[cfg(test)]
#[path = "resolve_dynamic_tests.rs"]
mod tests;
