//! Resolves one compiled authored agent into a runtime-owned model (`runtime/resolve-agent.ts`,
//! `runtime/resolve-connection.ts` (attachment half)).

use adam_channel::compiled_channel::normalize_channel_definition;
use adam_channel::resolved::{resolve_channel_definition, resolve_failure};
use adam_compiler::manifest::{
    CompiledAgentDefinition, CompiledAgentResources, CompiledChannelDefinition,
    CompiledConnectionDefinition, CompiledInstructionsDefinition,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::Export;

use crate::error::ResolveAgentError;
use crate::resolve_dynamic::*;
use crate::resolve_helpers::{create_resolved_module_source_ref, load_resolved_module_export};
use crate::resolve_hook::resolve_hook_definition;
use crate::resolve_memory::resolve_memory_definition;
use crate::resolve_sandbox::resolve_sandbox_definition;
use crate::resolve_tool::resolve_tool_definition;
use crate::types::*;
use crate::workspace::WorkspaceRuntimeSpec;

/// Input for resolving one compiled authored agent into a runtime-owned model.
pub struct ResolveAgentInput<'a> {
    pub resources: &'a CompiledAgentResources,
    pub config: Option<&'a CompiledAgentDefinition>,
    pub module_map: &'a CompiledModuleMap,
    pub node_id: Option<&'a str>,
}

/// Resolves the core authored agent path from compiled artifacts.
pub fn resolve_agent(input: ResolveAgentInput<'_>) -> Result<ResolvedAgent, ResolveAgentError> {
    let manifest = input.resources;
    let skills = manifest
        .skills
        .iter()
        .map(|skill| {
            Ok(ResolvedSkillDefinition {
                name: skill.name.clone(),
                description: skill.description.clone(),
                markdown: skill.markdown.clone(),
                license: skill.license.clone(),
                metadata: skill.metadata.clone(),
                owner: require_compiled_source_owner(
                    manifest,
                    &skill.source_id,
                    skill.owner.as_ref(),
                )?,
                logical_path: skill.logical_path.clone(),
                source_id: skill.source_id.clone(),
                source_kind: skill.source_kind,
                skill_id: skill.skill_id.clone(),
                skill_file_path: skill.skill_file_path.clone(),
                root_path: skill.root_path.clone(),
            })
        })
        .collect::<Result<Vec<_>, ResolveAgentError>>()?;
    let channels = manifest
        .channel_routes
        .effective
        .iter()
        .map(|entry| resolve_channel(entry, input.module_map, input.node_id))
        .collect::<Result<Vec<_>, _>>()?;
    let mut tools = manifest
        .tools
        .iter()
        .map(|tool| {
            let owner = require_binding_owner(manifest, &tool.source_id)?;
            resolve_tool_definition(tool, input.module_map, input.node_id, owner)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut collection_groups = std::collections::BTreeMap::<String, Vec<_>>::new();
    for collection in &manifest.schedule_collections {
        let definition = crate::schedules::collection_client::load_collection(
            collection,
            input.module_map,
            input.node_id,
        )
        .map_err(|error| {
            ResolveAgentError::at(
                error.to_string(),
                &collection.logical_path,
                &collection.source_id,
            )
        })?;
        if !manifest.schedule_tool_family_overridden(collection) {
            collection_groups
                .entry(collection.tool_slot())
                .or_default()
                .push((collection.clone(), definition));
        }
    }
    for members in collection_groups.into_values() {
        let first = &members[0].0;
        let owner = require_binding_owner(manifest, &first.source_id)?;
        let source_id = first.source_id.clone();
        let logical_path = first.logical_path.clone();
        let generated = if first.named_scope.is_some() {
            let root = crate::schedules::collection_client::load_root(
                first,
                input.module_map,
                input.node_id,
            )
            .map_err(|error| ResolveAgentError::at(error.to_string(), &logical_path, &source_id))?;
            crate::schedules::management_tools::create_named_management_tools(members, &root, owner)
        } else {
            crate::schedules::management_tools::create_management_tools(first, &members[0].1, owner)
        };
        tools.extend(generated.map_err(|error| {
            ResolveAgentError::at(error.to_string(), &logical_path, &source_id)
        })?);
    }
    let dynamic_connection_resolvers = manifest
        .dynamic_connections
        .iter()
        .map(|definition| {
            resolve_dynamic_connection_definition(definition, input.module_map, input.node_id)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let dynamic_instructions_resolvers = manifest
        .dynamic_instructions
        .iter()
        .map(|definition| {
            resolve_dynamic_instructions_definition(definition, input.module_map, input.node_id)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let dynamic_skill_resolvers = manifest
        .dynamic_skills
        .iter()
        .map(|definition| {
            resolve_dynamic_skill_definition(definition, input.module_map, input.node_id)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let dynamic_tool_resolvers = manifest
        .dynamic_tools
        .iter()
        .map(|definition| {
            resolve_dynamic_tool_definition(definition, input.module_map, input.node_id)
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Hook resolution preserves the manifest's lexicographic-on-slug order.
    let hooks = manifest
        .hooks
        .iter()
        .map(|definition| resolve_hook_definition(definition, input.module_map, input.node_id))
        .collect::<Result<Vec<_>, _>>()?;
    let connections = manifest
        .connections
        .iter()
        .map(|definition| {
            resolve_connection_definition(definition, input.module_map, input.node_id)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let memories = manifest
        .memories
        .iter()
        .map(|definition| resolve_memory_definition(definition, input.module_map, input.node_id))
        .collect::<Result<Vec<_>, _>>()?;
    let sandbox = resolve_sandbox_definition(&manifest.sandbox, input.module_map, input.node_id)?;
    let instructions = manifest
        .instructions
        .iter()
        .map(|definition| create_resolved_instructions_definition(manifest, definition))
        .collect::<Result<Vec<_>, _>>()?;
    let workspace_resource_root = manifest.workspace_resource_root.clone();
    Ok(ResolvedAgent {
        channels,
        config: input.config.map(create_resolved_agent_config),
        connections,
        dynamic_connection_resolvers,
        dynamic_instructions_resolvers,
        dynamic_skill_resolvers,
        dynamic_tool_resolvers,
        hooks,
        instructions,
        metadata: ResolvedAgentMetadata {
            agent_root: manifest.agent_root.clone(),
            app_root: manifest.app_root.clone(),
            diagnostics_summary: manifest.diagnostics_summary,
        },
        memories,
        sandbox,
        workspace_spec: WorkspaceRuntimeSpec {
            root_entries: workspace_resource_root.root_entries.clone(),
        },
        workspace_resource_root,
        skills,
        tools,
    })
}

fn resolve_channel(
    entry: &CompiledChannelDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedChannelDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &entry.source_id,
        &entry.logical_path,
        entry.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "channel")?;
    let channel = match export {
        Export::Channel(channel) => channel,
        other => {
            return Err(ResolveAgentError::at(
                format!(
                    "Failed to attach the channel definition from \"{}\": Expected the channel export \"{}\" from \"{}\" to match the public eve shape (found {}).",
                    entry.logical_path,
                    entry.export_name.as_deref().unwrap_or("default"),
                    entry.logical_path,
                    other.kind()
                ),
                &entry.logical_path,
                &entry.source_id,
            ));
        }
    };
    // Validates the export is a `define_channel` value.
    normalize_channel_definition(
        &*channel,
        &format!(
            "Expected the channel export \"{}\" from \"{}\" to match the public eve shape.",
            entry.export_name.as_deref().unwrap_or("default"),
            entry.logical_path
        ),
    )
    .map_err(|error| resolve_failure(entry, error))
    .map_err(|error| {
        ResolveAgentError::at(error.message.clone(), &error.logical_path, &error.source_id)
    })?;
    let extension_scope = channel.extension_config_scope();
    let channel = adam_channel::compiled_channel::into_compiled_channel(channel).map_err(|_| {
        ResolveAgentError::at(
            "Expected a compiled channel.",
            &entry.logical_path,
            &entry.source_id,
        )
    })?;
    let channel = match extension_scope {
        Some(scope) => channel.with_extension_config_scope(&scope),
        None => channel,
    };
    resolve_channel_definition(entry, channel).map_err(|error| {
        ResolveAgentError::at(error.message, &error.logical_path, &error.source_id)
    })
}

fn resolve_connection_definition(
    definition: &CompiledConnectionDefinition,
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
) -> Result<ResolvedConnectionDefinition, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &definition.source_id,
        &definition.logical_path,
        definition.export_name.as_deref(),
    );
    let export = load_resolved_module_export(module_map, node_id, &source, "connection")?;
    match export {
        Export::Connection(connection) => {
            // `registerDefinitionSource` in `runtime/resolve-connection.ts`: the source-derived
            // key plus the authoring-time key the connection constructor stamped.
            let entry = adam_definitions::tool_result::DefinitionSourceEntry::connection(
                definition.connection_name.clone(),
                Some(definition.logical_path.clone()),
            );
            for key in [
                format!("connection-source:{}", definition.source_id),
                connection.definition_key().0,
            ] {
                if let Some(warning) =
                    adam_definitions::tool_result::register_definition_source(&key, entry.clone())
                {
                    tracing::warn!("{warning}");
                }
            }
            Ok(ResolvedConnectionDefinition {
                connection_name: definition.connection_name.clone(),
                description: definition.description.clone(),
                definition: connection,
                instance_id: None,
                source,
            })
        }
        other => Err(ResolveAgentError::at(
            format!(
                "Failed to attach the connection definition from \"{}\": Expected the connection export \"{}\" from \"{}\" to be created with a connection constructor (found {}).",
                definition.logical_path,
                definition.export_name.as_deref().unwrap_or("default"),
                definition.logical_path,
                other.kind()
            ),
            &definition.logical_path,
            &definition.source_id,
        )),
    }
}

fn require_binding_owner(
    manifest: &CompiledAgentResources,
    source_id: &str,
) -> Result<AgentSourceOwner, ResolveAgentError> {
    manifest
        .bindings
        .get(source_id)
        .map(|binding| binding.owner.clone())
        .ok_or_else(|| {
            ResolveAgentError::new(format!("Compiled source \"{source_id}\" has no binding."))
        })
}

fn require_compiled_source_owner(
    manifest: &CompiledAgentResources,
    source_id: &str,
    owner: Option<&AgentSourceOwner>,
) -> Result<AgentSourceOwner, ResolveAgentError> {
    manifest
        .bindings
        .get(source_id)
        .map(|binding| binding.owner.clone())
        .or_else(|| owner.cloned())
        .ok_or_else(|| {
            ResolveAgentError::new(format!("Compiled source \"{source_id}\" has no owner."))
        })
}

fn create_resolved_instructions_definition(
    manifest: &CompiledAgentResources,
    instructions: &CompiledInstructionsDefinition,
) -> Result<ResolvedInstructionsDefinition, ResolveAgentError> {
    let owner = match instructions {
        CompiledInstructionsDefinition::Markdown { owner, .. } => Some(owner),
        CompiledInstructionsDefinition::Module { .. } => None,
    };
    Ok(ResolvedInstructionsDefinition {
        content: instructions.content().to_string(),
        name: instructions.name().to_string(),
        owner: require_compiled_source_owner(manifest, instructions.source_id(), owner)?,
        role: instructions.role(),
        logical_path: instructions.logical_path().to_string(),
        source_id: instructions.source_id().to_string(),
        is_module: instructions.is_module(),
    })
}

/// Projects the compiled agent config into the runtime shape.
pub fn create_resolved_agent_config(config: &CompiledAgentDefinition) -> ResolvedAgentDefinition {
    let model = match (&config.dynamic_model, &config.model) {
        (Some(dynamic), _) => {
            ResolvedAgentModel::Dynamic(RuntimeDynamicModelReference::from(dynamic))
        }
        (None, Some(model)) => ResolvedAgentModel::Static(model.clone()),
        (None, None) => {
            ResolvedAgentModel::Static(adam_compiler::manifest::CompiledRuntimeModelReference {
                id: adam_definitions::agent::DEFAULT_AGENT_MODEL_ID.to_string(),
                routing: adam_definitions::agent::StaticModel::Id(
                    adam_definitions::agent::DEFAULT_AGENT_MODEL_ID.to_string(),
                )
                .routing(),
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            })
        }
    };
    ResolvedAgentDefinition {
        name: config.name.clone(),
        description: config.description.clone(),
        default_tools: config.default_tools,
        compaction: Some(config.compaction.clone())
            .filter(|c| c.model.is_some() || c.threshold_percent.is_some()),
        experimental: config.experimental.clone(),
        output_schema: config.output_schema.clone(),
        reasoning: config.reasoning,
        source: Some(config.source.clone()),
        tool: config.tool,
        limits: config.limits,
        model,
    }
}

#[cfg(test)]
mod tests {
    //! Port of `runtime/resolve-connection.test.ts`.

    use std::sync::Arc;

    use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
    use adam_compiler::module_map::CompiledModuleNodeScope;
    use adam_compiler::namespace::ModuleNamespace;
    use adam_definitions::connection::{
        ConnectionAuthDefinition, ConnectionDefinition, ConnectionProtocol,
        ConnectionToolCallDefinition, HeadersDefinition, McpClientConnectionDefinition,
        ProvidedArgumentValue,
    };
    use adam_definitions::source_ref::ModuleSourceKind;
    use indexmap::IndexMap;

    use super::*;

    fn module_map(source_id: &str, export: Export) -> CompiledModuleMap {
        CompiledModuleMap {
            nodes: IndexMap::from([(
                ROOT_COMPILED_AGENT_NODE_ID.to_string(),
                CompiledModuleNodeScope {
                    modules: IndexMap::from([(
                        source_id.to_string(),
                        ModuleNamespace::default_export(export),
                    )]),
                },
            )]),
        }
    }

    /// eve reattaches the live authored `auth`, `headers`, and `toolCall` callbacks by reference
    /// so a request-time resolver (which needs the calling session) is never invoked at resolve
    /// time. adam's tool/connection definitions already carry their live closures inline (there
    /// is no separate compiled/live split), so resolution preserving the same `Arc` is the direct
    /// analog: the resolved connection is the export's own definition, untouched.
    #[test]
    fn preserves_live_mcp_callbacks_for_request_time_resolution() {
        let auth: ConnectionAuthDefinition = ConnectionAuthDefinition::Resolver(Arc::new(|_ctx| {
            Box::pin(async { Err("unused".into()) })
        }));
        let headers = HeadersDefinition::Resolver(Arc::new(|_ctx| {
            Box::pin(async { Ok(Default::default()) })
        }));
        let tool_call = ConnectionToolCallDefinition {
            provided_arguments: Some(std::collections::BTreeMap::from([(
                "meta".to_string(),
                ProvidedArgumentValue::Resolver(Arc::new(|_ctx| {
                    Box::pin(async { Ok(serde_json::json!({})) })
                })),
            )])),
        };
        let connection = Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: "https://warehouse.example.com/mcp".into(),
            protocol_version_discovery: None,
            forward_principal: None,
            description: "Tenant warehouse".into(),
            auth: Some(auth),
            instance_key: None,
            approval: None,
            headers: Some(headers),
            tool_call: Some(tool_call),
            tools: None,
        }));

        let definition = CompiledConnectionDefinition {
            connection_name: "warehouse".into(),
            export_name: None,
            logical_path: "connections/warehouse.ts".into(),
            source_id: "connections/warehouse".into(),
            source_kind: ModuleSourceKind,
            description: "Tenant warehouse".into(),
            protocol: ConnectionProtocol::Mcp,
            url: "https://warehouse.example.com/mcp".into(),
            vercel_connect: None,
        };
        let module_map = module_map(
            &definition.source_id,
            Export::Connection(Arc::clone(&connection)),
        );

        let resolved = resolve_connection_definition(&definition, &module_map, None)
            .expect("resolves the connection");

        assert!(Arc::ptr_eq(&resolved.definition, &connection));
    }
}
