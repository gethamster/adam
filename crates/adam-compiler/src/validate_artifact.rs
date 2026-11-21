//! Invariants the serialized shape cannot express (`compiler/validate-artifact.ts`).

use std::collections::{HashMap, HashSet};

use adam_definitions::schedule_collection::ScheduleToolExposure;
use indexmap::IndexMap;

use crate::channel_route_plan::{methods_overlap, normalize_route_pattern, route_patterns_overlap};
use crate::error::CompileResult;
use crate::host_inventory::HOST_HTTP_INVENTORY;
use crate::manifest::{
    CompiledAgentDefinition, CompiledAgentManifest, CompiledAgentResources,
    CompiledChannelDefinition, CompiledScheduleCollectionDefinition, CompiledSubagentNode,
    ROOT_COMPILED_AGENT_NODE_ID,
};
use crate::module_map::{CompiledModuleMap, collect_runtime_module_bindings_for_manifest};
use crate::source_graph::{
    AgentSourceBacking, AgentSourceCompositionEntry, AgentSourceOwner, CompiledModuleBinding,
};

fn fail<T>(message: impl std::fmt::Display) -> CompileResult<T> {
    Err(compile_err!("Invalid compiled eve artifact: {message}."))
}

/// Validates invariants that cannot be expressed by the serialized shape.
pub fn validate_compiled_agent_manifest(manifest: &CompiledAgentManifest) -> CompileResult<()> {
    let mut nodes: IndexMap<&str, &CompiledAgentResources> = IndexMap::new();
    nodes.insert(ROOT_COMPILED_AGENT_NODE_ID, &manifest.node.resources);
    for subagent in &manifest.subagents {
        if nodes.contains_key(subagent.node_id.as_str()) {
            return fail(format!(
                "subagent node id \"{}\" is duplicated",
                subagent.node_id
            ));
        }
        nodes.insert(&subagent.node_id, subagent.resources());
        validate_subagent_record(subagent)?;
    }
    validate_subagent_tree(manifest, &nodes)?;

    validate_compiled_agent_resources(
        &manifest.node.resources,
        Some(&manifest.node.config),
        &ResourceValidationOptions {
            active_resource_source_ids: manifest
                .subagents
                .iter()
                .filter(|node| node.parent_node_id == ROOT_COMPILED_AGENT_NODE_ID)
                .map(|node| node.source_id.clone())
                .collect(),
            ..Default::default()
        },
    )?;
    for subagent in &manifest.subagents {
        validate_compiled_agent_resources(
            subagent.resources(),
            subagent.config(),
            &ResourceValidationOptions {
                additional_module_sources: subagent
                    .config_resolver()
                    .map(|resolver| {
                        vec![(resolver.logical_path.clone(), resolver.source_id.clone())]
                    })
                    .unwrap_or_default(),
                active_resource_source_ids: manifest
                    .subagents
                    .iter()
                    .filter(|node| node.parent_node_id == subagent.node_id)
                    .map(|node| node.source_id.clone())
                    .collect(),
                allow_unknown_resource_winners: false,
            },
        )?;
    }

    for (node_id, node) in &nodes {
        let mut identities: Vec<(String, &str)> = node
            .tools
            .iter()
            .map(|tool| (tool.name.clone(), "tool"))
            .collect();
        identities.extend(
            schedule_tool_names(node)
                .into_iter()
                .map(|name| (name, "schedule management tool")),
        );
        identities.extend(
            node.remote_agents
                .iter()
                .map(|agent| (agent.name.clone(), "remote agent")),
        );
        identities.extend(
            manifest
                .subagents
                .iter()
                .filter(|agent| agent.parent_node_id == *node_id)
                .map(|agent| (agent.name.clone(), "local agent")),
        );
        validate_unique_identities(&identities, "tool and subagent public name")?;
    }
    Ok(())
}

fn validate_subagent_tree(
    manifest: &CompiledAgentManifest,
    nodes: &IndexMap<&str, &CompiledAgentResources>,
) -> CompileResult<()> {
    let parent_by_node_id: HashMap<&str, &str> = manifest
        .subagents
        .iter()
        .map(|subagent| (subagent.node_id.as_str(), subagent.parent_node_id.as_str()))
        .collect();
    for subagent in &manifest.subagents {
        if !nodes.contains_key(subagent.parent_node_id.as_str()) {
            return fail(format!(
                "subagent node \"{}\" has missing parent \"{}\"",
                subagent.node_id, subagent.parent_node_id
            ));
        }
        let mut lineage: HashSet<&str> = HashSet::new();
        let mut node_id = subagent.node_id.as_str();
        while node_id != ROOT_COMPILED_AGENT_NODE_ID {
            if !lineage.insert(node_id) {
                return fail(format!(
                    "subagent graph contains a cycle at node \"{node_id}\""
                ));
            }
            let Some(parent) = parent_by_node_id.get(node_id) else {
                return fail(format!(
                    "subagent node \"{}\" is not reachable from the root",
                    subagent.node_id
                ));
            };
            node_id = parent;
        }
    }
    Ok(())
}

/// Validates exact module-map parity with the manifest's required binding tables.
pub fn validate_compiled_module_map(
    manifest: &CompiledAgentManifest,
    module_map: &CompiledModuleMap,
) -> CompileResult<()> {
    let mut expected: IndexMap<String, HashSet<String>> = IndexMap::new();
    expected.insert(
        ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        collect_runtime_module_bindings_for_manifest(&manifest.node.resources)?
            .into_iter()
            .map(|entry| entry.source_id)
            .collect(),
    );
    for subagent in &manifest.subagents {
        expected.insert(
            subagent.node_id.clone(),
            collect_runtime_module_bindings_for_manifest(subagent.resources())?
                .into_iter()
                .map(|entry| entry.source_id)
                .collect(),
        );
    }
    let actual_node_ids: Vec<&String> = module_map.nodes.keys().collect();
    if actual_node_ids.len() != expected.len()
        || actual_node_ids
            .iter()
            .any(|node_id| !expected.contains_key(*node_id))
    {
        return fail("compiled module map node set does not match the manifest");
    }
    for (node_id, source_ids) in &expected {
        let Some(actual) = module_map.nodes.get(node_id) else {
            return fail(format!("compiled module map node \"{node_id}\" is missing"));
        };
        let actual_source_ids: Vec<&String> = actual.modules.keys().collect();
        if actual_source_ids.len() != source_ids.len()
            || actual_source_ids.iter().any(|id| !source_ids.contains(*id))
        {
            return fail(format!(
                "compiled module map sources for node \"{node_id}\" do not match its bindings"
            ));
        }
    }
    for (node_id, resources) in
        std::iter::once((ROOT_COMPILED_AGENT_NODE_ID, &manifest.node.resources)).chain(
            manifest
                .subagents
                .iter()
                .map(|node| (node.node_id.as_str(), node.resources())),
        )
    {
        let scope = &module_map.nodes[node_id];
        for collection in &resources.schedule_collections {
            let Some(namespace) = scope.modules.get(&collection.source_id) else {
                return fail(format!(
                    "schedule collection source {:?} is absent from node {:?}",
                    collection.source_id, node_id
                ));
            };
            let selected = collection.export_name.as_deref().unwrap_or("default");
            if namespace.get(selected).is_none() {
                return fail(format!(
                    "schedule collection source {:?} has no export {:?}",
                    collection.source_id, selected
                ));
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub struct ResourceValidationOptions {
    /// `(logical_path, source_id)` pairs of module sources referenced outside the node payload.
    pub additional_module_sources: Vec<(String, String)>,
    pub active_resource_source_ids: Vec<String>,
    pub allow_unknown_resource_winners: bool,
}

/// Validates one node's bindings, composition, and route-plan integrity.
pub fn validate_compiled_agent_resources(
    node: &CompiledAgentResources,
    config: Option<&CompiledAgentDefinition>,
    options: &ResourceValidationOptions,
) -> CompileResult<()> {
    validate_unique_identities(
        &node
            .tools
            .iter()
            .map(|e| (e.name.clone(), "tool"))
            .collect::<Vec<_>>(),
        "tool name",
    )?;
    validate_unique_identities(
        &node
            .dynamic_tools
            .iter()
            .map(|e| (e.slug.clone(), "dynamic tool"))
            .collect::<Vec<_>>(),
        "dynamic tool slug",
    )?;
    validate_unique_identities(
        &node
            .skills
            .iter()
            .map(|e| (e.name.clone(), "skill"))
            .collect::<Vec<_>>(),
        "skill name",
    )?;
    validate_unique_identities(
        &node
            .dynamic_skills
            .iter()
            .map(|e| (e.slug.clone(), "dynamic skill"))
            .collect::<Vec<_>>(),
        "dynamic skill slug",
    )?;
    validate_unique_identities(
        &node
            .instructions
            .iter()
            .map(|e| (e.name().to_string(), "instructions"))
            .collect::<Vec<_>>(),
        "instructions name",
    )?;
    validate_unique_identities(
        &node
            .dynamic_instructions
            .iter()
            .map(|e| (e.slug.clone(), "dynamic instructions"))
            .collect::<Vec<_>>(),
        "dynamic instructions slug",
    )?;
    validate_unique_identities(
        &node
            .connections
            .iter()
            .map(|e| (e.connection_name.clone(), "connection"))
            .collect::<Vec<_>>(),
        "connection name",
    )?;
    validate_unique_identities(
        &node
            .dynamic_connections
            .iter()
            .map(|e| (e.slug.clone(), "dynamic connection"))
            .collect::<Vec<_>>(),
        "dynamic connection slug",
    )?;
    validate_unique_identities(
        &node
            .hooks
            .iter()
            .map(|e| (e.slug.clone(), "hook"))
            .collect::<Vec<_>>(),
        "hook slug",
    )?;
    validate_unique_identities(
        &node
            .memories
            .iter()
            .map(|e| (e.slot.clone(), "memory"))
            .collect::<Vec<_>>(),
        "memory slot",
    )?;
    validate_unique_identities(
        &node
            .schedules
            .iter()
            .map(|e| (e.name.clone(), "schedule"))
            .collect::<Vec<_>>(),
        "schedule name",
    )?;

    validate_schedule_collections(node)?;

    let mut referenced = collect_referenced_module_sources(node, config)?;
    for (logical_path, source_id) in &options.additional_module_sources {
        referenced.insert(source_id.clone(), logical_path.clone());
    }
    for (source_id, logical_path) in &referenced {
        let Some(binding) = node.bindings.get(source_id) else {
            return fail(format!(
                "module source \"{source_id}\" has no compiled binding"
            ));
        };
        validate_binding(source_id, logical_path, binding)?;
    }
    for source_id in node.bindings.keys() {
        if !referenced.contains_key(source_id) {
            return fail(format!(
                "compiled binding \"{source_id}\" is not referenced by its node manifest"
            ));
        }
    }
    validate_programmatic_binding_dependencies(&node.bindings)?;

    let mut active_source_ids: HashSet<String> = referenced.keys().cloned().collect();
    active_source_ids.extend(collect_active_resource_source_ids(node));
    active_source_ids.extend(
        node.remote_agents
            .iter()
            .map(|remote| remote.source_id.clone()),
    );
    active_source_ids.extend(options.active_resource_source_ids.iter().cloned());
    let mut disabled_source_ids: HashSet<String> = HashSet::new();
    for entry in &node.source_composition.entries {
        match entry {
            AgentSourceCompositionEntry::Disabled { source } => {
                if !disabled_source_ids.insert(source.source_id.clone()) {
                    return fail(format!(
                        "disabled composition source \"{}\" is duplicated",
                        source.source_id
                    ));
                }
                if node.bindings.contains_key(&source.source_id) {
                    return fail(format!(
                        "disabled source \"{}\" retains an active binding",
                        source.source_id
                    ));
                }
            }
            AgentSourceCompositionEntry::Shadowed {
                source,
                winner_source_id,
            } => {
                let winner_disabled_later = node
                    .source_composition
                    .entries
                    .iter()
                    .any(|candidate| matches!(candidate, AgentSourceCompositionEntry::Disabled { source } if source.source_id == *winner_source_id));
                if !active_source_ids.contains(winner_source_id)
                    && !disabled_source_ids.contains(winner_source_id)
                    && !winner_disabled_later
                    && !options.allow_unknown_resource_winners
                {
                    return fail(format!(
                        "shadowed source \"{}\" has dangling winner \"{winner_source_id}\"",
                        source.source_id
                    ));
                }
            }
        }
    }
    validate_channel_route_plan(node)?;
    for remote in &node.remote_agents {
        validate_binding(&remote.source_id, &remote.logical_path, &remote.binding)?;
        if remote.parent_node_id.is_empty() {
            return fail(format!(
                "remote agent \"{}\" has no parent",
                remote.source_id
            ));
        }
    }
    Ok(())
}

fn validate_subagent_record(subagent: &CompiledSubagentNode) -> CompileResult<()> {
    if subagent.name == "agent" {
        return fail("subagent name \"agent\" is reserved for the built-in root-copy target");
    }
    if subagent.backing.source_path.is_empty() {
        return fail(format!(
            "subagent \"{}\" has no physical resource backing",
            subagent.node_id
        ));
    }
    if subagent.parent_node_id.is_empty() {
        return fail(format!("subagent \"{}\" has no parent", subagent.node_id));
    }
    if let Some(resolver) = subagent.config_resolver() {
        let Some(binding) = subagent.resources().bindings.get(&resolver.source_id) else {
            return fail(format!(
                "dynamic subagent \"{}\" config resolver has no binding",
                subagent.node_id
            ));
        };
        validate_binding(&resolver.source_id, &resolver.logical_path, binding)?;
    }
    Ok(())
}

/// Counts a coherent source/root family once, retaining cross-source name collisions.
fn schedule_tool_names(node: &CompiledAgentResources) -> Vec<String> {
    let mut seen = HashSet::new();
    node.schedule_collections
        .iter()
        .filter(|collection| {
            !node.schedule_tool_family_overridden(collection)
                && seen.insert((collection.source_id.clone(), collection.tool_slot()))
        })
        .flat_map(CompiledScheduleCollectionDefinition::generated_tool_names)
        .collect()
}

fn collection_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value.split('/').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        })
}

fn coherent_named_siblings(
    a: &CompiledScheduleCollectionDefinition,
    b: &CompiledScheduleCollectionDefinition,
) -> bool {
    matches!((&a.named_scope, &b.named_scope), (Some(left), Some(right)) if left.definition == right.definition)
        && a.source_id == b.source_id
        && a.logical_path == b.logical_path
        && a.export_name == b.export_name
        && a.provider_kind == b.provider_kind
        && a.input_schema == b.input_schema
        && a.tool == b.tool
}

fn validate_schedule_collections(node: &CompiledAgentResources) -> CompileResult<()> {
    validate_unique_identities(
        &node
            .schedule_collections
            .iter()
            .map(|collection| (collection.name.clone(), "schedule collection"))
            .collect::<Vec<_>>(),
        "schedule collection ID",
    )?;
    let mut public_names: Vec<_> = node
        .tools
        .iter()
        .map(|tool| (tool.name.clone(), "tool"))
        .collect();
    public_names.extend(
        node.remote_agents
            .iter()
            .map(|agent| (agent.name.clone(), "remote agent")),
    );
    let mut sources: HashMap<&str, &CompiledScheduleCollectionDefinition> = HashMap::new();
    let mut families: HashMap<String, &CompiledScheduleCollectionDefinition> = HashMap::new();
    let mut scopes = HashSet::new();
    for collection in &node.schedule_collections {
        let valid_id = if let Some(scope) = &collection.named_scope {
            if !collection_id(&scope.definition)
                || scope.name.is_empty()
                || scope.name.len() > 64
                || scope.name == "__proto__"
                || !scope
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                return fail("schedule named-scope selector is invalid");
            }
            if !scopes.insert((&collection.source_id, &scope.name)) {
                return fail("schedule named scope is duplicated within its source");
            }
            collection_id(&collection.name)
                || collection.name == format!("{}/{}", scope.definition, scope.name)
        } else {
            collection_id(&collection.name)
        };
        if !valid_id {
            return fail(format!(
                "schedule collection ID {:?} is invalid",
                collection.name
            ));
        }
        if collection.tool == ScheduleToolExposure::Deferred {
            return fail("deferred schedule management tools are not supported");
        }
        if collection.provider_kind.trim().is_empty() {
            return fail("schedule collection provider kind is empty");
        }
        if let Some(prior) = sources.insert(&collection.source_id, collection)
            && !coherent_named_siblings(prior, collection)
        {
            return fail(format!(
                "schedule collection source {:?} is duplicated or has inconsistent named siblings",
                collection.source_id
            ));
        }
        let slot = collection.tool_slot();
        if let Some(prior) = families.insert(slot.clone(), collection)
            && !coherent_named_siblings(prior, collection)
        {
            return fail(format!(
                "schedule tool family {slot:?}, including {slot}__create, has conflicting source or root identity"
            ));
        }
        if node
            .schedules
            .iter()
            .any(|schedule| schedule.source_id == collection.source_id)
        {
            return fail("a schedule source cannot be both static and a dynamic collection");
        }
        let Some(binding) = node.bindings.get(&collection.source_id) else {
            return fail(format!(
                "schedule collection source {:?} has no compiled binding",
                collection.source_id
            ));
        };
        validate_binding(&collection.source_id, &collection.logical_path, binding)?;
        if !binding.usage.runtime_entry {
            return fail(format!(
                "schedule collection source {:?} is not a runtime entry",
                collection.source_id
            ));
        }
        if collection
            .export_name
            .as_ref()
            .is_some_and(|name| name.is_empty())
        {
            return fail("schedule collection export name is empty");
        }
    }
    public_names.extend(
        schedule_tool_names(node)
            .into_iter()
            .map(|name| (name, "schedule management tool")),
    );
    validate_unique_identities(&public_names, "tool and schedule management public name")
}

fn validate_binding(
    source_id: &str,
    logical_path: &str,
    binding: &CompiledModuleBinding,
) -> CompileResult<()> {
    if !binding.usage.compile && !binding.usage.runtime_entry {
        return fail(format!(
            "compiled binding \"{source_id}\" has no compile or runtime usage"
        ));
    }
    if binding.logical_path != logical_path {
        return fail(format!(
            "compiled binding \"{source_id}\" targets \"{}\", not \"{logical_path}\"",
            binding.logical_path
        ));
    }
    if matches!(binding.owner, AgentSourceOwner::Extension { .. })
        && matches!(
            &binding.backing,
            AgentSourceBacking::Filesystem {
                extension_scope: None,
                ..
            }
        )
    {
        return fail(format!(
            "extension-owned filesystem binding \"{source_id}\" has no extension scope"
        ));
    }
    Ok(())
}

fn validate_programmatic_binding_dependencies(
    bindings: &IndexMap<String, CompiledModuleBinding>,
) -> CompileResult<()> {
    fn visit(
        source_id: &str,
        bindings: &IndexMap<String, CompiledModuleBinding>,
        visiting: &mut Vec<String>,
        visited: &mut HashSet<String>,
    ) -> CompileResult<()> {
        if visited.contains(source_id) {
            return Ok(());
        }
        if visiting.iter().any(|id| id == source_id) {
            return fail(format!(
                "programmatic binding dependency cycle includes \"{source_id}\""
            ));
        }
        let Some(binding) = bindings.get(source_id) else {
            return fail(format!(
                "programmatic binding dependency \"{source_id}\" is missing"
            ));
        };
        visiting.push(source_id.to_string());
        if let AgentSourceBacking::Programmatic { dependencies, .. } = &binding.backing {
            for (alias, dependency_source_id) in dependencies.iter().flatten() {
                if alias.trim().is_empty() {
                    return fail(format!(
                        "programmatic binding \"{source_id}\" has an empty dependency alias"
                    ));
                }
                let Some(dependency) = bindings.get(dependency_source_id) else {
                    return fail(format!(
                        "programmatic binding \"{source_id}\" depends on missing binding \"{dependency_source_id}\""
                    ));
                };
                if binding.usage.runtime_entry && !dependency.usage.runtime_entry {
                    return fail(format!(
                        "runtime binding \"{source_id}\" depends on non-runtime binding \"{dependency_source_id}\""
                    ));
                }
                visit(dependency_source_id, bindings, visiting, visited)?;
            }
        }
        visiting.pop();
        visited.insert(source_id.to_string());
        Ok(())
    }
    let mut visited = HashSet::new();
    for source_id in bindings.keys() {
        visit(source_id, bindings, &mut Vec::new(), &mut visited)?;
    }
    Ok(())
}

fn collect_referenced_module_sources(
    node: &CompiledAgentResources,
    config: Option<&CompiledAgentDefinition>,
) -> CompileResult<IndexMap<String, String>> {
    let mut sources: IndexMap<String, String> = IndexMap::new();
    let mut add = |source_id: &str, logical_path: &str| -> CompileResult<()> {
        if let Some(existing) = sources.get(source_id)
            && existing != logical_path
        {
            return fail(format!(
                "module source \"{source_id}\" is referenced with two logical paths"
            ));
        }
        sources.insert(source_id.to_string(), logical_path.to_string());
        Ok(())
    };
    if let Some(config) = config {
        add(&config.source.source_id, &config.source.logical_path)?;
        if let Some(source) = config.model.as_ref().and_then(|m| m.source.as_ref()) {
            add(&source.source_id, &source.logical_path)?;
        }
        if let Some(dynamic) = &config.dynamic_model {
            add(&dynamic.source_id, &dynamic.logical_path)?;
        }
    }
    for route in &node.channel_routes.effective {
        add(&route.source_id, &route.logical_path)?;
    }
    for route in &node.channel_routes.shadowed {
        if !route.source.backing.is_resource() {
            add(&route.source.source_id, &route.source.logical_path)?;
        }
    }
    for value in &node.connections {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.dynamic_connections {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.tools {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.dynamic_instructions {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.dynamic_skills {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.dynamic_tools {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.hooks {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.memories {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in node.instructions.iter().filter(|v| v.is_module()) {
        add(value.source_id(), value.logical_path())?;
    }
    for value in node.skills.iter().filter(|v| v.is_module()) {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in node.schedules.iter().filter(|v| v.is_module()) {
        add(&value.source_id, &value.logical_path)?;
    }
    for value in &node.schedule_collections {
        add(&value.source_id, &value.logical_path)?;
    }
    add(&node.sandbox.source_id, &node.sandbox.logical_path)?;
    for mount in &node.extension_mounts {
        add(&mount.mount_source_id, &mount.mount_logical_path)?;
    }
    // Instrumentation providers are not modeled as their own `CompiledAgentResources` list (see
    // `ProjectedModuleKind::Instrumentation` in `normalize_manifest.rs`): a selected candidate
    // only ever contributes a runtime-entry binding. `adam::serve::instrumentation_exports` reads
    // those bindings back by logical-path prefix, so treat every `instrumentation/` binding as
    // referenced here the same way, rather than failing this as an orphaned binding.
    for (source_id, binding) in &node.bindings {
        if binding.logical_path.starts_with("instrumentation/") {
            add(source_id, &binding.logical_path)?;
        }
    }
    Ok(sources)
}

fn collect_active_resource_source_ids(node: &CompiledAgentResources) -> Vec<String> {
    let mut ids: Vec<String> = node
        .instructions
        .iter()
        .filter(|v| !v.is_module())
        .map(|v| v.source_id().to_string())
        .collect();
    ids.extend(
        node.skills
            .iter()
            .filter(|v| !v.is_module())
            .map(|v| v.source_id.clone()),
    );
    ids.extend(
        node.schedules
            .iter()
            .filter(|v| !v.is_module())
            .map(|v| v.source_id.clone()),
    );
    ids.extend(node.sandbox_workspaces.iter().map(|v| v.source_id.clone()));
    ids
}

fn validate_channel_route_plan(node: &CompiledAgentResources) -> CompileResult<()> {
    let mut effective_keys: HashSet<String> = HashSet::new();
    let mut effective_source_ids: HashSet<&str> = HashSet::new();
    for route in &node.channel_routes.effective {
        let key = route_identity(route);
        if !effective_keys.insert(key.clone()) {
            return fail(format!("effective channel route \"{key}\" is duplicated"));
        }
        effective_source_ids.insert(&route.source_id);
        if !node.bindings.contains_key(&route.source_id) {
            return fail(format!(
                "effective channel route source \"{}\" has no binding",
                route.source_id
            ));
        }
        if HOST_HTTP_INVENTORY.iter().any(|host| {
            methods_overlap(route.method.as_str(), host.method.as_str())
                && route_patterns_overlap(&route.url_path, host.path)
        }) {
            return fail(format!(
                "effective route {} {} overlaps reserved host route",
                route.method.as_str(),
                route.url_path
            ));
        }
    }
    for route in &node.channel_routes.shadowed {
        if !effective_source_ids.contains(route.winner_source_id.as_str()) {
            return fail(format!(
                "shadowed channel route has dangling winner \"{}\"",
                route.winner_source_id
            ));
        }
    }
    let mut preflight_keys: HashSet<String> = HashSet::new();
    for preflight in &node.channel_routes.preflight {
        let key = normalize_route_pattern(&preflight.url_path);
        if !preflight_keys.insert(key.clone()) {
            return fail(format!("generated preflight \"{key}\" is duplicated"));
        }
        if preflight.source_ids.is_empty() {
            return fail(format!("generated preflight \"{key}\" has no causes"));
        }
        for source_id in &preflight.source_ids {
            let cause = node.channel_routes.effective.iter().find(|route| {
                route.source_id == *source_id
                    && route.cors.is_some()
                    && route.method.as_str() != "WEBSOCKET"
                    && route_patterns_overlap(&route.url_path, &preflight.url_path)
            });
            if cause.is_none() {
                return fail(format!(
                    "generated preflight \"{key}\" has invalid cause \"{source_id}\""
                ));
            }
        }
    }
    Ok(())
}

fn route_identity(route: &CompiledChannelDefinition) -> String {
    format!(
        "{} {}",
        route.method.as_str(),
        normalize_route_pattern(&route.url_path)
    )
}

fn validate_unique_identities(entries: &[(String, &str)], label: &str) -> CompileResult<()> {
    let mut seen: HashMap<&str, &str> = HashMap::new();
    for (identity, kind) in entries {
        if let Some(existing) = seen.get(identity.as_str()) {
            return fail(format!(
                "{label} \"{identity}\" is shared by {existing} and {kind}"
            ));
        }
        seen.insert(identity, kind);
    }
    Ok(())
}
