//! Helpers shared by the manifest compiler (`compiler/normalize-manifest-helpers.ts`).

use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::diagnostics::DiscoverDiagnosticsSummary;
use adam_discover::extensions::{mount_ref_namespace, package_state_namespace};
use adam_discover::manifest::{AgentSourceManifest, LocalSubagentSourceRef};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::path;

use crate::error::CompileResult;
use crate::manifest::{
    CompiledAgentDefinition, CompiledExtensionMount, CompiledRemoteAgentNode, CompiledSubagentNode,
    ROOT_COMPILED_AGENT_NODE_ID, ResourceBacking, ResourceBackingKind,
};
use crate::normalize_subagent::NormalizedRemoteSubagent;
use crate::source_graph::{
    AgentModuleCandidate, AgentSourceOwner, AgentSourceRegistry, CompiledModuleBinding,
    ComposedAgentModuleCandidates, canonical_source_slot,
};

pub fn assert_root_only_config(
    config: &CompiledAgentDefinition,
    is_root: bool,
    agent_id: &str,
) -> CompileResult<()> {
    if is_root {
        return Ok(());
    }
    if config
        .experimental
        .as_ref()
        .and_then(|e| e.workflow.as_ref())
        .and_then(|w| w.world.as_ref())
        .is_some()
    {
        return Err(compile_err!(
            "Workflow world configuration is only supported on the root agent config. Remove \"experimental.workflow.world\" from \"{agent_id}\"."
        ));
    }
    Ok(())
}

pub fn assert_application_overlay_can_apply_to_all_nodes(
    logical_paths: &[String],
) -> CompileResult<()> {
    for logical_path in logical_paths {
        let slot = canonical_source_slot(logical_path)?;
        if slot == "agent"
            || slot.starts_with("channels/")
            || slot.starts_with("schedules/")
            || slot.starts_with("subagents/")
            || slot.starts_with("extensions/")
        {
            return Err(compile_err!(
                "Application programmatic source registered for all local nodes cannot declare \"{logical_path}\"."
            ));
        }
    }
    Ok(())
}

pub fn assert_unique_registry_ids(registries: &[&AgentSourceRegistry]) -> CompileResult<()> {
    let mut ids: Vec<&str> = Vec::new();
    for registry in registries {
        for source_id in registry.sources.keys() {
            if ids.contains(&source_id.as_str()) {
                return Err(compile_err!(
                    "Programmatic agent source id \"{source_id}\" is registered more than once."
                ));
            }
            ids.push(source_id);
        }
    }
    Ok(())
}

pub fn assert_root_owned_special_tool(
    candidate: &AgentModuleCandidate,
    label: &str,
) -> CompileResult<()> {
    if candidate.node_id != ROOT_COMPILED_AGENT_NODE_ID {
        return Err(compile_err!(
            "{label} can only be enabled on the root agent."
        ));
    }
    assert_non_extension_special_tool(candidate, label)
}

pub fn assert_non_extension_special_tool(
    candidate: &AgentModuleCandidate,
    label: &str,
) -> CompileResult<()> {
    if matches!(candidate.owner, AgentSourceOwner::Extension { .. }) {
        return Err(compile_err!(
            "{label} cannot be configured by an extension source."
        ));
    }
    Ok(())
}

/// Stamps the mount namespace onto a definition produced by an extension-owned source.
pub fn extension_namespace_for(owner: &AgentSourceOwner) -> Option<String> {
    match owner {
        AgentSourceOwner::Extension { namespace, .. } => Some(namespace.clone()),
        _ => None,
    }
}

pub fn assert_unique_by<T>(
    values: &[T],
    identity: impl Fn(&T) -> &str,
    label: &str,
) -> CompileResult<()> {
    let mut seen: Vec<&str> = Vec::new();
    for value in values {
        let key = identity(value);
        if seen.contains(&key) {
            return Err(compile_err!(
                "Compiled {label} \"{key}\" is declared more than once."
            ));
        }
        seen.push(key);
    }
    Ok(())
}

pub fn with_diagnostics_summary(
    mut subagents: Vec<CompiledSubagentNode>,
    summary: DiscoverDiagnosticsSummary,
) -> Vec<CompiledSubagentNode> {
    for subagent in &mut subagents {
        subagent.resources_mut().diagnostics_summary = summary;
    }
    subagents
}

pub fn expect_subagent_description(
    config: &CompiledAgentDefinition,
    source: &LocalSubagentSourceRef,
) -> CompileResult<String> {
    match &config.description {
        Some(description) if !description.trim().is_empty() => Ok(description.clone()),
        _ => Err(compile_err!(
            "Subagent \"{}\" must define a non-empty description.",
            source.logical_path
        )),
    }
}

pub struct CreateCompiledRemoteAgentInput<'a> {
    pub binding: &'a CompiledModuleBinding,
    pub definition: &'a NormalizedRemoteSubagent,
    pub node_id: &'a str,
    pub owner: &'a AgentSourceOwner,
    pub parent_node_id: &'a str,
    pub source: &'a LocalSubagentSourceRef,
    pub source_ref: &'a ModuleSourceRef,
    pub grammar: &'a ModuleGrammar,
}

pub fn create_compiled_remote_agent(
    input: CreateCompiledRemoteAgentInput<'_>,
) -> CompiledRemoteAgentNode {
    let is_module_file = input
        .grammar
        .module_extensions
        .iter()
        .any(|extension| input.source.logical_path.ends_with(extension));
    let logical_path = if is_module_file {
        input.source.logical_path.clone()
    } else {
        path::join2(
            &input.source.logical_path,
            &format!("agent{}", input.grammar.primary_extension),
        )
    };
    CompiledRemoteAgentNode {
        backing: ResourceBacking {
            kind: ResourceBackingKind,
            source_path: input.source.entry_path.clone(),
        },
        binding: CompiledModuleBinding {
            backing: input.binding.backing.clone(),
            logical_path: logical_path.clone(),
            owner: input.owner.clone(),
            usage: input.binding.usage,
        },
        description: input.definition.description.clone(),
        entry_path: input.source.entry_path.clone(),
        logical_path,
        name: input.source.subagent_id.clone(),
        node_id: input.node_id.to_string(),
        owner: input.owner.clone(),
        parent_node_id: input.parent_node_id.to_string(),
        remote_protocol: input.definition.remote_protocol,
        path: input.definition.path.clone(),
        root_path: input.source.root_path.clone(),
        source_id: input.source.source_id.clone(),
        source_kind: Default::default(),
        export_name: input.source_ref.export_name.clone(),
        output_schema: input.definition.output_schema.clone(),
        tool: input.definition.tool,
        url: input.definition.url.clone(),
    }
}

pub fn compile_extension_mounts(
    manifest: &AgentSourceManifest,
    composed: &ComposedAgentModuleCandidates,
    grammar: &ModuleGrammar,
) -> Vec<CompiledExtensionMount> {
    let selected = composed.selected_source_ids();
    let mut mounts = Vec::new();
    collect_extension_mounts(manifest, None, "", &selected, grammar, &mut mounts);
    mounts
}

fn collect_extension_mounts(
    manifest: &AgentSourceManifest,
    parent_namespace: Option<&str>,
    source_prefix: &str,
    selected: &std::collections::HashSet<String>,
    grammar: &ModuleGrammar,
    out: &mut Vec<CompiledExtensionMount>,
) {
    for mount in &manifest.resolved_extensions {
        let Some(mount_ref) = manifest
            .extensions
            .iter()
            .find(|entry| mount_ref_namespace(grammar, &entry.logical_path) == mount.namespace)
        else {
            continue;
        };
        let source_id = format!("{source_prefix}{}", mount_ref.source_id);
        if !selected.contains(&source_id) {
            continue;
        }
        let namespace = match parent_namespace {
            Some(parent) => format!("{parent}__{}", mount.namespace),
            None => mount.namespace.clone(),
        };
        let logical_path = match parent_namespace {
            Some(parent) => crate::project_sources::qualify_extension_contribution_logical_path(
                &mount_ref.logical_path,
                parent,
            )
            .expect("discovered extension mount has a supported contribution path"),
            None => mount_ref.logical_path.clone(),
        };
        out.push(CompiledExtensionMount {
            external_dependencies: mount.external_dependencies.clone(),
            mount_logical_path: logical_path,
            mount_source_id: source_id,
            namespace: namespace.clone(),
            package_name: mount.package_name.clone(),
            package_namespace: package_state_namespace(&mount.package_name),
            source_root: mount.source_root.clone(),
        });
        collect_extension_mounts(
            &mount.manifest,
            Some(&namespace),
            &format!("ext:{namespace}:"),
            selected,
            grammar,
            out,
        );
        if let Some(overrides) = &mount.overrides {
            collect_extension_mounts(
                overrides,
                Some(&namespace),
                &format!("ext-override:{namespace}:"),
                selected,
                grammar,
                out,
            );
        }
    }
}

/// De-duplicating union of dependency lists, first occurrence wins.
pub fn merge_external_dependencies(lists: &[Option<&[String]>]) -> Vec<String> {
    let mut merged: Vec<String> = Vec::new();
    for list in lists.iter().flatten() {
        for item in *list {
            if !merged.contains(item) {
                merged.push(item.clone());
            }
        }
    }
    merged
}
