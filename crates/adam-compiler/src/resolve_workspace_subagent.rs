//! Resolves a workspace-peer subagent's description from the peer's own config
//! (`compiler/resolve-workspace-subagent.ts`).

use adam_discover::DiscoverContext;
use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
use adam_discover::manifest::LocalSubagentSourceRef;
use adam_discover::project::resolve_discovery_project;
use adam_discover::project_context::{ProjectContext, find_project_context};
use indexmap::IndexMap;

use crate::error::CompileResult;
use crate::loader::BindingNamespaceLoader;
use crate::normalize_agent_config::normalize_agent_definition;
use crate::normalize_helpers::{
    CompileEnvironment, LoadModuleBackedDefinitionInput, load_module_backed_definition,
};
use crate::normalize_subagent::NormalizedRemoteSubagent;
use crate::source_graph::{AgentModuleBinding, AgentSourceBacking, AgentSourceOwner};

pub fn resolve_workspace_subagent_definition(
    env: &CompileEnvironment<'_>,
    definition: &NormalizedRemoteSubagent,
    name: &str,
    source: &LocalSubagentSourceRef,
) -> CompileResult<NormalizedRemoteSubagent> {
    let cx = DiscoverContext::new(env.project_source, env.grammar);
    let Some(ProjectContext::WorkspaceMember { workspace, .. }) =
        find_project_context(cx, &source.root_path)?
    else {
        return Err(compile_err!(
            "Workspace subagent \"{}\" must be authored by an agent workspace member.",
            source.logical_path
        ));
    };
    let Some(member) = workspace
        .members
        .iter()
        .find(|candidate| candidate.name == name)
    else {
        return Err(compile_err!(
            "Workspace subagent \"{}\" targets unknown workspace member {}.",
            source.logical_path,
            serde_json::to_string(name).expect("string serializes")
        ));
    };
    if !definition.description.trim().is_empty() {
        return Ok(definition.clone());
    }
    let project = resolve_discovery_project(cx, &member.app_root)?;
    let peer = discover_agent_with(
        cx,
        &project.agent_root,
        &project.app_root,
        DiscoverRole::Agent,
    )?;
    let Some(config_source) = peer.manifest.config_module else {
        return Err(compile_err!(
            "Workspace member {} has no agent config module.",
            serde_json::to_string(name).expect("string serializes")
        ));
    };
    let binding = AgentModuleBinding {
        backing: AgentSourceBacking::Filesystem {
            external_dependencies: vec![],
            extension_scope: None,
            source_path: format!("{}/{}", project.agent_root, config_source.logical_path),
        },
        logical_path: config_source.logical_path.clone(),
        owner: AgentSourceOwner::Application,
    };
    let loader = BindingNamespaceLoader::from_bindings(
        IndexMap::from([(config_source.source_id.clone(), binding.clone())]),
        env.registries(),
        env.authored_loader,
    );
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: &binding,
        display_path: None,
        kind: "agent config",
        load_namespace: &loader,
        source: &config_source,
    })?;
    let agent = normalize_agent_definition(
        loaded.as_ref(),
        &format!(
            "Expected workspace member {} agent config to match the public eve shape.",
            serde_json::to_string(name).expect("string serializes")
        ),
    )?;
    match agent.description {
        Some(description) if !description.trim().is_empty() => Ok(NormalizedRemoteSubagent {
            description,
            ..definition.clone()
        }),
        _ => Err(compile_err!(
            "Workspace member {} must define a non-empty description.",
            serde_json::to_string(name).expect("string serializes")
        )),
    }
}
