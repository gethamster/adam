//! Hydrates the compiled manifest and module map into the runtime graph
//! (`runtime/resolve-agent-graph.ts`).

use std::collections::HashMap;
use std::sync::Arc;

use adam_compiler::manifest::{
    CompiledAgentManifest, CompiledAgentResources, CompiledRemoteAgentNode, CompiledSubagentAgent,
    CompiledSubagentNode, ROOT_COMPILED_AGENT_NODE_ID,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_compiler::source_graph::AgentSourceCompositionEntry;
use adam_compiler::validate_artifact::validate_compiled_module_map;
use adam_definitions::BoxFuture;
use adam_definitions::Export;
use adam_definitions::subagent::{RemoteAgentUrl, SubagentExport};
use adam_discover::filesystem::strip_logical_path_extension;

use crate::bootstrap::{CreateTurnAgentInput, create_resolved_runtime_turn_agent};
use crate::error::ResolveAgentError;
use crate::graph::{
    ROOT_RUNTIME_AGENT_NODE_ID, ResolvedAgentGraphBundle, ResolvedRuntimeAgentNode,
};
use crate::hook_registry::create_runtime_hook_registry;
use crate::resolve_agent::{ResolveAgentInput, resolve_agent};
use crate::resolve_dynamic::resolve_dynamic_subagent_definition;
use crate::resolve_helpers::{create_resolved_module_source_ref, load_resolved_module_export};
use crate::sandbox_registry::{RuntimeSandboxInheritance, create_runtime_sandbox_registry};
use crate::skills::LOAD_SKILL_TOOL_NAME;
use crate::subagent_registry::{CreateSubagentRegistryInput, create_runtime_subagent_registry};
use crate::tool_registry::create_runtime_tool_registry;
use crate::types::{
    ResolvedRuntimeDelegationNode, ResolvedRuntimeRemoteAgentNode, ResolvedRuntimeSubagentNode,
};
use crate::workspace::create_workspace_prompt_section;

fn error(message: impl Into<String>) -> ResolveAgentError {
    ResolveAgentError::new(message)
}

fn resolve_config_approval(
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
    config: Option<&adam_compiler::manifest::CompiledAgentDefinition>,
) -> Result<Option<adam_definitions::approval::ApprovalPolicy>, ResolveAgentError> {
    let Some(config) = config.filter(|config| config.has_approval) else {
        return Ok(None);
    };
    match load_resolved_module_export(module_map, node_id, &config.source, "agent approval")? {
        Export::Agent(definition) => definition
            .approval
            .clone()
            .map(Some)
            .ok_or_else(|| error("The compiled agent approval policy is unavailable.")),
        other => Err(error(format!(
            "Expected an agent approval config, found {}.",
            other.kind()
        ))),
    }
}

fn resolve_config_session_usage(
    module_map: &CompiledModuleMap,
    node_id: Option<&str>,
    config: Option<&adam_compiler::manifest::CompiledAgentDefinition>,
) -> Result<Option<adam_definitions::agent::SessionUsageLimit>, ResolveAgentError> {
    use adam_definitions::agent::SessionUsageLimit;
    let Some(config) = config else {
        return Ok(None);
    };
    match config
        .limits
        .as_ref()
        .and_then(|limits| limits.session_usage)
    {
        None => Ok(None),
        Some(false) => Ok(Some(SessionUsageLimit::Off)),
        Some(true) => match load_resolved_module_export(
            module_map,
            node_id,
            &config.source,
            "agent session usage policy",
        )? {
            Export::Agent(definition) => match definition
                .limits
                .as_ref()
                .and_then(|limits| limits.session_usage.as_ref())
            {
                Some(policy @ SessionUsageLimit::Predicate(_)) => Ok(Some(policy.clone())),
                _ => Err(error(
                    "The compiled session usage policy is unavailable; rebuild the agent.",
                )),
            },
            other => Err(error(format!(
                "Expected an agent session usage config, found {}; rebuild the agent.",
                other.kind()
            ))),
        },
    }
}

/// Resolves the compiled manifest and flattened module graph into one runtime-owned bundle of
/// agent nodes.
pub async fn resolve_runtime_agent_graph(
    manifest: &CompiledAgentManifest,
    module_map: &CompiledModuleMap,
) -> Result<ResolvedAgentGraphBundle, ResolveAgentError> {
    validate_compiled_module_map(manifest, module_map)
        .map_err(|error| ResolveAgentError::new(error.to_string()))?;
    // eve binds each mount's config while hydrating the module map, before any tool, hook or
    // connection of the extension can read `extension.config`.
    let module_map = Arc::new(crate::extension_config::bind_extension_mount_configs(
        manifest, module_map,
    )?);
    let mut nodes_by_node_id: HashMap<String, Arc<ResolvedRuntimeAgentNode>> = HashMap::new();
    let child_node_ids_by_parent_node_id = create_child_node_ids_by_parent_node_id(manifest);
    let subagent_nodes_by_id: HashMap<&str, &CompiledSubagentNode> = manifest
        .subagents
        .iter()
        .map(|node| (node.node_id.as_str(), node))
        .collect();
    let root_approval = resolve_config_approval(
        &module_map,
        Some(ROOT_COMPILED_AGENT_NODE_ID),
        Some(&manifest.node.config),
    )?;
    let root_session_usage_limit = resolve_config_session_usage(
        &module_map,
        Some(ROOT_COMPILED_AGENT_NODE_ID),
        Some(&manifest.node.config),
    )?;
    let context = GraphContext {
        root_approval,
        root_session_usage_limit,
        child_node_ids_by_parent_node_id: &child_node_ids_by_parent_node_id,
        module_map: &module_map,
        subagent_nodes_by_id: &subagent_nodes_by_id,
    };
    let root = resolve_runtime_agent_node(
        &context,
        ResolveNodeInput {
            agent_id: None,
            resources: &manifest.node.resources,
            config: Some(&manifest.node.config),
            node_id: ROOT_COMPILED_AGENT_NODE_ID,
            source_id: None,
        },
        &mut nodes_by_node_id,
    )
    .await?;
    attach_inherited_sandbox_workspace_resources(manifest, &nodes_by_node_id)?;
    Ok(ResolvedAgentGraphBundle {
        module_map,
        nodes_by_node_id,
        root,
    })
}

struct GraphContext<'a> {
    root_approval: Option<adam_definitions::approval::ApprovalPolicy>,
    root_session_usage_limit: Option<adam_definitions::agent::SessionUsageLimit>,
    child_node_ids_by_parent_node_id: &'a HashMap<String, Vec<String>>,
    module_map: &'a CompiledModuleMap,
    subagent_nodes_by_id: &'a HashMap<&'a str, &'a CompiledSubagentNode>,
}

struct ResolveNodeInput<'a> {
    agent_id: Option<&'a str>,
    resources: &'a CompiledAgentResources,
    config: Option<&'a adam_compiler::manifest::CompiledAgentDefinition>,
    node_id: &'a str,
    source_id: Option<&'a str>,
}

fn resolve_runtime_agent_node<'a>(
    context: &'a GraphContext<'a>,
    input: ResolveNodeInput<'a>,
    nodes_by_node_id: &'a mut HashMap<String, Arc<ResolvedRuntimeAgentNode>>,
) -> BoxFuture<'a, Result<Arc<ResolvedRuntimeAgentNode>, ResolveAgentError>> {
    Box::pin(resolve_runtime_agent_node_inner(
        context,
        input,
        nodes_by_node_id,
    ))
}

async fn resolve_runtime_agent_node_inner(
    context: &GraphContext<'_>,
    input: ResolveNodeInput<'_>,
    nodes_by_node_id: &mut HashMap<String, Arc<ResolvedRuntimeAgentNode>>,
) -> Result<Arc<ResolvedRuntimeAgentNode>, ResolveAgentError> {
    let node_id = to_runtime_node_id(input.node_id);
    if nodes_by_node_id.contains_key(&node_id) {
        let mut err = error(format!(
            "Found multiple runtime agent nodes for node id \"{node_id}\"."
        ));
        err.node_id = Some(node_id.clone());
        err.source_id = input.source_id.map(str::to_string);
        return Err(err);
    }

    let approval = if input.node_id == ROOT_COMPILED_AGENT_NODE_ID {
        context.root_approval.clone()
    } else {
        let own_approval =
            resolve_config_approval(context.module_map, Some(input.node_id), input.config)?;
        match (&context.root_approval, own_approval) {
            (Some(root), Some(own)) => Some(adam_definitions::approval::strictest_approval(vec![
                root.clone(),
                own,
            ])),
            (Some(root), None) => Some(root.clone()),
            (None, own) => own,
        }
    };
    let session_usage_limit = if input.node_id == ROOT_COMPILED_AGENT_NODE_ID {
        context.root_session_usage_limit.clone()
    } else {
        resolve_config_session_usage(context.module_map, Some(input.node_id), input.config)?
            .or_else(|| context.root_session_usage_limit.clone())
    };
    let agent = resolve_agent(ResolveAgentInput {
        resources: input.resources,
        config: input.config,
        module_map: context.module_map,
        node_id: Some(input.node_id),
    })?;
    let tool_registry = create_runtime_tool_registry(&agent.tools, Some(&node_id), &[])
        .map_err(|e| ResolveAgentError::new(e.message.clone()).with_node(node_id.clone()))?;
    let sandbox_registry = create_runtime_sandbox_registry(
        agent.sandbox.clone(),
        agent.workspace_resource_root.clone(),
    )
    .map_err(|e| ResolveAgentError::new(e.to_string()).with_node(node_id.clone()))?;

    let disabled_tool_names: Vec<String> = input
        .resources
        .source_composition
        .entries
        .iter()
        .filter_map(|entry| match entry {
            AgentSourceCompositionEntry::Disabled { source }
                if source.logical_path.starts_with("tools/") =>
            {
                Some(
                    strip_logical_path_extension(&source.logical_path)
                        .trim_start_matches("tools/")
                        .replace('/', "-"),
                )
            }
            _ => None,
        })
        .collect();
    let mut reserved_tool_names = vec![LOAD_SKILL_TOOL_NAME.to_string()];
    reserved_tool_names.extend(
        tool_registry
            .prepared_tools
            .iter()
            .map(|tool| tool.name.clone()),
    );
    let subagents =
        resolve_runtime_subagents(context, input.resources, input.node_id, nodes_by_node_id)
            .await?;
    let subagent_registry = create_runtime_subagent_registry(CreateSubagentRegistryInput {
        disabled_tool_names: &disabled_tool_names,
        reserved_tool_names: &reserved_tool_names,
        subagents,
    })
    .map_err(|e| ResolveAgentError::new(e.message.clone()).with_node(node_id.clone()))?;

    let mut tools = tool_registry.prepared_tools.clone();
    tools.extend(subagent_registry.prepared_tools.iter().cloned());
    let turn_agent = create_resolved_runtime_turn_agent(CreateTurnAgentInput {
        agent: &agent,
        dynamic_subagents_available: !subagent_registry.dynamic_resolvers.is_empty(),
        id: input.agent_id,
        node_id: Some(&node_id),
        tools,
    })
    .map_err(|e| ResolveAgentError::new(e.to_string()).with_node(node_id.clone()))?;

    let node = Arc::new(ResolvedRuntimeAgentNode {
        approval,
        session_usage_limit,
        channels: agent.channels.clone(),
        hook_registry: create_runtime_hook_registry(&agent.hooks),
        agent,
        node_id: node_id.clone(),
        sandbox_registry: parking_lot::RwLock::new(sandbox_registry),
        source_id: input.source_id.map(str::to_string),
        subagent_registry,
        tool_registry,
        turn_agent: parking_lot::RwLock::new(turn_agent),
    });
    nodes_by_node_id.insert(node_id, node.clone());
    Ok(node)
}

async fn resolve_runtime_subagents(
    context: &GraphContext<'_>,
    resources: &CompiledAgentResources,
    parent_node_id: &str,
    nodes_by_node_id: &mut HashMap<String, Arc<ResolvedRuntimeAgentNode>>,
) -> Result<Vec<ResolvedRuntimeDelegationNode>, ResolveAgentError> {
    let mut resolved = Vec::new();
    let empty = Vec::new();
    let child_node_ids = context
        .child_node_ids_by_parent_node_id
        .get(parent_node_id)
        .unwrap_or(&empty);
    for child_node_id in child_node_ids {
        let Some(source_ref) = context.subagent_nodes_by_id.get(child_node_id.as_str()) else {
            let mut err = error(format!(
                "Missing compiled subagent node \"{child_node_id}\" while resolving runtime subagents."
            ));
            err.node_id = Some(to_runtime_node_id(parent_node_id));
            err.source_id = Some(child_node_id.clone());
            return Err(err);
        };
        resolved.push(ResolvedRuntimeDelegationNode::Subagent(
            resolve_runtime_subagent(context, source_ref, nodes_by_node_id).await?,
        ));
    }
    for remote in &resources.remote_agents {
        resolved.push(ResolvedRuntimeDelegationNode::Remote(
            resolve_runtime_remote_agent(context.module_map, parent_node_id, remote).await?,
        ));
    }
    Ok(resolved)
}

async fn resolve_runtime_subagent(
    context: &GraphContext<'_>,
    source_ref: &CompiledSubagentNode,
    nodes_by_node_id: &mut HashMap<String, Arc<ResolvedRuntimeAgentNode>>,
) -> Result<ResolvedRuntimeSubagentNode, ResolveAgentError> {
    let (description, dynamic, tool, config) = match &source_ref.agent {
        CompiledSubagentAgent::Static { agent, description } => (
            Some(description.clone()),
            None,
            agent.config.tool,
            Some(&agent.config),
        ),
        CompiledSubagentAgent::Dynamic {
            config_resolver, ..
        } => (
            None,
            Some(resolve_dynamic_subagent_definition(
                config_resolver,
                context.module_map,
                &source_ref.node_id,
            )?),
            None,
            None,
        ),
    };
    let resolved = ResolvedRuntimeSubagentNode {
        name: source_ref.name.clone(),
        node_id: to_runtime_node_id(&source_ref.node_id),
        description,
        dynamic,
        tool,
        source: create_resolved_module_source_ref(
            &source_ref.source_id,
            &source_ref.logical_path,
            source_ref.export_name.as_deref(),
        ),
    };
    resolve_runtime_agent_node(
        context,
        ResolveNodeInput {
            agent_id: Some(&source_ref.name),
            resources: source_ref.resources(),
            config,
            node_id: &source_ref.node_id,
            source_id: Some(&source_ref.source_id),
        },
        nodes_by_node_id,
    )
    .await?;
    Ok(resolved)
}

async fn resolve_runtime_remote_agent(
    module_map: &CompiledModuleMap,
    node_scope_id: &str,
    source_ref: &CompiledRemoteAgentNode,
) -> Result<ResolvedRuntimeRemoteAgentNode, ResolveAgentError> {
    let source = create_resolved_module_source_ref(
        &source_ref.source_id,
        &source_ref.logical_path,
        source_ref.export_name.as_deref(),
    );
    let export =
        load_resolved_module_export(module_map, Some(node_scope_id), &source, "remote agent")?;
    let definition = match export {
        Export::Subagent(SubagentExport::Remote(definition)) => definition,
        _ => {
            return Err(ResolveAgentError::at(
                format!(
                    "Expected remote agent source \"{}\" to export a remote agent definition.",
                    source_ref.logical_path
                ),
                &source_ref.logical_path,
                &source_ref.source_id,
            ));
        }
    };
    if definition.remote_protocol != source_ref.remote_protocol {
        return Err(ResolveAgentError::at(
            "Remote agent protocol does not match its compiled definition.",
            &source_ref.logical_path,
            &source_ref.source_id,
        ));
    }
    let url = resolve_remote_agent_url(
        source_ref.url.as_deref(),
        &source_ref.logical_path,
        &definition.url,
    )
    .await?;
    Ok(ResolvedRuntimeRemoteAgentNode {
        name: source_ref.name.clone(),
        node_id: to_runtime_node_id(&source_ref.node_id),
        description: source_ref.description.clone(),
        auth: definition.auth.clone(),
        forward_principal: definition.forward_principal.unwrap_or(false),
        headers: definition.headers.clone(),
        output_schema: source_ref.output_schema.clone(),
        remote_protocol: source_ref.remote_protocol,
        path: source_ref.path.clone(),
        tool: source_ref.tool,
        url,
        source,
    })
}

async fn resolve_remote_agent_url(
    baked_url: Option<&str>,
    logical_path: &str,
    resolved: &RemoteAgentUrl,
) -> Result<String, ResolveAgentError> {
    match resolved {
        RemoteAgentUrl::Resolver(resolve) => match resolve().await {
            Ok(url) if !url.is_empty() => Ok(url),
            _ => Err(error(format!(
                "Remote agent \"{logical_path}\" url function must return a non-empty string."
            ))),
        },
        RemoteAgentUrl::Static(url) => {
            let url = baked_url.map(str::to_string).unwrap_or_else(|| url.clone());
            if url.is_empty() {
                return Err(error(format!(
                    "Remote agent \"{logical_path}\" is missing a url."
                )));
            }
            Ok(url)
        }
    }
}

fn attach_inherited_sandbox_workspace_resources(
    manifest: &CompiledAgentManifest,
    nodes_by_node_id: &HashMap<String, Arc<ResolvedRuntimeAgentNode>>,
) -> Result<(), ResolveAgentError> {
    let parent_node_id_by_child: HashMap<String, String> = manifest
        .subagents
        .iter()
        .map(|subagent| {
            (
                to_runtime_node_id(&subagent.node_id),
                subagent.parent_node_id.clone(),
            )
        })
        .collect();
    for (node_id, node) in nodes_by_node_id {
        let definition = node.sandbox_registry.read().sandbox.definition.clone();
        if !definition.inherits_parent {
            continue;
        }
        if !node.agent.dynamic_skill_resolvers.is_empty() {
            return Err(error(format!(
                "Sandbox \"{}\" selects parent.sandbox but agent node \"{node_id}\" defines dynamic skills. Remove the child dynamic skills or give the child its own sandbox.",
                definition.source.logical_path
            ))
            .with_node(node_id.clone()));
        }
        let Some(parent_node_id) = parent_node_id_by_child.get(node_id) else {
            return Err(error(format!(
                "Sandbox \"{}\" selects parent.sandbox but agent node \"{node_id}\" has no parent.",
                definition.source.logical_path
            ))
            .with_node(node_id.clone()));
        };
        let owner =
            resolve_sandbox_owner_node(parent_node_id, nodes_by_node_id, &parent_node_id_by_child)?;
        let owner_sandbox = owner.sandbox_registry.read().sandbox.clone();
        node.sandbox_registry.write().sandbox.inheritance = Some(RuntimeSandboxInheritance {
            definition: owner_sandbox.definition.clone(),
            node_id: owner.node_id.clone(),
            workspace_resource_root: owner_sandbox.workspace_resource_root.clone(),
        });
        if let Some(prompt) = create_workspace_prompt_section(&owner.agent.workspace_spec) {
            node.turn_agent.write().instructions.push(prompt);
        }
    }
    Ok(())
}

fn resolve_sandbox_owner_node(
    node_id: &str,
    nodes_by_node_id: &HashMap<String, Arc<ResolvedRuntimeAgentNode>>,
    parent_node_id_by_child: &HashMap<String, String>,
) -> Result<Arc<ResolvedRuntimeAgentNode>, ResolveAgentError> {
    let runtime_node_id = to_runtime_node_id(node_id);
    let Some(node) = nodes_by_node_id.get(&runtime_node_id) else {
        return Err(error(format!("Missing parent runtime node \"{node_id}\".")).with_node(node_id));
    };
    if !node
        .sandbox_registry
        .read()
        .sandbox
        .definition
        .inherits_parent
    {
        return Ok(node.clone());
    }
    let Some(parent_node_id) = parent_node_id_by_child.get(&runtime_node_id) else {
        return Err(error(format!(
            "Inherited sandbox node \"{node_id}\" has no parent."
        ))
        .with_node(node_id));
    };
    resolve_sandbox_owner_node(parent_node_id, nodes_by_node_id, parent_node_id_by_child)
}

fn create_child_node_ids_by_parent_node_id(
    manifest: &CompiledAgentManifest,
) -> HashMap<String, Vec<String>> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    for subagent in &manifest.subagents {
        map.entry(subagent.parent_node_id.clone())
            .or_default()
            .push(subagent.node_id.clone());
    }
    map
}

/// Maps the compiler's root node id onto the runtime's (both `__root__`).
pub fn to_runtime_node_id(node_id: &str) -> String {
    if node_id == ROOT_COMPILED_AGENT_NODE_ID {
        ROOT_RUNTIME_AGENT_NODE_ID.to_string()
    } else {
        node_id.to_string()
    }
}

#[cfg(test)]
mod usage_policy_tests {
    use super::*;
    use adam_compiler::compile_from_memory::{
        CompileFromMemoryInput, CompileFromMemoryResult, compile_from_memory,
    };
    use adam_compiler::namespace::ModuleNamespace;
    use adam_compiler::testing::{TestEnvironment, stub_tool};
    use adam_definitions::agent::{Limits, SessionUsage, SessionUsageLimit};

    fn compiled_policy() -> CompileFromMemoryResult {
        let test = TestEnvironment::eve();
        let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
        input.limits = Some(Limits {
            session_usage: Some(SessionUsageLimit::new(|usage| {
                Ok(usage.window.output_tokens >= 3)
            })),
            ..Default::default()
        });
        compile_from_memory(&test.framework, &test.catalog, input).unwrap()
    }

    #[test]
    fn reconstructs_usage_callback_only_from_the_exact_node_and_config_source() {
        let compiled = compiled_policy();
        let config = &compiled.manifest.config;
        let Some(SessionUsageLimit::Predicate(callback)) = resolve_config_session_usage(
            &compiled.module_map,
            Some(ROOT_COMPILED_AGENT_NODE_ID),
            Some(config),
        )
        .unwrap() else {
            panic!("compiled policy must reconstruct")
        };
        let usage = adam_protocol::TokenUsage {
            output_tokens: 3,
            ..Default::default()
        };
        assert!(
            callback(SessionUsage {
                total: usage.clone(),
                window: usage
            })
            .unwrap()
        );
        assert!(
            resolve_config_session_usage(&compiled.module_map, Some("foreign-node"), Some(config))
                .is_err()
        );
        let mut wrong_source = config.clone();
        wrong_source.source.source_id = "foreign-app:agent.rs".into();
        assert!(
            resolve_config_session_usage(
                &compiled.module_map,
                Some(ROOT_COMPILED_AGENT_NODE_ID),
                Some(&wrong_source)
            )
            .is_err()
        );
        let mut wrong_export = config.clone();
        wrong_export.source.export_name = Some("different-policy".into());
        assert!(
            resolve_config_session_usage(
                &compiled.module_map,
                Some(ROOT_COMPILED_AGENT_NODE_ID),
                Some(&wrong_export)
            )
            .is_err()
        );
    }

    #[test]
    fn a_function_marker_cannot_fall_back_to_default_or_uncapped() {
        let compiled = compiled_policy();
        let config = &compiled.manifest.config;
        for export in [
            Export::Agent(Arc::new(adam_definitions::agent::AgentDefinition::new(
                "openai/gpt-5.4",
            ))),
            Export::Tool(stub_tool("wrong export kind")),
        ] {
            let mut map = compiled.module_map.clone();
            map.nodes
                .get_mut(ROOT_COMPILED_AGENT_NODE_ID)
                .unwrap()
                .modules
                .insert(
                    config.source.source_id.clone(),
                    ModuleNamespace::default_export(export),
                );
            assert!(
                resolve_config_session_usage(&map, Some(ROOT_COMPILED_AGENT_NODE_ID), Some(config))
                    .is_err()
            );
        }
        let mut unavailable = compiled.module_map.clone();
        unavailable
            .nodes
            .get_mut(ROOT_COMPILED_AGENT_NODE_ID)
            .unwrap()
            .modules
            .clear();
        assert!(
            resolve_config_session_usage(
                &unavailable,
                Some(ROOT_COMPILED_AGENT_NODE_ID),
                Some(config)
            )
            .is_err()
        );
        let mut off = config.clone();
        off.limits.as_mut().unwrap().session_usage = Some(false);
        assert!(matches!(
            resolve_config_session_usage(
                &CompiledModuleMap::default(),
                Some(ROOT_COMPILED_AGENT_NODE_ID),
                Some(&off)
            )
            .unwrap(),
            Some(SessionUsageLimit::Off)
        ));
    }
}
