//! The canonical source composition pipeline (`compiler/normalize-manifest.ts`).

use adam_definitions::Export;
use adam_definitions::subagent::SubagentExport;
use adam_discover::manifest::AgentSourceManifest;
use indexmap::IndexMap;

use crate::channel_route_plan::{ChannelRoutePlanInput, create_compiled_channel_route_plan};
use crate::default_tool_policy::{
    apply_agent_tool_policy, apply_default_tool_policy, assert_framework_tool_policy,
    can_disable_tool_without_selected_source,
};
use crate::diagnostics::{CompilerDiagnostic, summarize_compiler_diagnostics};
use crate::error::CompileResult;
use crate::framework_sources::MEMORY_WRAPPER_TEMPLATE_ID;
use crate::manifest::{
    CompiledAgentDefinition, CompiledAgentManifest, CompiledAgentNodeManifest,
    CompiledChannelDefinition, CompiledConnectionDefinition, CompiledDynamicConnectionDefinition,
    CompiledDynamicInstructionsDefinition, CompiledDynamicSkillDefinition,
    CompiledDynamicSubagentDefinition, CompiledDynamicToolDefinition, CompiledHookDefinition,
    CompiledInstructionsDefinition, CompiledMemoryDefinition, CompiledRemoteAgentNode,
    CompiledSandboxDefinition, CompiledSandboxWorkspace, CompiledScheduleCollectionDefinition,
    CompiledScheduleDefinition, CompiledSkillDefinition, CompiledSubagentAgent,
    CompiledSubagentNode, CompiledToolDefinition, CreateCompiledAgentResourcesInput,
    ROOT_COMPILED_AGENT_NODE_ID, ResourceBacking, ResourceBackingKind,
    create_compiled_agent_manifest, create_compiled_agent_node_manifest,
    create_compiled_agent_resources, create_compiled_subagent_node_id,
};
use crate::module_lifecycle::{NodeModuleEvaluationContext, mark_config_runtime_entries};
use crate::node_source_state::{
    ComposedNodeSourceGraph, FinalizedNodeSourceState, PhaseOneNodeSourceState, SelectedNodeConfig,
    finalize_node_source_state,
};
use crate::normalize_agent_config::{CompileAgentConfigOptions, compile_agent_config};
use crate::normalize_channel::{CompiledChannelEntry, compile_channel_definition};
use crate::normalize_connection::{CompiledConnectionEntry, compile_connection_definition};
use crate::normalize_helpers::{
    CompileEnvironment, LoadModuleBackedDefinitionInput, ModuleBackedDefinitionLoadOptions,
    SourceDefinitionCompileOptions, load_module_backed_definition,
};
use crate::normalize_hook::compile_hook_entry;
use crate::normalize_instructions::{
    CompiledInstructionsEntry, compile_markdown_instructions, compile_module_instructions,
};
use crate::normalize_manifest_helpers::{
    CreateCompiledRemoteAgentInput, assert_application_overlay_can_apply_to_all_nodes,
    assert_non_extension_special_tool, assert_root_only_config, assert_unique_by,
    assert_unique_registry_ids, compile_extension_mounts, create_compiled_remote_agent,
    expect_subagent_description, extension_namespace_for, merge_external_dependencies,
    with_diagnostics_summary,
};
use crate::normalize_memory::{compile_memory_definition, derive_memory_slot};
use crate::normalize_sandbox::compile_sandbox_definition;
use crate::normalize_schedule::{
    CompiledScheduleEntry, compile_markdown_schedule, compile_schedule_entry,
};
use crate::normalize_skill::{
    CompiledSkillEntry, compile_markdown_skill, compile_module_skill, compile_skill_package,
};
use crate::normalize_subagent::{
    NormalizedSubagentConfig, assert_remote_agent_definition_has_no_local_package_entries,
    normalize_subagent_config,
};
use crate::normalize_tool::{CompiledToolEntry, compile_tool_entry};
use crate::project_sources::{
    ProjectAgentSourcesInput, ProjectedModuleKind, ProjectedResourceRef, ProjectedSource,
    project_agent_sources, project_selected_sources,
};
use crate::resolve_workspace_subagent::resolve_workspace_subagent_definition;
use crate::source_graph::{
    AgentModuleCandidate, AgentSourceCandidate, AgentSourceLayer, AgentSourceOwner, ExtensionScope,
    InstantiateTemplateInput, SourceApplyTo, canonical_source_slot,
    compose_agent_module_candidates, create_agent_module_binding,
    create_programmatic_module_candidates, describe_agent_source_candidate,
    disable_composed_candidate, instantiate_programmatic_template,
};

/// Compiles one discovery graph through the canonical source composition pipeline.
pub fn compile_agent_manifest(
    manifest: &AgentSourceManifest,
    env: &CompileEnvironment<'_>,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) -> CompileResult<CompiledAgentManifest> {
    let registries = env.registries();
    assert_unique_registry_ids(&registries)?;
    let mut compiler = AgentGraphCompiler {
        env,
        diagnostics: std::mem::take(diagnostics),
    };
    let result = compiler.compile_static_node(NodeCompileInput {
        extension_scope: None,
        inherited_external_dependencies: vec![],
        is_root: true,
        layer: AgentSourceLayer::Application,
        manifest,
        node_id: ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        owner: AgentSourceOwner::Application,
        parent_node_id: None,
    });
    *diagnostics = std::mem::take(&mut compiler.diagnostics);
    let root = result?;
    let summary = summarize_compiler_diagnostics(diagnostics);
    let subagents = with_diagnostics_summary(root.descendants, summary);
    let (mut input, config) = split_node_manifest(root.manifest);
    input.diagnostics_summary = Some(summary);
    create_compiled_agent_manifest(input, config, subagents)
}

/// Splits a compiled node manifest back into its creation input (for re-validation).
pub fn split_node_manifest(
    manifest: CompiledAgentNodeManifest,
) -> (CreateCompiledAgentResourcesInput, CompiledAgentDefinition) {
    let resources = manifest.resources;
    (
        CreateCompiledAgentResourcesInput {
            agent_root: resources.agent_root,
            app_root: resources.app_root,
            bindings: resources.bindings,
            channel_routes: resources.channel_routes,
            connections: resources.connections,
            dynamic_connections: resources.dynamic_connections,
            diagnostics_summary: Some(resources.diagnostics_summary),
            source_composition: resources.source_composition,
            dynamic_instructions: resources.dynamic_instructions,
            dynamic_skills: resources.dynamic_skills,
            dynamic_tools: resources.dynamic_tools,
            extension_mounts: resources.extension_mounts,
            hooks: resources.hooks,
            memories: resources.memories,
            remote_agents: resources.remote_agents,
            sandbox: Some(resources.sandbox),
            sandbox_workspaces: resources.sandbox_workspaces,
            schedules: resources.schedules,
            schedule_collections: resources.schedule_collections,
            skills: resources.skills,
            instructions: resources.instructions,
            tools: resources.tools,
            workspace_resource_root: Some(resources.workspace_resource_root),
        },
        manifest.config,
    )
}

struct NodeCompileInput<'m> {
    extension_scope: Option<ExtensionScope>,
    inherited_external_dependencies: Vec<String>,
    is_root: bool,
    layer: AgentSourceLayer,
    manifest: &'m AgentSourceManifest,
    node_id: String,
    owner: AgentSourceOwner,
    #[allow(dead_code)]
    parent_node_id: Option<String>,
}

struct CompiledLocalNodeResult {
    descendants: Vec<CompiledSubagentNode>,
    manifest: CompiledAgentNodeManifest,
}

struct CompiledChildren {
    nodes: Vec<CompiledSubagentNode>,
    remote_agents: Vec<CompiledRemoteAgentNode>,
}

struct AgentGraphCompiler<'a, 'e> {
    env: &'a CompileEnvironment<'e>,
    diagnostics: Vec<CompilerDiagnostic>,
}

impl<'a, 'e> AgentGraphCompiler<'a, 'e> {
    fn compile_static_node(
        &mut self,
        input: NodeCompileInput<'_>,
    ) -> CompileResult<CompiledLocalNodeResult> {
        let mut phase_one = self
            .create_phase_one_node_source_state(&input, &input.inherited_external_dependencies)?;
        let mut config = compile_agent_config(
            input.manifest,
            self.env,
            CompileAgentConfigOptions {
                binding: &phase_one.selected_config.binding,
                definition: Some(phase_one.selected_config.definition.clone()),
                load_namespace: None,
                source: &phase_one.selected_config.source,
            },
        )?;
        assert_root_only_config(&config, input.is_root, &input.manifest.agent_id)?;
        apply_agent_tool_policy(&mut phase_one, &config)?;
        apply_default_tool_policy(&mut phase_one, &config)?;

        let mount_dependencies: Vec<String> = input
            .manifest
            .resolved_extensions
            .iter()
            .flat_map(|mount| mount.external_dependencies.iter().cloned())
            .collect();
        let external_dependencies = merge_external_dependencies(&[
            Some(&input.inherited_external_dependencies),
            config.external_dependencies().map(Vec::as_slice),
            Some(&mount_dependencies),
        ]);
        if !external_dependencies.is_empty() {
            let mut build = config.build.clone().unwrap_or_default();
            build.external_dependencies = Some(external_dependencies.clone());
            config.build = Some(build);
        }
        let mut state = finalize_node_source_state(phase_one, &external_dependencies)?;
        mark_config_runtime_entries(&config, &state.evaluation);
        let mut resources = self.compile_resources(&input, &mut state)?;
        let children = self.compile_children(&input, &state, &external_dependencies)?;
        resources.remote_agents = children.remote_agents;
        let manifest = create_compiled_agent_node_manifest(resources, config)?;
        Ok(CompiledLocalNodeResult {
            descendants: children.nodes,
            manifest,
        })
    }

    fn compile_children(
        &mut self,
        input: &NodeCompileInput<'_>,
        state: &FinalizedNodeSourceState<'e>,
        inherited_external_dependencies: &[String],
    ) -> CompileResult<CompiledChildren> {
        let mut nodes = Vec::new();
        let mut remote_agents = Vec::new();
        let selected_source_ids = state.composed.selected_source_ids();
        let subagents: Vec<_> = state
            .projected
            .subagents
            .iter()
            .filter(|source| selected_source_ids.contains(&source.candidate.source_id))
            .cloned()
            .collect();

        for projected in subagents {
            let source = &projected.source;
            let node_id = create_compiled_subagent_node_id(&input.node_id, &source.source_id);
            let child_input = NodeCompileInput {
                extension_scope: projected
                    .extension_scope
                    .clone()
                    .or_else(|| input.extension_scope.clone()),
                inherited_external_dependencies: inherited_external_dependencies.to_vec(),
                is_root: false,
                layer: projected.candidate.layer,
                manifest: &source.manifest,
                node_id: node_id.clone(),
                owner: projected.owner.clone(),
                parent_node_id: Some(input.node_id.clone()),
            };
            let mut phase_one = self.create_phase_one_node_source_state(
                &child_input,
                inherited_external_dependencies,
            )?;
            let message = format!(
                "Expected the subagent config export \"{}\" from \"{}\" to match the public eve shape.",
                phase_one
                    .selected_config
                    .source
                    .export_name
                    .as_deref()
                    .unwrap_or("default"),
                source.entry_path
            );
            let normalized =
                normalize_subagent_config(phase_one.selected_config.definition.as_ref(), &message)?;

            if let NormalizedSubagentConfig::Remote(remote) = normalized {
                let workspace_name = match phase_one.selected_config.definition.as_ref() {
                    Some(Export::Subagent(SubagentExport::Remote(definition))) => {
                        definition.workspace_name.clone()
                    }
                    _ => None,
                };
                let remote_definition = match workspace_name {
                    None => remote,
                    Some(name) => {
                        resolve_workspace_subagent_definition(self.env, &remote, &name, source)?
                    }
                };
                assert_remote_agent_definition_has_no_local_package_entries(source)?;
                let source_id = phase_one.selected_config.source.source_id.clone();
                phase_one.evaluation.set_bindings(IndexMap::from([(
                    source_id.clone(),
                    phase_one.selected_config.binding.clone(),
                )]));
                phase_one.evaluation.require_runtime_entry(&source_id);
                let bindings = phase_one.evaluation.finalize_bindings()?;
                let Some(binding) = bindings.get(&source_id) else {
                    return Err(compile_err!(
                        "Remote subagent \"{node_id}\" has no finalized config binding."
                    ));
                };
                remote_agents.push(create_compiled_remote_agent(
                    CreateCompiledRemoteAgentInput {
                        binding,
                        definition: &remote_definition,
                        node_id: &node_id,
                        owner: &projected.owner,
                        parent_node_id: &input.node_id,
                        source,
                        source_ref: &phase_one.selected_config.source,
                        grammar: self.env.grammar,
                    },
                ));
                continue;
            }

            let mut config: Option<CompiledAgentDefinition> = None;
            let mut dynamic_build_dependencies: Option<Vec<String>> = None;
            let mut dynamic_resolver = None;
            match normalized {
                NormalizedSubagentConfig::Local { definition } => {
                    let compiled = compile_agent_config(
                        &source.manifest,
                        self.env,
                        CompileAgentConfigOptions {
                            binding: &phase_one.selected_config.binding,
                            definition: Some(Some(Export::Agent(std::sync::Arc::new(definition)))),
                            load_namespace: None,
                            source: &phase_one.selected_config.source,
                        },
                    )?;
                    assert_root_only_config(&compiled, false, &source.manifest.agent_id)?;
                    apply_agent_tool_policy(&mut phase_one, &compiled)?;
                    apply_default_tool_policy(&mut phase_one, &compiled)?;
                    config = Some(compiled);
                }
                NormalizedSubagentConfig::Dynamic { build } => {
                    dynamic_build_dependencies =
                        build.as_ref().and_then(|b| b.external_dependencies.clone());
                    dynamic_resolver = Some(build);
                }
                NormalizedSubagentConfig::Remote(_) => unreachable!("remote handled above"),
            }
            let mount_dependencies: Vec<String> = source
                .manifest
                .resolved_extensions
                .iter()
                .flat_map(|mount| mount.external_dependencies.iter().cloned())
                .collect();
            let external_dependencies = merge_external_dependencies(&[
                Some(inherited_external_dependencies),
                config
                    .as_ref()
                    .and_then(|c| c.external_dependencies())
                    .map(Vec::as_slice),
                dynamic_build_dependencies.as_deref(),
                Some(&mount_dependencies),
            ]);
            if let Some(config) = config.as_mut()
                && !external_dependencies.is_empty()
            {
                let mut build = config.build.clone().unwrap_or_default();
                build.external_dependencies = Some(external_dependencies.clone());
                config.build = Some(build);
            }
            let selected_source = phase_one.selected_config.source.clone();
            let mut final_state = finalize_node_source_state(phase_one, &external_dependencies)?;
            match &config {
                None => final_state
                    .evaluation
                    .require_runtime_entry(&selected_source.source_id),
                Some(config) => mark_config_runtime_entries(config, &final_state.evaluation),
            }
            let mut resources = self.compile_resources(&child_input, &mut final_state)?;
            let children =
                self.compile_children(&child_input, &final_state, &external_dependencies)?;
            resources.remote_agents = children.remote_agents;
            let agent = match config {
                None => {
                    let build = dynamic_resolver.expect("dynamic resolver");
                    CompiledSubagentAgent::Dynamic {
                        agent: create_compiled_agent_resources(resources),
                        config_resolver: CompiledDynamicSubagentDefinition {
                            build: build.map(|build| {
                                crate::manifest::CompiledAgentBuildDefinition {
                                    external_dependencies: build.external_dependencies,
                                }
                            }),
                            export_name: selected_source.export_name.clone(),
                            logical_path: selected_source.logical_path.clone(),
                            source_id: selected_source.source_id.clone(),
                            source_kind: Default::default(),
                        },
                    }
                }
                Some(config) => {
                    let description = expect_subagent_description(&config, source)?;
                    CompiledSubagentAgent::Static {
                        agent: create_compiled_agent_node_manifest(resources, config)?,
                        description,
                    }
                }
            };
            nodes.push(CompiledSubagentNode {
                backing: ResourceBacking {
                    kind: ResourceBackingKind,
                    source_path: projected
                        .candidate
                        .backing
                        .source_path()
                        .unwrap_or(&source.entry_path)
                        .to_string(),
                },
                entry_path: source.entry_path.clone(),
                logical_path: source.logical_path.clone(),
                name: source.subagent_id.clone(),
                node_id,
                owner: projected.owner.clone(),
                parent_node_id: input.node_id.clone(),
                root_path: source.root_path.clone(),
                source_id: source.source_id.clone(),
                export_name: None,
                agent,
            });
            nodes.extend(children.nodes);
        }

        Ok(CompiledChildren {
            nodes,
            remote_agents,
        })
    }

    fn compose_node_sources(
        &self,
        input: &NodeCompileInput<'_>,
        external_dependencies: &[String],
    ) -> CompileResult<ComposedNodeSourceGraph> {
        let projected = project_agent_sources(ProjectAgentSourcesInput {
            external_dependencies,
            extension_scope: input.extension_scope.clone(),
            layer: input.layer,
            manifest: input.manifest,
            node_id: &input.node_id,
            owner: input.owner.clone(),
        })?;
        let mut framework_candidates: Vec<AgentModuleCandidate> = Vec::new();
        let mut application_candidates: Vec<AgentModuleCandidate> = Vec::new();
        for registry in self.env.registries() {
            let framework = registry.framework;
            for registration in &registry.registrations {
                if registration.apply_to == SourceApplyTo::Root && !input.is_root {
                    continue;
                }
                if !framework && registration.apply_to == SourceApplyTo::AllLocalNodes {
                    assert_application_overlay_can_apply_to_all_nodes(
                        &registration
                            .source
                            .modules
                            .iter()
                            .map(|m| m.logical_path.clone())
                            .collect::<Vec<_>>(),
                    )?;
                }
                let candidates = create_programmatic_module_candidates(
                    if framework {
                        AgentSourceLayer::FrameworkDefault
                    } else {
                        AgentSourceLayer::Application
                    },
                    &input.node_id,
                    &if framework {
                        AgentSourceOwner::framework(&registration.source.id)
                    } else {
                        AgentSourceOwner::Application
                    },
                    registration,
                );
                if framework {
                    framework_candidates.extend(candidates);
                } else {
                    application_candidates.extend(candidates);
                }
            }
        }
        let mut memory_wrapper_candidates = Vec::new();
        for candidate in projected
            .candidates
            .iter()
            .chain(application_candidates.iter())
        {
            if candidate.backing.is_resource() {
                continue;
            }
            let slot = canonical_source_slot(&candidate.logical_path)?;
            if slot != "memory" && !slot.starts_with("memory/") {
                continue;
            }
            let Some(template) = self
                .env
                .framework_registry
                .templates
                .get(MEMORY_WRAPPER_TEMPLATE_ID)
            else {
                return Err(compile_err!(
                    "The framework registry must register the \"{MEMORY_WRAPPER_TEMPLATE_ID}\" template."
                ));
            };
            let slot_name = derive_memory_slot(&candidate.logical_path);
            let mut parameters = adam_protocol::JsonObject::new();
            parameters.insert(
                "memoryExportName".into(),
                candidate
                    .export_name
                    .clone()
                    .unwrap_or_else(|| "default".into())
                    .into(),
            );
            parameters.insert(
                "memoryLogicalPath".into(),
                candidate.logical_path.clone().into(),
            );
            parameters.insert("slot".into(), slot_name.clone().into());
            memory_wrapper_candidates.push(instantiate_programmatic_template(
                InstantiateTemplateInput {
                    anchor: candidate,
                    dependencies: IndexMap::from([("memory".to_string(), candidate)]),
                    logical_path: &format!(
                        "tools/{slot_name}{}",
                        self.env.grammar.primary_extension
                    ),
                    owner: AgentSourceOwner::framework("memory"),
                    parameters: Some(parameters),
                    template,
                },
            )?);
        }
        let mut ordered_candidates: Vec<AgentSourceCandidate> = Vec::new();
        ordered_candidates.extend(framework_candidates);
        ordered_candidates.extend(projected.candidates.iter().cloned());
        ordered_candidates.extend(memory_wrapper_candidates);
        ordered_candidates.extend(application_candidates);
        let composed = compose_agent_module_candidates(&ordered_candidates)?;
        let sources = project_selected_sources(composed.selected.values(), &projected.resources)?;
        let sources_by_source_id = sources
            .into_iter()
            .map(|entry| (entry.candidate().source_id.clone(), entry))
            .collect();
        let subagents_by_source_id = projected
            .subagents
            .iter()
            .map(|entry| (entry.candidate.source_id.clone(), entry.clone()))
            .collect();
        Ok(ComposedNodeSourceGraph {
            composed,
            ordered_candidates,
            projected,
            sources_by_source_id,
            subagents_by_source_id,
        })
    }

    fn create_phase_one_node_source_state(
        &self,
        input: &NodeCompileInput<'_>,
        external_dependencies: &[String],
    ) -> CompileResult<PhaseOneNodeSourceState<'e>> {
        let graph = self.compose_node_sources(input, external_dependencies)?;
        let evaluation =
            NodeModuleEvaluationContext::new(self.env.registries(), self.env.authored_loader);
        evaluation.set_bindings(
            graph
                .composed
                .selected
                .values()
                .filter(|candidate| candidate.is_module())
                .map(|candidate| {
                    (
                        candidate.source_id.clone(),
                        create_agent_module_binding(candidate),
                    )
                })
                .collect(),
        );
        let selected_config = load_selected_config(&graph, &evaluation)?;
        Ok(PhaseOneNodeSourceState {
            evaluation,
            graph,
            selected_config,
        })
    }

    fn compile_resources(
        &mut self,
        input: &NodeCompileInput<'_>,
        state: &mut FinalizedNodeSourceState<'e>,
    ) -> CompileResult<CreateCompiledAgentResourcesInput> {
        let mut tools: Vec<CompiledToolDefinition> = Vec::new();
        let mut dynamic_tools: Vec<CompiledDynamicToolDefinition> = Vec::new();
        let mut skills: Vec<CompiledSkillDefinition> = Vec::new();
        let mut dynamic_skills: Vec<CompiledDynamicSkillDefinition> = Vec::new();
        let mut instructions: Vec<CompiledInstructionsDefinition> = Vec::new();
        let mut dynamic_instructions: Vec<CompiledDynamicInstructionsDefinition> = Vec::new();
        let mut connections: Vec<CompiledConnectionDefinition> = Vec::new();
        let mut dynamic_connections: Vec<CompiledDynamicConnectionDefinition> = Vec::new();
        let mut memories: Vec<CompiledMemoryDefinition> = Vec::new();
        let mut hooks: Vec<CompiledHookDefinition> = Vec::new();
        let mut schedules: Vec<CompiledScheduleDefinition> = Vec::new();
        let mut schedule_collections: Vec<CompiledScheduleCollectionDefinition> = Vec::new();
        // Generated families may be encountered after a disabled authored tool in registry order.
        let mut unmatched_disabled_tools: Vec<(String, String)> = Vec::new();
        let mut channels: Vec<CompiledChannelDefinition> = Vec::new();
        let mut sandbox: Option<CompiledSandboxDefinition> = None;
        let mut selected_source_ids = state.composed.selected_source_ids();
        let agent_root = input.manifest.agent_root.clone();
        let ordered_candidates = state.ordered_candidates.clone();

        for candidate in &ordered_candidates {
            if !selected_source_ids.contains(&candidate.source_id) {
                continue;
            }
            let Some(entry) = state
                .sources_by_source_id
                .get(&candidate.source_id)
                .cloned()
            else {
                continue;
            };
            let binding = state.bindings.get(&candidate.source_id).cloned();
            let evaluation = &state.evaluation;
            let module_options = || module_load_options(&binding, evaluation, &candidate.source_id);
            let source_options = SourceDefinitionCompileOptions {
                binding: binding.as_ref(),
                load_namespace: Some(evaluation),
                owner: &candidate.owner,
            };
            match entry {
                ProjectedSource::Module(module) => match module.kind {
                    ProjectedModuleKind::Config | ProjectedModuleKind::Extension => {}
                    ProjectedModuleKind::Channel => {
                        let result = compile_channel_definition(
                            &agent_root,
                            &module.source,
                            &module_options()?,
                        )?;
                        match result {
                            CompiledChannelEntry::Disabled { .. } => {
                                state.composed =
                                    disable_composed_candidate(&state.composed, candidate, false)?;
                                state.bindings.shift_remove(&candidate.source_id);
                                state.evaluation.remove_binding(&candidate.source_id);
                                selected_source_ids.remove(&candidate.source_id);
                            }
                            CompiledChannelEntry::Channel { definitions } => {
                                channels.extend(definitions)
                            }
                        }
                    }
                    ProjectedModuleKind::Connection => {
                        let source = adam_discover::manifest::ConnectionSourceRef {
                            module: module.source.clone(),
                            connection_name: module.connection_name.clone().unwrap_or_default(),
                        };
                        match compile_connection_definition(
                            &agent_root,
                            &source,
                            &module_options()?,
                        )? {
                            CompiledConnectionEntry::Connection(definition) => {
                                connections.push(definition)
                            }
                            CompiledConnectionEntry::Dynamic(mut definition) => {
                                definition.extension_namespace =
                                    extension_namespace_for(&candidate.owner);
                                dynamic_connections.push(definition);
                            }
                        }
                        state.evaluation.require_runtime_entry(&candidate.source_id);
                    }
                    ProjectedModuleKind::Hook => {
                        hooks.push(compile_hook_entry(&module.source, &module_options()?)?);
                        state.evaluation.require_runtime_entry(&candidate.source_id);
                    }
                    ProjectedModuleKind::Instrumentation => {
                        // Instrumentation providers are not (yet) modeled as a first-class
                        // compiled resource — `adam::serve` reads them back from the compiled
                        // binding whose logical_path starts with `instrumentation/`
                        // (`finalize_bindings()` derives that binding from the selected
                        // candidate below), matching the Config/Extension no-op arms above.
                        state.evaluation.require_runtime_entry(&candidate.source_id);
                    }
                    ProjectedModuleKind::Instructions => {
                        match compile_module_instructions(&module.source, &source_options)? {
                            CompiledInstructionsEntry::Instructions(definition) => {
                                instructions.push(definition)
                            }
                            CompiledInstructionsEntry::Dynamic(definition) => {
                                dynamic_instructions.push(definition);
                                state.evaluation.require_runtime_entry(&candidate.source_id);
                            }
                        }
                    }
                    ProjectedModuleKind::Memory => {
                        memories.push(compile_memory_definition(
                            &module.source,
                            &module_options()?,
                        )?);
                        state.evaluation.require_runtime_entry(&candidate.source_id);
                    }
                    ProjectedModuleKind::Sandbox => {
                        let compiled = compile_sandbox_definition(
                            &agent_root,
                            &module.source,
                            &module_options()?,
                            self.env.project_source,
                        )?;
                        if compiled.inherits_parent != Some(true) {
                            state.evaluation.require_runtime_entry(&candidate.source_id);
                        }
                        sandbox = Some(compiled);
                    }
                    ProjectedModuleKind::Schedule => {
                        match compile_schedule_entry(&module.source, &source_options)? {
                            CompiledScheduleEntry::Static(schedule) => {
                                if schedule.has_run {
                                    state.evaluation.require_runtime_entry(&candidate.source_id);
                                }
                                schedules.push(schedule);
                            }
                            CompiledScheduleEntry::Collections(collections) => {
                                state.evaluation.require_runtime_entry(&candidate.source_id);
                                schedule_collections.extend(collections);
                            }
                        }
                    }
                    ProjectedModuleKind::Skill => {
                        match compile_module_skill(&module.source, &source_options)? {
                            CompiledSkillEntry::Skill(definition) => skills.push(definition),
                            CompiledSkillEntry::Dynamic(mut definition) => {
                                definition.extension_namespace =
                                    extension_namespace_for(&candidate.owner);
                                dynamic_skills.push(definition);
                                state.evaluation.require_runtime_entry(&candidate.source_id);
                            }
                        }
                    }
                    ProjectedModuleKind::Tool => {
                        let result =
                            compile_tool_entry(&agent_root, &module.source, &module_options()?)?;
                        assert_framework_tool_policy(candidate, &result)?;
                        match result {
                            CompiledToolEntry::Disabled { name } => {
                                let allow_unmatched = can_disable_tool_without_selected_source(
                                    state,
                                    &name,
                                    &schedule_collections,
                                );
                                let replaces_source = state.composed.composition.entries.iter().any(|entry| matches!(entry,
                                    crate::source_graph::AgentSourceCompositionEntry::Shadowed { winner_source_id, .. } if winner_source_id == &candidate.source_id));
                                if !allow_unmatched && !replaces_source {
                                    unmatched_disabled_tools
                                        .push((candidate.logical_path.clone(), name.clone()));
                                }
                                state.composed = disable_composed_candidate(
                                    &state.composed,
                                    candidate,
                                    allow_unmatched || !replaces_source,
                                )?;
                                state.bindings.shift_remove(&candidate.source_id);
                                state.evaluation.remove_binding(&candidate.source_id);
                                selected_source_ids.remove(&candidate.source_id);
                            }
                            CompiledToolEntry::Tool { definition } => {
                                if definition.has_execute {
                                    state.evaluation.require_runtime_entry(&candidate.source_id);
                                }
                                tools.push(definition);
                            }
                            CompiledToolEntry::Dynamic { mut definition } => {
                                definition.extension_namespace =
                                    extension_namespace_for(&candidate.owner);
                                dynamic_tools.push(definition);
                                state.evaluation.require_runtime_entry(&candidate.source_id);
                            }
                            CompiledToolEntry::WebSearch { definition } => {
                                assert_non_extension_special_tool(candidate, "Web search")?;
                                tools.push(definition);
                            }
                        }
                    }
                },
                ProjectedSource::Resource(resource) => match &resource.source {
                    ProjectedResourceRef::Instructions(markdown) => {
                        if let CompiledInstructionsEntry::Instructions(definition) =
                            compile_markdown_instructions(markdown, &source_options)
                        {
                            instructions.push(definition);
                        }
                    }
                    ProjectedResourceRef::Schedule(markdown) => {
                        schedules.push(compile_markdown_schedule(markdown, &source_options))
                    }
                    ProjectedResourceRef::SkillMarkdown(markdown) => {
                        if let CompiledSkillEntry::Skill(definition) =
                            compile_markdown_skill(markdown, &source_options)
                        {
                            skills.push(definition);
                        }
                    }
                    ProjectedResourceRef::SkillPackage(package) => {
                        if let CompiledSkillEntry::Skill(definition) =
                            compile_skill_package(package, &source_options)
                        {
                            skills.push(definition);
                        }
                    }
                },
            }
        }

        let Some(sandbox) = sandbox else {
            return Err(compile_err!(
                "Agent node \"{}\" has no selected sandbox source.",
                input.node_id
            ));
        };
        assert_unique_by(&tools, |tool| &tool.name, "tool name")?;
        assert_unique_by(&dynamic_tools, |tool| &tool.slug, "dynamic tool slug")?;
        assert_unique_by(&connections, |c| &c.connection_name, "connection name")?;
        assert_unique_by(&dynamic_connections, |c| &c.slug, "dynamic connection slug")?;
        assert_unique_by(&skills, |skill| &skill.name, "skill name")?;

        let sources: IndexMap<String, _> = state
            .ordered_candidates
            .iter()
            .map(|candidate| {
                (
                    candidate.source_id.clone(),
                    describe_agent_source_candidate(candidate),
                )
            })
            .collect();
        let channel_routes = create_compiled_channel_route_plan(ChannelRoutePlanInput {
            bindings: &state.bindings,
            channels: &channels,
            diagnostics: Some(&mut self.diagnostics),
            node_id: &input.node_id,
            sources: &sources,
        })?;
        for channel in &channel_routes.effective {
            state.evaluation.require_runtime_entry(&channel.source_id);
        }
        let extension_mounts =
            compile_extension_mounts(input.manifest, &state.composed, self.env.grammar);
        for mount in &extension_mounts {
            state
                .evaluation
                .require_runtime_entry(&mount.mount_source_id);
        }
        for (path, name) in unmatched_disabled_tools {
            if !can_disable_tool_without_selected_source(state, &name, &schedule_collections) {
                return Err(compile_err!(
                    "Source \"{}\" disables a slot with no lower-precedence source.",
                    path
                ));
            }
        }
        let bindings = state.evaluation.finalize_bindings()?;
        Ok(CreateCompiledAgentResourcesInput {
            agent_root: input.manifest.agent_root.clone(),
            app_root: input.manifest.app_root.clone(),
            bindings,
            channel_routes,
            connections,
            dynamic_connections,
            diagnostics_summary: Some(summarize_compiler_diagnostics(&self.diagnostics)),
            source_composition: state.composed.composition.clone(),
            dynamic_instructions,
            dynamic_skills,
            dynamic_tools,
            extension_mounts,
            hooks,
            memories,
            remote_agents: vec![],
            sandbox: Some(sandbox),
            sandbox_workspaces: input
                .manifest
                .sandbox_workspaces
                .iter()
                .map(|workspace| CompiledSandboxWorkspace {
                    logical_path: workspace.logical_path.clone(),
                    root_entries: workspace.root_entries.clone(),
                    source_id: workspace.source_id.clone(),
                    source_path: workspace.source_path.clone(),
                })
                .collect(),
            schedules,
            schedule_collections,
            skills,
            instructions,
            tools,
            workspace_resource_root: None,
        })
    }
}

fn module_load_options<'b>(
    binding: &'b Option<crate::source_graph::AgentModuleBinding>,
    evaluation: &'b NodeModuleEvaluationContext<'_>,
    source_id: &str,
) -> CompileResult<ModuleBackedDefinitionLoadOptions<'b>> {
    match binding.as_ref() {
        Some(binding) => Ok(ModuleBackedDefinitionLoadOptions {
            binding,
            load_namespace: evaluation,
        }),
        None => Err(compile_err!(
            "Source \"{source_id}\" has no selected binding."
        )),
    }
}

fn load_selected_config(
    graph: &ComposedNodeSourceGraph,
    evaluation: &NodeModuleEvaluationContext<'_>,
) -> CompileResult<SelectedNodeConfig> {
    let Some(candidate) = graph
        .composed
        .selected
        .get("agent")
        .filter(|c| c.is_module())
    else {
        return Err(compile_err!(
            "Every local agent node requires a selected module-backed agent.ts source."
        ));
    };
    let binding = create_agent_module_binding(candidate);
    let Some(ProjectedSource::Module(projected)) =
        graph.sources_by_source_id.get(&candidate.source_id)
    else {
        return Err(compile_err!(
            "Selected agent config source \"{}\" was not projected.",
            candidate.source_id
        ));
    };
    let source = projected.source.clone();
    let definition = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: &binding,
        display_path: None,
        kind: "agent config",
        load_namespace: evaluation,
        source: &source,
    })?;
    Ok(SelectedNodeConfig {
        binding,
        candidate: candidate.clone(),
        definition,
        source,
    })
}
