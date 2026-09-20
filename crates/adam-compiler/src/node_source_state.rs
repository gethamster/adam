//! Per-node source state through the two compile phases (`compiler/node-source-state.ts`).

use adam_definitions::source_ref::ModuleSourceRef;
use indexmap::IndexMap;

use crate::error::CompileResult;
use crate::module_lifecycle::NodeModuleEvaluationContext;
use crate::project_sources::{ProjectedAgentSources, ProjectedSource, ProjectedSubagentSource};
use crate::source_graph::{
    AgentModuleBinding, AgentModuleCandidate, AgentSourceBacking, AgentSourceCandidate,
    AgentSourceCompositionEntry, AgentSourceDescriptor, ComposedAgentModuleCandidates,
    create_agent_module_binding,
};

pub struct ComposedNodeSourceGraph {
    pub composed: ComposedAgentModuleCandidates,
    pub ordered_candidates: Vec<AgentSourceCandidate>,
    pub projected: ProjectedAgentSources,
    pub sources_by_source_id: IndexMap<String, ProjectedSource>,
    pub subagents_by_source_id: IndexMap<String, ProjectedSubagentSource>,
}

pub struct SelectedNodeConfig {
    pub binding: AgentModuleBinding,
    pub candidate: AgentModuleCandidate,
    pub definition: Option<adam_definitions::Export>,
    pub source: ModuleSourceRef,
}

pub struct PhaseOneNodeSourceState<'a> {
    pub evaluation: NodeModuleEvaluationContext<'a>,
    pub graph: ComposedNodeSourceGraph,
    pub selected_config: SelectedNodeConfig,
}

pub struct FinalizedNodeSourceState<'a> {
    pub bindings: IndexMap<String, AgentModuleBinding>,
    pub composed: ComposedAgentModuleCandidates,
    pub ordered_candidates: Vec<AgentSourceCandidate>,
    pub projected: ProjectedAgentSources,
    pub sources_by_source_id: IndexMap<String, ProjectedSource>,
    pub subagents_by_source_id: IndexMap<String, ProjectedSubagentSource>,
    pub evaluation: NodeModuleEvaluationContext<'a>,
}

pub fn finalize_node_source_state<'a>(
    phase_one: PhaseOneNodeSourceState<'a>,
    external_dependencies: &[String],
) -> CompileResult<FinalizedNodeSourceState<'a>> {
    let graph = phase_one.graph;
    let candidates_by_source_id: IndexMap<String, AgentSourceCandidate> = graph
        .ordered_candidates
        .iter()
        .map(|candidate| {
            (
                candidate.source_id.clone(),
                finalize_candidate_external_dependencies(candidate, external_dependencies),
            )
        })
        .collect();
    let candidate_for = |candidate: &AgentSourceCandidate| -> CompileResult<AgentSourceCandidate> {
        candidates_by_source_id
            .get(&candidate.source_id)
            .cloned()
            .ok_or_else(|| {
                compile_err!(
                    "Agent source candidate \"{}\" is missing from its node.",
                    candidate.source_id
                )
            })
    };

    let mut projected = ProjectedAgentSources {
        candidates: Vec::new(),
        resources: Vec::new(),
        subagents: Vec::new(),
    };
    for candidate in &graph.projected.candidates {
        projected.candidates.push(candidate_for(candidate)?);
    }
    for entry in &graph.projected.resources {
        let mut entry = entry.clone();
        entry.candidate = candidate_for(&entry.candidate)?;
        projected.resources.push(entry);
    }
    for entry in &graph.projected.subagents {
        let mut entry = entry.clone();
        entry.candidate = candidate_for(&entry.candidate)?;
        projected.subagents.push(entry);
    }

    let mut composed = ComposedAgentModuleCandidates {
        composition: Default::default(),
        selected: IndexMap::new(),
    };
    for entry in &graph.composed.composition.entries {
        composed.composition.entries.push(match entry {
            AgentSourceCompositionEntry::Shadowed {
                source,
                winner_source_id,
            } => AgentSourceCompositionEntry::Shadowed {
                source: finalize_descriptor_external_dependencies(source, external_dependencies),
                winner_source_id: winner_source_id.clone(),
            },
            AgentSourceCompositionEntry::Disabled { source } => {
                AgentSourceCompositionEntry::Disabled {
                    source: finalize_descriptor_external_dependencies(
                        source,
                        external_dependencies,
                    ),
                }
            }
        });
    }
    for (slot, candidate) in &graph.composed.selected {
        composed
            .selected
            .insert(slot.clone(), candidate_for(candidate)?);
    }

    let selected_source_ids = composed.selected_source_ids();
    let bindings: IndexMap<String, AgentModuleBinding> = candidates_by_source_id
        .values()
        .filter(|candidate| {
            selected_source_ids.contains(&candidate.source_id) && !candidate.backing.is_resource()
        })
        .map(|candidate| {
            (
                candidate.source_id.clone(),
                create_agent_module_binding(candidate),
            )
        })
        .collect();
    phase_one.evaluation.set_bindings(bindings.clone());

    let mut ordered_candidates = Vec::new();
    for candidate in &graph.ordered_candidates {
        ordered_candidates.push(candidate_for(candidate)?);
    }
    let mut sources_by_source_id = IndexMap::new();
    for (source_id, entry) in &graph.sources_by_source_id {
        let mut entry = entry.clone();
        *entry.candidate_mut() = candidate_for(entry.candidate())?;
        sources_by_source_id.insert(source_id.clone(), entry);
    }
    let subagents_by_source_id = projected
        .subagents
        .iter()
        .map(|entry| (entry.candidate.source_id.clone(), entry.clone()))
        .collect();

    Ok(FinalizedNodeSourceState {
        bindings,
        composed,
        ordered_candidates,
        projected,
        sources_by_source_id,
        subagents_by_source_id,
        evaluation: phase_one.evaluation,
    })
}

fn finalize_candidate_external_dependencies(
    candidate: &AgentSourceCandidate,
    external_dependencies: &[String],
) -> AgentSourceCandidate {
    let mut finalized = candidate.clone();
    finalized.backing =
        finalize_backing_external_dependencies(&candidate.backing, external_dependencies);
    finalized
}

fn finalize_descriptor_external_dependencies(
    descriptor: &AgentSourceDescriptor,
    external_dependencies: &[String],
) -> AgentSourceDescriptor {
    let mut finalized = descriptor.clone();
    finalized.backing =
        finalize_backing_external_dependencies(&descriptor.backing, external_dependencies);
    finalized
}

fn finalize_backing_external_dependencies(
    backing: &AgentSourceBacking,
    external_dependencies: &[String],
) -> AgentSourceBacking {
    match backing {
        AgentSourceBacking::Filesystem {
            external_dependencies: own,
            extension_scope,
            source_path,
        } => AgentSourceBacking::Filesystem {
            external_dependencies: crate::normalize_manifest_helpers::merge_external_dependencies(
                &[Some(external_dependencies), Some(own)],
            ),
            extension_scope: extension_scope.clone(),
            source_path: source_path.clone(),
        },
        other => other.clone(),
    }
}
