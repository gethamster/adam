//! Framework tool policy (`compiler/default-tool-policy.ts`).

use adam_definitions::tool::{CompiledToolHandling, DispatchAction};

use crate::error::CompileResult;
use crate::manifest::{CompiledAgentDefinition, CompiledScheduleCollectionDefinition};
use crate::node_source_state::{FinalizedNodeSourceState, PhaseOneNodeSourceState};
use crate::normalize_tool::CompiledToolEntry;
use crate::source_graph::{
    AgentSourceCandidate, AgentSourceLayer, canonical_source_slot, compose_agent_module_candidates,
};

const CONNECTION_TOOLS_SLOT: &str = "tools/connection_tools";
const CONNECTION_TOOL_SLOTS: &[&str] = &[
    CONNECTION_TOOLS_SLOT,
    "tools/connection_search",
    "tools/connection_execute",
];

pub fn assert_framework_tool_policy(
    candidate: &AgentSourceCandidate,
    result: &CompiledToolEntry,
) -> CompileResult<()> {
    let slot = canonical_source_slot(&candidate.logical_path)?;
    if candidate.layer != AgentSourceLayer::FrameworkDefault
        && CONNECTION_TOOL_SLOTS.contains(&slot.as_str())
    {
        return Err(compile_err!(
            "\"agent/{}\" is reserved. connection_search and connection_execute are framework tools that cannot be replaced or disabled; they exist only while the agent has connections. Rename the file.",
            candidate.logical_path
        ));
    }
    let expected_action = match slot.as_str() {
        "tools/task_cancel" => Some(DispatchAction::TaskCancel),
        "tools/task_wait" => Some(DispatchAction::TaskWait),
        _ => None,
    };
    if let (Some(expected), CompiledToolEntry::Tool { definition }) = (expected_action, result) {
        let matches = matches!(
            definition.behavior.as_ref().and_then(|b| b.handling.as_ref()),
            Some(CompiledToolHandling::Dispatch { action }) if *action == expected
        );
        if !matches {
            let tool_name = &slot["tools/".len()..];
            return Err(compile_err!(
                "The framework \"{tool_name}\" tool cannot be overridden. Re-export it from \"eve/tools/{tool_name}\" or disable it with disableTool()."
            ));
        }
    }
    Ok(())
}

pub fn apply_agent_tool_policy(
    phase_one: &mut PhaseOneNodeSourceState<'_>,
    config: &CompiledAgentDefinition,
) -> CompileResult<()> {
    if config.tool != Some(false) {
        return Ok(());
    }
    let overridden =
        phase_one
            .graph
            .ordered_candidates
            .iter()
            .try_fold(false, |acc, candidate| {
                Ok::<bool, crate::error::CompileError>(
                    acc || (candidate.layer != AgentSourceLayer::FrameworkDefault
                        && canonical_source_slot(&candidate.logical_path)? == "tools/agent"),
                )
            })?;
    if overridden {
        return Ok(());
    }
    let mut filtered = Vec::new();
    for candidate in &phase_one.graph.ordered_candidates {
        if candidate.layer != AgentSourceLayer::FrameworkDefault
            || canonical_source_slot(&candidate.logical_path)? != "tools/agent"
        {
            filtered.push(candidate.clone());
        }
    }
    phase_one.graph.composed = compose_agent_module_candidates(&filtered)?;
    Ok(())
}

pub fn can_disable_tool_without_selected_source(
    state: &FinalizedNodeSourceState<'_>,
    tool_name: &str,
    schedule_collections: &[CompiledScheduleCollectionDefinition],
) -> bool {
    state
        .projected
        .subagents
        .iter()
        .any(|entry| entry.source.subagent_id == tool_name)
        || schedule_collections
            .iter()
            .any(|collection| collection.tool_slot() == tool_name)
}

pub fn apply_default_tool_policy(
    phase_one: &mut PhaseOneNodeSourceState<'_>,
    config: &CompiledAgentDefinition,
) -> CompileResult<()> {
    if config.default_tools != Some(false) {
        return Ok(());
    }
    let mut overridden_slots: Vec<String> = Vec::new();
    for candidate in &phase_one.graph.ordered_candidates {
        if candidate.layer != AgentSourceLayer::FrameworkDefault {
            overridden_slots.push(canonical_source_slot(&candidate.logical_path)?);
        }
    }
    let mut filtered = Vec::new();
    for candidate in &phase_one.graph.ordered_candidates {
        let slot = canonical_source_slot(&candidate.logical_path)?;
        if candidate.layer != AgentSourceLayer::FrameworkDefault
            || !slot.starts_with("tools/")
            || slot == CONNECTION_TOOLS_SLOT
            || overridden_slots.contains(&slot)
        {
            filtered.push(candidate.clone());
        }
    }
    phase_one.graph.composed = compose_agent_module_candidates(&filtered)?;
    Ok(())
}
