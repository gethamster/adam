//! Callable agent metadata for one workflow tool run (`execution/tools/subagent/metadata.ts`).

use std::collections::BTreeMap;

use adam_context::ContextReaderExt;
use adam_context::keys::{
    DurableDynamicSubagentSelectionValue, PARENT_SESSION_KEY,
    SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY, TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
};
use adam_context::{ContextContainer, ContextReader};
use adam_definitions::tool::WorkflowAgentMetadata;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_tools::AGENT_TOOL_NAME;

/// Snapshots callable agent metadata for one workflow tool run.
pub fn resolve_workflow_agent_metadata(
    ctx: &ContextContainer,
) -> BTreeMap<String, WorkflowAgentMetadata> {
    let mut agents: BTreeMap<String, WorkflowAgentMetadata> = BTreeMap::new();
    let Some(bundle) = ctx.get(&BUNDLE_KEY) else {
        return agents;
    };

    if bundle.node_id.is_none() && ctx.get(&PARENT_SESSION_KEY).is_none() {
        agents.insert(
            AGENT_TOOL_NAME.to_string(),
            WorkflowAgentMetadata {
                description: bundle
                    .resolved_agent()
                    .config
                    .as_ref()
                    .and_then(|config| config.description.clone())
                    .unwrap_or_default(),
            },
        );
    }

    for (name, registered) in &bundle.subagent_registry().subagents_by_name {
        if let Some(description) = registered.definition.description() {
            agents.insert(
                name.clone(),
                WorkflowAgentMetadata {
                    description: description.to_string(),
                },
            );
        }
    }

    for selection in effective_dynamic_selections(ctx) {
        let (prepared, description) = match &selection {
            DurableDynamicSubagentSelectionValue::Subagent {
                agent_config,
                prepared,
            } => (prepared, agent_config.description.clone()),
            DurableDynamicSubagentSelectionValue::Remote {
                prepared,
                remote_agent,
            } => (prepared, remote_agent.description.clone()),
        };
        let Some(name) = prepared
            .get("name")
            .and_then(adam_protocol::JsonValue::as_str)
        else {
            continue;
        };
        agents.insert(name.to_string(), WorkflowAgentMetadata { description });
    }

    agents
}

fn effective_dynamic_selections(
    ctx: &dyn ContextReader,
) -> Vec<DurableDynamicSubagentSelectionValue> {
    let mut effective = ctx
        .get(&SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY)
        .cloned()
        .unwrap_or_default();
    if let Some(turn) = ctx.get(&TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY) {
        for (node_id, selection) in turn {
            effective.insert(node_id.clone(), selection.clone());
        }
    }
    effective.into_values().flatten().collect()
}
