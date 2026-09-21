//! The `defineWorkflowTool` equivalent (eve's `agent/tools/inspect-agents.ts`): a `"use workflow"`
//! body that returns `ctx.agents` verbatim. adam's `WorkflowToolContext::agents()` is the same
//! metadata snapshot (`crates/adam-subagents/src/tools/metadata.rs`,
//! `resolve_workflow_agent_metadata`): it includes the reserved `"agent"` root-copy entry only
//! for the true root session (no `node_id`, no parent session), so the root-copy child invoked by
//! `tools/agent.rs` sees an empty map here — exactly what the mock model's
//! `Object.hasOwn(inspection.output, "agent")` check relies on to prove the child does not
//! recursively expose itself as a further delegation target.
//!
//! No `available_in_subagents` option: unlike the root-only `agent_router` tool, this one is
//! available everywhere (eve's `inspect-agents.ts` sets no `availableInSubagents` field either),
//! which is what lets the root-copy child call it in the first place.

use adam::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;

/// No input: mirrors eve's `{ type: "object", properties: {}, additionalProperties: false }`.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

/// Return the workflow's available agent metadata.
#[adam::workflow_tool(output_schema = false)]
pub async fn inspect_agents(
    _input: Input,
    ctx: Arc<dyn WorkflowToolContext>,
) -> Result<BTreeMap<String, adam::WorkflowAgentMetadata>, anyhow::Error> {
    Ok(ctx.agents())
}
