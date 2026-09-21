use std::collections::BTreeMap;

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AgentMetadata {
    pub description: String,
}

/// Return the workflow's available agent metadata.
#[adam::workflow_tool]
pub async fn inspect_agents(
    _input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<BTreeMap<String, AgentMetadata>, anyhow::Error> {
    Ok(ctx
        .agents()
        .into_iter()
        .map(|(name, metadata)| {
            (
                name,
                AgentMetadata {
                    description: metadata.description,
                },
            )
        })
        .collect())
}
