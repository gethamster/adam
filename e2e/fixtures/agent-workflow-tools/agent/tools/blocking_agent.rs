use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

/// Run one subagent from a waiting workflow tool (`agent/tools/blocking_agent.ts`).
#[adam::workflow_tool]
pub async fn blocking_agent(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    Ok(ctx
        .agent(
            "workflow-marker",
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text(format!("{}:blocking", input.service)),
                output_schema: None,
            },
        )
        .await?)
}
