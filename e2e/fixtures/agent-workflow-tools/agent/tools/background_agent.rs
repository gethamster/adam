use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

/// Run one subagent from a background workflow tool (`agent/tools/background_agent.ts`).
#[adam::workflow_tool(background)]
pub async fn background_agent(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    Ok(ctx
        .agent(
            "workflow-marker",
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text(format!("{}:background", input.service)),
                output_schema: None,
            },
        )
        .await?)
}
