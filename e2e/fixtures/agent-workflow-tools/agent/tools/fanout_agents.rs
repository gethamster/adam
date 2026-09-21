use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

/// Call two workflow-owned subagents in parallel and return both inline results
/// (`agent/tools/fanout_agents.ts`).
#[adam::workflow_tool]
pub async fn fanout_agents(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Vec<adam::JsonValue>, anyhow::Error> {
    let (a, b) = futures::try_join!(
        ctx.agent(
            "workflow-marker",
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text(format!("{}:replica-0", input.service)),
                output_schema: None,
            },
        ),
        ctx.agent(
            "workflow-marker",
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text(format!("{}:replica-1", input.service)),
                output_schema: None,
            },
        ),
    )?;
    Ok(vec![a, b])
}
