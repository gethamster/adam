use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

/// Invoke an internal copy of the root agent.
#[adam::workflow_tool(output_schema = false)]
pub async fn invoke_self(
    _input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<adam::JsonValue, anyhow::Error> {
    let output = ctx
        .agent(
            // eve reserves the name "agent" for the built-in root-copy target: invoking it from
            // a workflow tool recursively spawns a fresh session of this very agent.
            "agent",
            adam::AgentInput {
                agent_id: None,
                message: adam::UserContent::Text("E2E_INTERNAL_ROOT_COPY".to_string()),
                output_schema: None,
            },
        )
        .await?;
    Ok(output)
}
