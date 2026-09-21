use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

/// Completes a short work item. Call when asked to complete work before answering.
#[adam::tool(approval = "never")]
pub async fn complete_work(_input: Input, _ctx: &dyn ToolContext) -> Result<String, anyhow::Error> {
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    Ok("The work item is complete.".to_string())
}
