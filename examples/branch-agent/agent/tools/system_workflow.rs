use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Foundry operation: projects.list; threads.list/get/create/command;
    /// documents.list/get/edit/checkpoints/checkpoint; conversations.get/create/message.
    pub operation: String,
    pub arguments: serde_json::Value,
}
#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub http_status: u16,
    pub data: serde_json::Value,
}
/// Collaborate through Foundry's live authorized APIs. Keep operationId stable for mutations,
/// use current expectedSequence/version, and require explicit revision-specific approval.
#[adam::tool]
pub async fn system_workflow(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let auth = ctx
        .session()
        .auth
        .current
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("External-agent authorization required"))?;
    let (http_status, data) = branch_agent::agent_access::FoundryAccess::configured()?
        .operation(auth, &input.operation, input.arguments)
        .await?;
    Ok(Output { http_status, data })
}
