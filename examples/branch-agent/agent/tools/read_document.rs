use adam::prelude::*;
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}
#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub document: serde_json::Value,
}
/// Read the document belonging to this Foundry artifact discussion, including its current sequence.
/// Other documents and personal sources are outside this capability.
#[adam::tool]
pub async fn read_document(_input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let session = ctx.session();
    let auth = session
        .auth
        .current
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Verified session is required"))?;
    Ok(Output {
        document: branch_agent::foundry_tools::request(
            auth,
            &session.id,
            "read",
            serde_json::json!({}),
        )
        .await?,
    })
}
