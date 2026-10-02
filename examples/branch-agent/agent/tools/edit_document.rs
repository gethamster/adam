use adam::prelude::*;
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub operation_id: String,
    pub expected_sequence: i64,
    pub find: String,
    pub replacement: String,
}
#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub document: serde_json::Value,
}
/// Replace one exact, unique text passage in this discussion's document using a collaborative delta.
/// Read first; stale sequences are rejected. Reuse operation_id after an uncertain response.
#[adam::tool]
pub async fn edit_document(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let session = ctx.session();
    let auth = session
        .auth
        .current
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Verified session is required"))?;
    Ok(Output{document:branch_agent::foundry_tools::request(auth,&session.id,"edit",serde_json::json!({"operationId":input.operation_id,"expectedSequence":input.expected_sequence,"find":input.find,"replacement":input.replacement})).await?})
}
