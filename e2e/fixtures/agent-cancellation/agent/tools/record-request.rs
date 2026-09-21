use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub marker: String,
}

/// Records a request marker with the current authenticated actor. Call only when asked to record
/// a request.
#[adam::tool(approval = "never")]
pub async fn record_request(input: Input, ctx: &dyn ToolContext) -> Result<String, anyhow::Error> {
    let actor = ctx
        .session()
        .auth
        .current
        .as_ref()
        .map(|auth| auth.principal_id.clone())
        .unwrap_or_else(|| "anonymous".to_string());
    Ok(format!("request={};actor={actor}", input.marker))
}
