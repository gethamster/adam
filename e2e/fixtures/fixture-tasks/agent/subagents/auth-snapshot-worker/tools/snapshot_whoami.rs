use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub current: Option<String>,
    pub initiator: Option<String>,
}

/// Report the current and initiating principals for this child session
/// (`agent/subagents/auth-snapshot-worker/tools/snapshot_whoami.ts`).
#[adam::tool]
pub async fn snapshot_whoami(_input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let session = ctx.session();
    Ok(Output {
        current: session.auth.current.as_ref().map(|auth| auth.principal_id.clone()),
        initiator: session
            .auth
            .initiator
            .as_ref()
            .map(|auth| auth.principal_id.clone()),
    })
}
