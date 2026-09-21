use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub digest: String,
    pub plan: String,
    pub tool: String,
}

/// Deploy a service after planning it durably. Waiting workflow tool: the turn parks while the
/// run hashes the plan and sleeps, then resumes with the return value as the tool result
/// (`agent/tools/deploy_service.ts`, executing the imported `deployService` from
/// `agent/lib/deploy.ts`).
#[adam::workflow_tool]
pub async fn deploy_service(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    let plan = crate::support::plan::describe_plan(&input.service);
    let digest = crate::support::plan::hash_plan(&plan);
    ctx.sleep(50).await?;
    Ok(Output {
        digest,
        plan,
        tool: ctx.tool_name().to_string(),
    })
}
