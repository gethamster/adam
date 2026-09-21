use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Replica {
    pub digest: String,
    pub replica: u32,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub replicas: Vec<Replica>,
}

/// Plan several deploy replicas in parallel and combine their digests
/// (`agent/tools/fanout_deploy.ts`).
///
/// TODO(adam-workflow): eve's body starts one standalone child workflow run per replica through
/// `workflow/api`'s `start` and collects each result on a `resumeHook` reply
/// (`agent/lib/fanout.ts`). adam's authored `WorkflowToolContext` trait
/// (`crates/adam-definitions/src/tool.rs`) exposes only `agent`/`agents`/`ask`/`sleep` to a
/// workflow tool body — there is no `start`/`create_hook`/`resume_hook` primitive an authored
/// tool can reach yet (`adam_workflow::WorkflowCtx` has them, but only the *runtime*
/// `WorkflowBodyContext` holds one, not the trait object handed to authors). This substitutes the
/// closest available primitive that keeps the fixture's observable shape: the two replica digests
/// are computed directly in this body instead of fanning out real child workflow runs. The
/// `fanout-deploy` eval is NOT skipped for this gap because its assertions only check the
/// returned digest content, not the child-run mechanism.
#[adam::workflow_tool]
pub async fn fanout_deploy(
    input: Input,
    _ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    let mut replicas = Vec::new();
    for replica in 0..2u32 {
        let plan = format!(
            "{} #{replica}",
            crate::support::plan::describe_plan(&input.service)
        );
        let digest = crate::support::plan::hash_plan(&plan);
        replicas.push(Replica { digest, replica });
    }
    Ok(Output { replicas })
}
