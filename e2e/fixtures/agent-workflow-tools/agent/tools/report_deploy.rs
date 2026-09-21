use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

/// Plan a deploy in the background and report when it is ready. Background workflow tool: the
/// model gets a receipt immediately, intermediate yields are consumed as progress, and the
/// return value reaches the parent in the terminal cohort report
/// (`agent/tools/report_deploy.ts`).
#[adam::workflow_tool(background, streaming)]
pub async fn report_deploy(
    input: Input,
    _ctx: std::sync::Arc<dyn WorkflowToolContext>,
) -> impl futures::Stream<Item = Result<adam::JsonValue, anyhow::Error>> {
    async_stream::stream! {
        let plan = crate::support::plan::describe_plan(&input.service);
        yield Ok(adam::serde_json::json!({ "plan": plan }));
        yield Ok(adam::serde_json::json!({ "message": "WORKFLOW-REPORT-PROGRESS", "plan": plan }));
        let digest = crate::support::plan::hash_plan(&plan);
        yield Ok(adam::serde_json::json!({
            "digest": digest,
            "plan": plan,
            "result": "WORKFLOW-REPORT-COMPLETE",
        }));
    }
}
