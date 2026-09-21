use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub callback: adam::JsonValue,
}

/// Verify a deploy callback through the public workflow webhook route
/// (`agent/tools/webhook_deploy.ts`).
///
/// TODO(adam-workflow): eve's body opens a real public callback URL with `workflow`'s
/// `createWebhook`, POSTs to it over HTTP (`agent/lib/webhook.ts`), and awaits the inbound
/// request. adam's authored `WorkflowToolContext` has no `create_webhook`/public-callback
/// primitive yet (see the same gap noted in `agent/tools/fanout_deploy.rs`), so there is no way
/// for an authored tool to open one. This substitutes the closest available primitive: the
/// callback payload is constructed directly instead of round-tripping it over a real inbound HTTP
/// request. Because that public-webhook-route plumbing is exactly what `webhook-deploy.eval.ts`
/// exists to exercise, the `webhook-deploy` eval IS `t.skip`-ed for this gap rather than left
/// looking exercised when it is not.
#[adam::workflow_tool]
pub async fn webhook_deploy(
    input: Input,
    _ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output {
        callback: adam::serde_json::json!({ "service": input.service }),
    })
}
