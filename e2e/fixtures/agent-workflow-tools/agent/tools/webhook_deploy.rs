use adam::prelude::*;
use adam_definitions::tool::{WebhookOptions, WebhookResponse};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub callback: adam::JsonValue,
}

/// Verify a deploy callback through the public workflow webhook route
/// (`agent/tools/webhook_deploy.ts`): the body opens a webhook, POSTs to its public URL from a
/// durable step (`agent/lib/webhook.ts`), and awaits the inbound request.
#[adam::workflow_tool]
pub async fn webhook_deploy(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
    let callback = ctx.create_webhook(WebhookOptions {
        respond_with: Some(WebhookResponse::new(202, "callback accepted")),
    })?;
    callback.get_conflict().await?;
    crate::support::webhook::post_workflow_callback(ctx, callback.url(), &input.service).await?;
    let request = callback.next().await?;
    callback.dispose();
    Ok(Output {
        callback: request.json()?,
    })
}
