//! `agent/lib/webhook.ts`: POSTs a deploy callback to a workflow webhook's public URL.

use std::sync::Arc;
use std::time::Duration;

use adam::{JsonValue, ToolError, WorkflowToolContext};

/// `postWorkflowCallback(url, service)`, a `"use step"` function: journaled so a replayed body
/// never posts the callback twice.
pub async fn post_workflow_callback(
    ctx: &dyn WorkflowToolContext,
    url: &str,
    service: &str,
) -> Result<(), ToolError> {
    ctx.step(
        "postWorkflowCallback",
        serde_json::json!({ "url": url, "service": service }),
        Arc::new(|input: JsonValue| {
            Box::pin(async move {
                let url = input["url"].as_str().unwrap_or_default().to_string();
                let service = input["service"].clone();
                let response = reqwest::Client::new()
                    .post(&url)
                    .json(&serde_json::json!({ "service": service }))
                    .timeout(Duration::from_secs(30))
                    .send()
                    .await
                    .map_err(|error| ToolError::message(error.to_string()))?;
                let status = response.status().as_u16();
                let text = response.text().await.unwrap_or_default();
                if status != 202 || text != "callback accepted" {
                    return Err(ToolError::message(format!(
                        "Workflow callback returned an unexpected response ({status})."
                    )));
                }
                Ok(JsonValue::Null)
            })
        }),
    )
    .await?;
    Ok(())
}
