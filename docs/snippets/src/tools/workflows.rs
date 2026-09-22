//! Backing code for `docs/tools/workflows.md`. Each workflow tool lives in its own module because
//! `#[adam::workflow_tool]` expands to a module-scoped `__adam_default()`; in a real project each
//! is its own file under `agent/tools/`.

/// `agent/tools/deploy.rs`: a waiting workflow tool that asks a human before deploying.
pub mod deploy {
    use adam::prelude::*;
    use adam_protocol::input::{InputDisplay, InputOption, InputOptionStyle};

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub service: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub deployed: bool,
        pub reason: Option<String>,
        pub url: Option<String>,
    }

    /// Deploy a service to production. Pauses for a human to approve the plan.
    #[adam::workflow_tool]
    pub async fn deploy(
        input: Input,
        ctx: &dyn WorkflowToolContext,
    ) -> Result<Output, anyhow::Error> {
        let plan = format!("Roll {} forward to the latest build.", input.service);
        let answer = ctx
            .ask(adam::ToolInputRequest {
                prompt: format!("Deploy {}?\n\n{plan}", input.service),
                display: Some(InputDisplay::Confirmation),
                options: Some(vec![
                    InputOption {
                        id: "approve".into(),
                        label: "Deploy".into(),
                        description: None,
                        style: Some(InputOptionStyle::Primary),
                    },
                    InputOption {
                        id: "cancel".into(),
                        label: "Cancel".into(),
                        description: None,
                        style: None,
                    },
                ]),
                allow_freeform: None,
            })
            .await?;

        if answer.option_id.as_deref() != Some("approve") {
            return Ok(Output {
                deployed: false,
                reason: Some("rejected".into()),
                url: None,
            });
        }
        let url = format!("https://{}.example.com", input.service);
        Ok(Output {
            deployed: true,
            reason: None,
            url: Some(url),
        })
    }
}

/// `src/support/deploy_api.rs`: a durable step helper (eve's `"use step"` function), in an
/// ordinary module reached from tool files as `crate::support::deploy_api`.
pub mod deploy_api {
    use std::sync::Arc;

    use adam::{JsonValue, ToolError, WorkflowToolContext};

    /// Starts a deploy in the external system. The body runs at least once; its result is
    /// journaled, so a replayed workflow reuses it instead of starting a second deploy.
    pub async fn start_deploy(
        ctx: &dyn WorkflowToolContext,
        service: &str,
        callback_url: &str,
    ) -> Result<String, ToolError> {
        let result = ctx
            .step(
                "startDeploy",
                serde_json::json!({ "service": service, "callbackUrl": callback_url }),
                Arc::new(|input: JsonValue| {
                    Box::pin(async move {
                        // Call your deploy API here, passing `input["callbackUrl"]` so it can
                        // report back. Return JSON; it is what a replay sees.
                        let service = input["service"].as_str().unwrap_or_default();
                        Ok(serde_json::json!({ "deployId": format!("dep_{service}") }))
                    })
                }),
            )
            .await?;
        Ok(result["deployId"].as_str().unwrap_or_default().to_string())
    }
}

/// `agent/tools/deploy_and_wait.rs`: open a webhook, hand its URL to an external system from a
/// step, then wait for the callback.
pub mod deploy_and_wait {
    use adam::prelude::*;
    use adam::{WebhookOptions, WebhookResponse};

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub service: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub deploy_id: String,
        pub status: adam::JsonValue,
    }

    /// Deploy a service and wait for the deploy system to report the result.
    #[adam::workflow_tool]
    pub async fn deploy_and_wait(
        input: Input,
        ctx: &dyn WorkflowToolContext,
    ) -> Result<Output, anyhow::Error> {
        let done = ctx.create_webhook(WebhookOptions {
            respond_with: Some(WebhookResponse::new(202, "accepted")),
        })?;
        // `None` once the minted token is registered for this run.
        done.get_conflict().await?;

        let deploy_id = super::deploy_api::start_deploy(ctx, &input.service, done.url()).await?;

        let request = done.next().await?;
        done.dispose();
        Ok(Output {
            deploy_id,
            status: request.json()?,
        })
    }
}

/// `agent/tools/review_plan.rs`: delegate to a subagent and wait for structured output.
pub mod review_plan {
    use adam::prelude::*;

    #[derive(Debug, Deserialize, JsonSchema)]
    pub struct Input {
        pub plan: String,
    }

    #[derive(Debug, Serialize, JsonSchema)]
    pub struct Output {
        pub review: adam::JsonValue,
    }

    fn review_output_schema() -> adam::JsonObject {
        serde_json::json!({
            "type": "object",
            "properties": { "risks": { "type": "array", "items": { "type": "string" } } },
            "required": ["risks"]
        })
        .as_object()
        .cloned()
        .unwrap_or_default()
    }

    /// Ask the reviewer subagent to check a deployment plan.
    #[adam::workflow_tool]
    pub async fn review_plan(
        input: Input,
        ctx: &dyn WorkflowToolContext,
    ) -> Result<Output, anyhow::Error> {
        let review = ctx
            .agent(
                "reviewer",
                adam::AgentInput {
                    message: format!(
                        "Review this deployment plan for security risks:\n\n{}",
                        input.plan
                    )
                    .into(),
                    agent_id: None,
                    output_schema: Some(review_output_schema()),
                },
            )
            .await?;
        Ok(Output { review })
    }
}
