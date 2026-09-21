use adam::prelude::*;
use adam_protocol::input::{InputDisplay, InputOption, InputOptionStyle};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

/// Waiting workflow tool that asks the human mid-body. The request belongs to the run, and the
/// answer resumes the hook `ctx.ask` awaits (`agent/tools/confirm_deploy.ts`).
///
/// eve's body is an async generator (`async *execute`); adam's streaming form is the
/// `#[adam::workflow_tool(streaming)]` counterpart, whose body itself evaluates to the stream
/// (built with `async-stream`, already a workspace-pattern dependency elsewhere in adam, e.g.
/// `crates/adam-harness`) rather than a series of authored `yield` statements.
#[adam::workflow_tool(streaming)]
pub async fn confirm_deploy(
    input: Input,
    ctx: std::sync::Arc<dyn WorkflowToolContext>,
) -> impl futures::Stream<Item = Result<adam::JsonValue, anyhow::Error>> {
    async_stream::stream! {
        yield Ok(adam::serde_json::json!("awaiting approval"));

        let plan = crate::support::plan::describe_plan(&input.service);
        let request = adam::ToolInputRequest {
            allow_freeform: None,
            display: Some(InputDisplay::Confirmation),
            options: Some(vec![
                InputOption {
                    description: None,
                    id: "approve".to_string(),
                    label: "Deploy".to_string(),
                    style: Some(InputOptionStyle::Primary),
                },
                InputOption {
                    description: None,
                    id: "cancel".to_string(),
                    label: "Cancel".to_string(),
                    style: None,
                },
            ]),
            prompt: format!("Apply {plan}?"),
        };
        let answer = match ctx.ask(request).await {
            Ok(answer) => answer,
            Err(error) => {
                yield Err(anyhow::anyhow!(error.to_string()));
                return;
            }
        };

        yield Ok(adam::serde_json::json!("approval received"));
        let approved = answer.option_id.as_deref() == Some("approve");
        yield Ok(adam::serde_json::json!({ "approved": approved, "service": input.service }));
    }
}
