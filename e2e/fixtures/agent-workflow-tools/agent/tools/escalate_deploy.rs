use adam::prelude::*;
use adam_protocol::input::{InputDisplay, InputOption, InputOptionStyle};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub service: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub decided: String,
    pub service: String,
}

/// Ask for deploy approval, but give up if no one answers in time. `ctx.ask` returns a future,
/// so the question races against a deadline: if nobody answers before the sleep, the run
/// abandons the request and returns a timeout instead of parking forever
/// (`agent/tools/escalate_deploy.ts`).
#[adam::workflow_tool]
pub async fn escalate_deploy(
    input: Input,
    ctx: &dyn WorkflowToolContext,
) -> Result<Output, anyhow::Error> {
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
    tokio::select! {
        answer = ctx.ask(request) => {
            let answer = answer?;
            let decided = if answer.option_id.as_deref() == Some("approve") { "approved" } else { "rejected" };
            Ok(Output { decided: decided.to_string(), service: input.service })
        }
        _ = ctx.sleep(600_000) => {
            Ok(Output { decided: "timed out".to_string(), service: input.service })
        }
    }
}
