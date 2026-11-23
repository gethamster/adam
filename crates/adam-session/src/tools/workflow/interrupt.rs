//! Deliver a blocking call interruption after a newly started run claims its private control hook.
use adam_protocol::JsonValue;
use adam_tasks::workflow_tool_runs::WorkflowToolRunAddress;
use adam_workflow::{StepError, WorkflowCtx, WorkflowError};

use crate::tasks::parent::run_parent::RetryUnreachable;

pub async fn interrupt_workflow_tool_run(
    ctx: &WorkflowCtx,
    run: &WorkflowToolRunAddress,
) -> Result<(), WorkflowError> {
    let retry = RetryUnreachable::default();
    for attempt in 0..retry.attempts {
        let settled = ctx
            .step(
                "interruptWorkflowToolRun",
                serde_json::json!({
                    "run":run, "attempt":attempt
                }),
                |step, input| async move {
                    let run: WorkflowToolRunAddress = serde_json::from_value(input["run"].clone())
                        .map_err(|error| StepError::fatal(error.to_string()))?;
                    let engine = step.engine();
                    let delivery = match engine.get_hook_by_token(&run.hook_token).await {
                        Ok(hook) if hook.run_id != run.run_id || !hook.is_system => {
                            return Err(StepError::fatal(
                                "The workflow interruption control hook has another owner.",
                            ));
                        }
                        Ok(_) => engine
                            .resume_hook(&run.hook_token, serde_json::json!({"kind":"interrupt"}))
                            .await
                            .map(|_| ()),
                        Err(error) => Err(error),
                    };
                    match delivery {
                        Ok(()) => return Ok(JsonValue::Bool(true)),
                        Err(error) if error.is_inactive_target() => {}
                        Err(error) => return Err(StepError::failed(error.to_string())),
                    }
                    match engine.get_run(&run.run_id).status().await {
                        Ok(status) => Ok(JsonValue::Bool(status.is_terminal())),
                        Err(error) if error.is_inactive_target() => Ok(JsonValue::Bool(true)),
                        Err(error) => Err(StepError::failed(error.to_string())),
                    }
                },
            )
            .await?;
        if settled == JsonValue::Bool(true) {
            return Ok(());
        }
        if attempt + 1 < retry.attempts {
            ctx.sleep(chrono::Duration::milliseconds(retry.delay_ms))
                .await?;
        }
    }
    Err(WorkflowError::failed(
        "The workflow run did not claim its control hook within 30 seconds; interruption was not delivered.",
    ))
}
