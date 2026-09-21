//! The workflow-tool-run workflow (`execution/tools/workflow/workflow.ts`).
//!
//! One run owns admission, command intake, body execution and settlement for one authored
//! workflow-tool call. It claims its own hook so the owner can cancel it, executes the registered
//! body, and resumes the owner's inbox with the outcome.

use adam_definitions::context::CancelToken;
use adam_protocol::{JsonValue, is_workflow_tool_run_control_message};
use adam_workflow::{HookOptions, WorkflowCtx, WorkflowError};
use futures::FutureExt;

use crate::tools::workflow::body::{create_workflow_body_ref, execute_workflow_body};
use crate::tools::workflow::types::WorkflowToolRunInput;

/// Owns one authored workflow-tool call for its whole lifetime.
pub async fn workflow_tool_run_workflow(
    ctx: WorkflowCtx,
    input: JsonValue,
) -> Result<JsonValue, WorkflowError> {
    let input: WorkflowToolRunInput = serde_json::from_value(input).map_err(|error| {
        WorkflowError::failed(format!("invalid workflow tool run input: {error}"))
    })?;
    let control = ctx.create_hook(HookOptions {
        token: Some(input.hook_token.clone()),
        is_system: true,
        ..Default::default()
    });
    let abort = CancelToken::new();

    // The body runs against the control hook: a cancel that arrives first wins, and the body's
    // own result wins otherwise.
    let body = execute_workflow_body(&ctx, &input, abort.clone()).fuse();
    let mut body = std::pin::pin!(body);
    let result = loop {
        let mut next = control.next().fuse();
        futures::select_biased! {
            outcome = body => break outcome,
            payload = next => {
                match payload {
                    Ok(payload) if is_workflow_tool_run_control_message(&payload) => {
                        abort.cancel();
                    }
                    Ok(_) => {}
                    Err(_) => {
                        // The hook was disposed or taken: the body still owns the outcome.
                    }
                }
            }
        }
    };
    control.dispose();

    let outcome = if abort.is_cancelled() {
        adam_protocol::WorkflowToolRunOutcome::Cancelled {
            reason: Some("The workflow tool run was cancelled.".into()),
        }
    } else {
        result.outcome
    };
    let from = create_workflow_body_ref(&input, &ctx.run_id());
    send_owner_message(
        &ctx,
        &input.owner.inbox,
        serde_json::json!({ "kind": "outcome", "from": from, "result": outcome }),
    )
    .await?;
    Ok(JsonValue::Null)
}

/// Resumes the owning session's inbox with one message from this run.
pub async fn send_owner_message(
    ctx: &WorkflowCtx,
    owner_inbox: &str,
    message: JsonValue,
) -> Result<(), WorkflowError> {
    let payload = serde_json::json!({ "inbox": owner_inbox, "message": message });
    ctx.step("resumeOwnerHook", payload, |step, input| async move {
        let inbox = input
            .get("inbox")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let message = input.get("message").cloned().unwrap_or(JsonValue::Null);
        // An owner that already ended cannot receive the message; the run still settles.
        let _ = step.engine().resume_hook(&inbox, message).await;
        Ok(JsonValue::Null)
    })
    .await?;
    Ok(())
}

/// Resumes one hook by token from inside a run, as a journaled step (`resumeHookStep`). A hook
/// that is already gone is not an error: the reply it carried has no reader left.
pub async fn resume_hook_step(
    ctx: &WorkflowCtx,
    token: &str,
    payload: JsonValue,
) -> Result<(), WorkflowError> {
    let input = serde_json::json!({ "token": token, "payload": payload });
    ctx.step("resumeHook", input, |step, input| async move {
        let token = input
            .get("token")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let payload = input.get("payload").cloned().unwrap_or(JsonValue::Null);
        let _ = step.engine().resume_hook(&token, payload).await;
        Ok(JsonValue::Null)
    })
    .await?;
    Ok(())
}
