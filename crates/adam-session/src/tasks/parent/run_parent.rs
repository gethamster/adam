//! Node-side admission and cancellation for session-owned workflow invocations
//! (`execution/tasks/parent/run-parent.ts`).
//!
//! Every export here runs inside a journaled `WorkflowCtx` step, so dispatch and tool steps can
//! compose them inside one durable boundary — eve's `"use step"` composition rule.

use adam_protocol::{JsonValue, TaskCommand, TaskCommandHookPayload, TaskRunInboundPayload};
use adam_workflow::{StepError, WorkflowCtx, WorkflowError};

use crate::tasks::workflow_target::is_task_workflow_target_gone_message;

/// How a sender racing a freshly started run's hook registration retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryUnreachable {
    pub attempts: u32,
    pub delay_ms: i64,
}

/// How long a freshly started run may take to register its command hook
/// (`COMMAND_HOOK_READY_TIMEOUT_MS` in eve's `execution/workflow-runtime.ts`).
pub const COMMAND_HOOK_READY_TIMEOUT_MS: i64 = 30_000;

/// Polls every 250 ms until [`COMMAND_HOOK_READY_TIMEOUT_MS`] elapses, as eve's
/// `waitForCommandHookOwner` does. A shorter window loses the race when many task runs start in
/// one batch on a loaded worker (a 10-child fan-out failed with "never claimed its command
/// inbox" after the previous 5 s budget).
impl Default for RetryUnreachable {
    fn default() -> Self {
        const DELAY_MS: i64 = 250;
        RetryUnreachable {
            attempts: (COMMAND_HOOK_READY_TIMEOUT_MS / DELAY_MS) as u32,
            delay_ms: DELAY_MS,
        }
    }
}

/// Whether one command reached the run that owns a task inbox.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskCommandDelivery {
    /// The owning run accepted the command; this is its run id.
    Delivered { run_id: String },
    /// The hook is not resumable: the run already finished and disposed it, or (right after
    /// creation) it has not registered the hook yet and the caller exhausted its retries.
    Unreachable,
}

impl TaskCommandDelivery {
    pub fn run_id(&self) -> Option<&str> {
        match self {
            TaskCommandDelivery::Delivered { run_id } => Some(run_id),
            TaskCommandDelivery::Unreachable => None,
        }
    }
    pub fn is_delivered(&self) -> bool {
        matches!(self, TaskCommandDelivery::Delivered { .. })
    }
}

/// Resolves the task run that won ownership of one replay-stable command token
/// (`waitForTaskCommandOwner` → `waitForCommandHookOwner`): it reads the hook's owner, polling
/// until [`COMMAND_HOOK_READY_TIMEOUT_MS`] while the freshly started run registers it, and
/// delivers nothing. The `ready` handshake belongs to `acknowledgeDelegatedTasksStep` alone, after
/// the parent committed: a run admitted earlier would run its body — and could finish, disposing
/// its inbox — before the parent indexed the task.
pub async fn wait_for_task_command_owner(
    ctx: &WorkflowCtx,
    task_inbox_token: &str,
) -> Result<Option<String>, WorkflowError> {
    let retry = RetryUnreachable::default();
    for attempt in 0..retry.attempts.max(1) {
        let owner = ctx
            .step(
                "waitForTaskCommandOwner",
                serde_json::json!({ "token": task_inbox_token, "attempt": attempt }),
                |step, input| async move {
                    let token = input
                        .get("token")
                        .and_then(JsonValue::as_str)
                        .unwrap_or_default()
                        .to_string();
                    // Only a missing hook means "no owner yet"; a storage failure is not
                    // missing ownership (`waitForCommandHookOwner` rethrows it).
                    match step.engine().get_hook_by_token(&token).await {
                        Ok(hook) => Ok(JsonValue::String(hook.run_id)),
                        Err(adam_workflow::WorldError::HookNotFound(_)) => Ok(JsonValue::Null),
                        Err(error) => Err(adam_workflow::StepError::failed(error.to_string())),
                    }
                },
            )
            .await?;
        if let Some(run_id) = owner.as_str() {
            return Ok(Some(run_id.to_string()));
        }
        ctx.sleep(chrono::Duration::milliseconds(retry.delay_ms))
            .await?;
    }
    Ok(None)
}

/// The retry `acknowledgeDelegatedTasksStep` and `rejectDelegatedDispatch` give a task inbox
/// (`{ attempts: 20, delayMs: 250 }`): the owner already claimed it, so unreachable soon means the
/// task finished.
pub const DELEGATED_TASK_COMMAND_RETRY: RetryUnreachable = RetryUnreachable {
    attempts: 20,
    delay_ms: 250,
};

/// Submits one command to a task run (`sendTaskCommand`).
pub async fn send_task_command(
    ctx: &WorkflowCtx,
    task_inbox_token: &str,
    command: &TaskCommand,
    retry_unreachable: Option<RetryUnreachable>,
) -> Result<TaskCommandDelivery, WorkflowError> {
    send_task_command_to_owner(ctx, task_inbox_token, command, retry_unreachable).await
}

/// Delivers one command and returns the accepting task workflow's run id
/// (`sendTaskCommandToOwner`).
pub async fn send_task_command_to_owner(
    ctx: &WorkflowCtx,
    task_inbox_token: &str,
    command: &TaskCommand,
    retry_unreachable: Option<RetryUnreachable>,
) -> Result<TaskCommandDelivery, WorkflowError> {
    let payload = TaskCommandHookPayload {
        kind: Default::default(),
        command: command.clone(),
    };
    let retry = retry_unreachable.unwrap_or(RetryUnreachable {
        attempts: 1,
        delay_ms: 250,
    });
    let attempts = retry.attempts.max(1);
    let mut attempt = 0u32;
    loop {
        let step_payload = serde_json::json!({
            "token": task_inbox_token,
            "payload": payload,
            "attempt": attempt,
        });
        let outcome = ctx
            .step("sendTaskCommand", step_payload, |step, input| async move {
                let token = input
                    .get("token")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                let hook_payload = input.get("payload").cloned().unwrap_or(JsonValue::Null);
                match step.engine().resume_hook(&token, hook_payload).await {
                    Ok(resumed) => Ok(JsonValue::String(resumed.run_id)),
                    Err(error) if error.is_inactive_target() => Ok(JsonValue::Null),
                    Err(error) => Err(StepError::failed(error.to_string())),
                }
            })
            .await;
        let value = match outcome {
            Ok(value) => value,
            // A step failure that is itself a "target gone" verdict is the unreachable signal.
            Err(error) if is_task_workflow_target_gone_message(&error.to_string()) => {
                JsonValue::Null
            }
            Err(error) => return Err(error),
        };
        if let Some(run_id) = value.as_str() {
            return Ok(TaskCommandDelivery::Delivered {
                run_id: run_id.to_string(),
            });
        }
        attempt += 1;
        if attempt >= attempts {
            return Ok(TaskCommandDelivery::Unreachable);
        }
        ctx.sleep(chrono::Duration::milliseconds(retry.delay_ms))
            .await?;
    }
}

/// Hands one non-command inbound payload to a task run (`sendTaskInboundPayload`).
///
/// Used for payloads the run must act on before it may record them — today only answered input
/// batches, which it forwards to the child first. `Unreachable` means the task already finished
/// and disposed its hook, so the payload is stale by definition.
pub async fn send_task_inbound_payload(
    ctx: &WorkflowCtx,
    task_inbox_token: &str,
    payload: &TaskRunInboundPayload,
) -> Result<TaskCommandDelivery, WorkflowError> {
    let step_payload = serde_json::json!({ "token": task_inbox_token, "payload": payload });
    let outcome = ctx
        .step(
            "sendTaskInboundPayload",
            step_payload,
            |step, input| async move {
                let token = input
                    .get("token")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                let hook_payload = input.get("payload").cloned().unwrap_or(JsonValue::Null);
                match step.engine().resume_hook(&token, hook_payload).await {
                    Ok(resumed) => Ok(JsonValue::String(resumed.run_id)),
                    Err(error) if error.is_inactive_target() => Ok(JsonValue::Null),
                    Err(error) => Err(StepError::failed(error.to_string())),
                }
            },
        )
        .await;
    let value = match outcome {
        Ok(value) => value,
        Err(error) if is_task_workflow_target_gone_message(&error.to_string()) => JsonValue::Null,
        Err(error) => return Err(error),
    };
    Ok(match value.as_str() {
        Some(run_id) => TaskCommandDelivery::Delivered {
            run_id: run_id.to_string(),
        },
        None => TaskCommandDelivery::Unreachable,
    })
}
