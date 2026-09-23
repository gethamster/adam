//! Port of eve's `execution/tasks/cancel-notification.integration.test.ts`, with its fixture
//! workflow (`internal/testing/task-cancel-notification-workflow.ts`) rebuilt here.
//!
//! A parent session claims its own inbox, starts a task run whose executor never finishes
//! cooperative cleanup (it takes the cancel command and then sleeps an hour), and cancels it
//! through `cancel_owned_task`. No child task-view stream exists; the parent must still end up
//! with the task run cancelled (by the watchdog's hard cancel once
//! `WORKFLOW_CANCELLATION_SETTLE_MS` elapses) and a cancellation notification in its own inbox.
//!
//! eve runs this against real timers with a `SETTLE_MS + 15s` test timeout. Here the parent and
//! the task run share a [`support::World`] whose engine and store run on one `ManualClock`;
//! [`support::World::drive`] executes both runs and jumps virtual time to the next due timer, so
//! the 35 second settle window costs no wall-clock time.

#[path = "support/mod.rs"]
mod support;

use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{JsonObject, JsonValue, TaskMetadata};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::tasks::parent::dispatch::cancel_owned_task;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin,
};
use adam_workflow::executor::ExecutionOutcome;
use adam_workflow::{RunStatus, StartOptions, StepError, WorkflowCtx, WorkflowError};
use serde_json::json;

const SLOW_CANCELLED_TASK_WORKFLOW: &str = "workflow//adam-session-tests//slowCancelledTask";

fn failed(error: impl std::fmt::Display) -> WorkflowError {
    WorkflowError::failed(error.to_string())
}

/// `slowCancelledTaskWorkflow`: models a task whose executor cannot finish cooperative cleanup.
fn register_slow_cancelled_task_workflow(world: &support::World) {
    world
        .engine
        .registry()
        .register_fn(SLOW_CANCELLED_TASK_WORKFLOW, |ctx, input| {
            Box::pin(async move {
                let token = input
                    .get("taskInboxToken")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                let commands = ctx.create_hook(adam_workflow::ctx::HookOptions {
                    token: Some(token),
                    ..Default::default()
                });
                commands.get_conflict().await?;
                let delivery = commands.next().await?;
                if delivery.get("kind").and_then(JsonValue::as_str) != Some("task-command")
                    || delivery
                        .pointer("/command/kind")
                        .and_then(JsonValue::as_str)
                        != Some("cancel")
                {
                    return Err(WorkflowError::failed(
                        "Expected the task cancellation command.",
                    ));
                }
                ctx.sleep(chrono::Duration::hours(1)).await?;
                Ok(JsonValue::Null)
            })
        });
}

/// `startSlowCancelledTaskStep`: starts the slow task and waits for it to own its command inbox
/// (`waitForCommandHookOwner`), then returns the parent's index entry for it.
// A workflow body's own error type is fixed by the engine (`WorkflowError`).
#[allow(clippy::result_large_err)]
async fn start_slow_cancelled_task(
    ctx: &WorkflowCtx,
    session_id: &str,
) -> Result<BackgroundWorkflowToolRun, WorkflowError> {
    let task_id = format!("{session_id}-task");
    let task_inbox_token = format!("{session_id}:slow-cancel");
    let run_id = ctx
        .step(
            "startSlowCancelledTask",
            json!({ "taskId": task_id, "taskInboxToken": task_inbox_token }),
            |step, input| async move {
                let handle = step
                    .engine()
                    .start(SLOW_CANCELLED_TASK_WORKFLOW, input, StartOptions::default())
                    .await
                    .map_err(|error| StepError::fatal(error.to_string()))?;
                Ok(JsonValue::String(handle.run_id().to_string()))
            },
        )
        .await?
        .as_str()
        .unwrap_or_default()
        .to_string();
    // `waitForCommandHookOwner(taskInboxToken)`, bounded like `RetryUnreachable::default()`.
    let mut owned = false;
    for attempt in 0..20 {
        owned = ctx
            .step(
                "waitForCommandHookOwner",
                json!({ "token": task_inbox_token, "attempt": attempt }),
                |step, input| async move {
                    let token = input
                        .get("token")
                        .and_then(JsonValue::as_str)
                        .unwrap_or_default()
                        .to_string();
                    Ok(JsonValue::Bool(
                        step.engine().get_hook_by_token(&token).await.is_ok(),
                    ))
                },
            )
            .await?
            .as_bool()
            .unwrap_or(false);
        if owned {
            break;
        }
        ctx.sleep(chrono::Duration::milliseconds(250)).await?;
    }
    if !owned {
        return Err(WorkflowError::failed(
            "The slow task never claimed its command inbox.",
        ));
    }
    Ok(BackgroundWorkflowToolRun {
        call_id: task_id.clone(),
        tool_name: "slow-cancel".to_string(),
        origin: WorkflowToolRunOrigin {
            extra: Default::default(),
            turn_id: "turn_0".to_string(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            hook_token: task_inbox_token,
            run_id,
        },
        task: WorkflowTaskPayload::new(
            task_id,
            TaskMetadata {
                kind: "tool".to_string(),
                name: "slow-cancel".to_string(),
                extra: JsonObject::new(),
            },
            TaskAgentDispatchContext::anonymous(),
        ),
        extra: JsonObject::new(),
    })
}

/// `taskCancelNotificationWorkflow`.
#[allow(clippy::result_large_err)]
async fn task_cancel_notification_workflow(ctx: WorkflowCtx) -> Result<JsonValue, WorkflowError> {
    let session_id = ctx.run_id();
    let inbox = SessionInbox::new(ctx.clone(), session_id.clone());
    let result = async {
        inbox
            .claim_session_hook(&session_command_hook_token(&session_id))
            .await
            .map_err(failed)?;
        let entry = start_slow_cancelled_task(&ctx, &session_id).await?;

        // `cancelSlowTaskFromParentStep`.
        let session = adam_harness::types::HarnessSession {
            session_id: session_id.clone(),
            continuation_token: session_id.clone(),
            ..Default::default()
        };
        let mut cursor = SessionStateCursor::new(
            inbox.clone(),
            ctx.writable(None),
            JsonObject::new(),
            adam_session::durable_session_store::create_durable_session_state(&session),
        );
        let view = cancel_owned_task(&ctx, Some(&mut cursor), None, &entry)
            .await
            .map_err(failed)?;
        let task_run_status = ctx
            .step(
                "readTaskRunStatus",
                json!({ "runId": entry.address.run_id }),
                |step, input| async move {
                    let run_id = input
                        .get("runId")
                        .and_then(JsonValue::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let status = step
                        .engine()
                        .get_run(&run_id)
                        .status()
                        .await
                        .map_err(|error| StepError::fatal(error.to_string()))?;
                    Ok(JsonValue::String(status.as_str().to_string()))
                },
            )
            .await?;

        let notification = inbox.next().await.map_err(failed)?.ok_or_else(|| {
            WorkflowError::failed("Session inbox closed before task cancellation.")
        })?;
        Ok(json!({
            "view": serde_json::to_value(view).map_err(failed)?,
            "taskRunStatus": task_run_status,
            "notification": notification,
        }))
    }
    .await;
    inbox.dispose();
    result
}

#[tokio::test]
async fn delivers_cancellation_from_the_parent_without_a_child_task_view_stream() {
    let world = support::World::new();
    register_slow_cancelled_task_workflow(&world);
    let handle = support::start_ctx(
        &world.engine,
        "task-cancel-notification",
        task_cancel_notification_workflow,
    )
    .await;

    let outcome = world.drive(handle.run_id(), 400).await;
    assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
    let result = handle.return_value().await.expect("the parent workflow");

    assert_eq!(result["taskRunStatus"], json!("cancelled"));
    assert_eq!(result["view"]["status"], json!("cancelled"));
    let task_id = result["view"]["taskId"].as_str().expect("task id");
    let notification = &result["notification"];
    assert_eq!(notification["kind"], json!("send"));
    assert_eq!(
        notification["payload"]["message"],
        json!(format!(
            "Background task {task_id} (slow-cancel) is cancelled."
        ))
    );
    assert_eq!(
        notification["payload"]["task"],
        json!({ "views": [result["view"]] })
    );
    assert_eq!(
        notification["taskDeliveryId"],
        json!(format!("{task_id}:ready:cancelled"))
    );

    // eve's `finally`: nothing is left running.
    for run in world.runs_of(SLOW_CANCELLED_TASK_WORKFLOW).await {
        assert!(run.status.is_terminal(), "{run:?}");
    }
}
