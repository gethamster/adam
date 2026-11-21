//! Port of eve's `execution/tasks/parent/delegate.test.ts` ("task readiness").
//!
//! eve mocks `sendTaskCommandToOwner` and `getRun` directly; adam has no such seam (see
//! `tests/support/mod.rs`), so these tests drive `acknowledge_delegated_tasks_step` against a
//! real, in-memory engine: the "delivered" case creates a real hook for the task's inbox token
//! in the same run (so `sendTaskCommandToOwner`'s `resume_hook` call succeeds locally), and the
//! "missing readiness hook" cases seed a second run under the task's `task_run_id` with the
//! status under test, exactly as eve's `getRun.mockReturnValue({ status })` stood in for.

#[path = "support/mod.rs"]
mod support;

use adam_harness::types::StartedBackgroundTask;
use adam_session::tasks::parent::delegate::acknowledge_delegated_tasks_step;
use adam_workflow::ctx::HookOptions;

#[tokio::test]
async fn acknowledges_a_generic_background_task_after_indexing() {
    let (_engine, result) = support::run_ctx("delegate-ack-delivered", |ctx| async move {
        let hook = ctx.create_hook(HookOptions {
            token: Some("task-token".to_string()),
            ..HookOptions::default()
        });
        hook.get_conflict().await?;
        acknowledge_delegated_tasks_step(
            &ctx,
            &[StartedBackgroundTask {
                reference: false,
                receipt: None,
                call_id: None,
                task_id: "task-1".to_string(),
                task_inbox_token: "task-token".to_string(),
                task_run_id: "run-1".to_string(),
            }],
        )
        .await?;
        Ok(serde_json::Value::Null)
    })
    .await;
    result.expect("acknowledge succeeds once the readiness hook resolves locally");
}

async fn missing_readiness_hook(status: &str) -> Result<(), String> {
    // Virtual time: the 30 s (120 × 250ms) unreachable-retry window costs no wall-clock time.
    let world = support::World::new();
    let engine = world.engine.clone();
    let task_run_id = format!("delegate-status-{status}");
    match status {
        "completed" => {
            support::seed_completed_run(&engine, &task_run_id, serde_json::Value::Null).await
        }
        "cancelled" => support::seed_cancelled_run(&engine, &task_run_id).await,
        "failed" => support::seed_failed_run(&engine, &task_run_id).await,
        "running" => support::seed_running_run(&engine, &task_run_id).await,
        other => panic!("unexpected status {other}"),
    }

    let task_run_id_for_body = task_run_id.clone();
    let handle = support::start_ctx(&engine, &format!("delegate-ack-{status}"), move |ctx| {
        let task_run_id = task_run_id_for_body.clone();
        async move {
            // No hook is ever created for "task-token-missing": `resume_hook` reports
            // "not found", exactly like eve's `sendTaskCommandToOwner.mockResolvedValue(undefined)`.
            acknowledge_delegated_tasks_step(
                &ctx,
                &[StartedBackgroundTask {
                    reference: false,
                    receipt: None,
                    call_id: None,
                    task_id: "task-1".to_string(),
                    task_inbox_token: "task-token-missing".to_string(),
                    task_run_id,
                }],
            )
            .await?;
            Ok(serde_json::Value::Null)
        }
    })
    .await;
    world.drive(handle.run_id(), 512).await;
    handle
        .return_value()
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn handles_a_missing_readiness_hook_when_the_run_is_completed() {
    missing_readiness_hook("completed")
        .await
        .expect("completed run resolves the readiness ack");
}

#[tokio::test]
async fn handles_a_missing_readiness_hook_when_the_run_is_cancelled() {
    missing_readiness_hook("cancelled")
        .await
        .expect("cancelled run resolves the readiness ack");
}

#[tokio::test]
async fn handles_a_missing_readiness_hook_when_the_run_is_failed() {
    let error = missing_readiness_hook("failed")
        .await
        .expect_err("failed run must not accept a stale readiness ack");
    assert!(
        error.contains("did not accept its readiness command"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn handles_a_missing_readiness_hook_when_the_run_is_running() {
    let error = missing_readiness_hook("running")
        .await
        .expect_err("a still-running run that refused the handshake must error");
    assert!(
        error.contains("did not accept its readiness command"),
        "unexpected error: {error}"
    );
}
