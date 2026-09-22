//! Port of eve's `execution/tasks/parent/dispatch.test.ts`.
//!
//! `isTaskControlAction`/`is_task_control_action` is a pure predicate and ports directly.
//! `cancelOwnedTask`/`cancel_owned_task` now has its watchdog counterpart ported too:
//! `settle_workflow_tool_run_cancellation` (`crates/adam-session/src/tools/workflow/cancel.rs`)
//! polls the run's status through `ctx.now()`/`ctx.sleep` — the engine's own durable, replay-stable
//! clock — up to `WORKFLOW_CANCELLATION_SETTLE_MS`, then hard-cancels via `Engine::cancel_run`,
//! matching eve's `vi.useFakeTimers`-driven `settleWorkflowToolRunCancellation`. Because that clock
//! is real engine state rather than a mock, eve's timer-driven cases (hard-cancel after the settle
//! window, cooperative completion mid-window, retry-after-inbox-closed) are exercised below against
//! a real `Engine` + `MemoryStore` with a [`support::build_engine_with_clock`] `ManualClock`
//! (`support::pump` drives one `execute_once` at a time; the test advances the clock between pumps
//! instead of waiting on wall-clock time — see each test's doc comment for the eve case it covers).
//!
//! Not ported: eve's `invocationCallOrder` assertions (`cancelOwnedWork` before `resumeSessionInbox`,
//! `cancelRun` before `resumeSessionInbox`) have no adam equivalent to assert against — the Rust
//! port calls `cancel_task_owned_work` and then `notify_task_parent_view` as two plain, sequentially
//! awaited statements in `cancel_owned_task`, so that ordering is a property of the source text, not
//! of a mock call log. Also not ported: the "no `session`" variant of eve's raw `cancelOwnedTask`
//! (skips `resumeSessionInbox` entirely) and "retries the parent notification after the inbox is
//! gone" (needs a transient failure injected into a specific `resumeSessionInbox` call, which would
//! require `ChaosStore`-level fault injection into `notify_task_parent`'s hook resume) — the Rust
//! signature takes a `&mut SessionStateCursor` unconditionally, so every call notifies, and
//! `notify_task_parent`'s own inactive-target handling is covered by
//! `crates/adam-session/tests/tasks_child_notify.rs`.

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_protocol::{JsonObject, SessionAuth, TaskMetadata, ToolCallActionRequest, ToolCallKind};
use adam_session::error::SessionResult;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::tasks::parent::dispatch::{cancel_owned_task, is_task_control_action};
use adam_session::tasks::parent::task_cancel::{TaskExecutorCancel, TaskExecutorCancelContext};
use adam_session::tools::workflow::cancel::WORKFLOW_CANCELLATION_SETTLE_MS;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin,
};
use adam_workflow::executor::ExecutionOutcome;
use adam_workflow::{ManualClock, RunStatus};

/// Builds a fresh cursor over a synthetic `parent-session`, matching eve's fixture session in
/// `dispatch.test.ts` (`sessionId: "parent-session"`). Shared by every test below that calls
/// `cancel_owned_task` directly.
fn parent_session_cursor(ctx: &adam_workflow::WorkflowCtx) -> SessionStateCursor {
    let inbox = SessionInbox::new(ctx.clone(), "parent-session");
    let writable = ctx.writable(None);
    let session_state = adam_session::durable_session_store::create_durable_session_state(
        &adam_harness::types::HarnessSession {
            session_id: "parent-session".to_string(),
            continuation_token: "parent".to_string(),
            ..Default::default()
        },
    );
    SessionStateCursor::new(inbox, writable, JsonObject::new(), session_state)
}

/// Pumps `run_id` on `engine` until it reaches a terminal outcome, bounded by `max_pumps` (never
/// an unbounded loop): each virtual-time test only needs a handful of these to drain the
/// non-timed steps that follow a fired sleep (e.g. the hard-cancel step, then the parent
/// notification step), so a small bound is enough and still fails loudly if the workflow gets
/// stuck parked on something the test forgot to advance.
async fn pump_to_terminal(
    engine: &Arc<adam_workflow::Engine>,
    run_id: &str,
    max_pumps: usize,
) -> ExecutionOutcome {
    let mut outcome = support::pump(engine, run_id).await;
    for _ in 0..max_pumps {
        if matches!(outcome, ExecutionOutcome::Terminal(_)) {
            return outcome;
        }
        outcome = support::pump(engine, run_id).await;
    }
    outcome
}

fn entry_with_outcome(outcome: Option<serde_json::Value>) -> BackgroundWorkflowToolRun {
    let mut task = WorkflowTaskPayload::new(
        "task-1",
        TaskMetadata {
            kind: "tool".to_string(),
            name: "export".to_string(),
            extra: Default::default(),
        },
        TaskAgentDispatchContext::anonymous(),
    );
    task.outcome = outcome;
    BackgroundWorkflowToolRun {
        call_id: "task-1".to_string(),
        tool_name: "export".to_string(),
        origin: WorkflowToolRunOrigin {
            turn_id: "turn-1".to_string(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            hook_token: "task-token".to_string(),
            run_id: "task-run".to_string(),
        },
        task,
        extra: JsonObject::new(),
    }
}

mod task_control_actions {
    use super::*;

    #[test]
    fn recognizes_task_cancel_as_a_task_control() {
        let action = ToolCallActionRequest {
            call_id: "call-1".to_string(),
            input: JsonObject::new(),
            kind: ToolCallKind,
            tool_name: "task_cancel".to_string(),
        };
        assert!(is_task_control_action(&action));
    }

    #[test]
    fn does_not_recognize_task_update_as_a_task_control() {
        let action = ToolCallActionRequest {
            call_id: "call-1".to_string(),
            input: JsonObject::new(),
            kind: ToolCallKind,
            tool_name: "task_update".to_string(),
        };
        assert!(!is_task_control_action(&action));
    }
}

/// eve: "leaves child work untouched when completion won the cancellation race". The Rust
/// `cancel_owned_task` checks `read_workflow_task_view(&entry.task)`'s status before doing
/// anything: a non-cancelled terminal outcome short-circuits with the recorded view and never
/// calls `send_task_command`, the injected `TaskExecutorCancel`, or `notify_task_parent_view` —
/// so this needs no hook, no seeded run, and (unlike eve's version) no `cancel_owned_work` mock
/// to assert was never invoked, since the Rust signature only takes an `Option<&dyn
/// TaskExecutorCancel>` and passing `None` makes "never called" true by construction rather than
/// an assertion.
#[tokio::test]
async fn leaves_child_work_untouched_when_completion_won_the_cancellation_race() {
    let entry = entry_with_outcome(Some(serde_json::json!({
        "status": "completed",
        "lastOutput": { "type": "result", "data": "Finished" },
    })));

    let (_engine, result) = support::run_ctx("dispatch-completed-race", move |ctx| {
        let entry = entry.clone();
        async move {
            let mut cursor = parent_session_cursor(&ctx);
            let view = cancel_owned_task(&ctx, &mut cursor, None, &entry)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::to_value(view).expect("view serializes"))
        }
    })
    .await;

    let view = result.expect("cancel_owned_task returns the already-settled view");
    assert_eq!(view["status"], serde_json::json!("completed"));
}

/// eve: "hard-cancels a task run that does not unwind cooperatively". `task-run` never settles
/// (parked forever on an unresolved hook, like eve's `getRun` mock permanently returning
/// `"running"`); jumping the `ManualClock` past `WORKFLOW_CANCELLATION_SETTLE_MS` in one bound
/// (rather than eve's `vi.runAllTimersAsync()`) fires the pending settle sleep, `ctx.now()` catches
/// up to it, the watchdog's deadline check sees it has elapsed, and `cancel_owned_task` hard-cancels
/// `task-run` via `Engine::cancel_run` before returning the cancelled view.
#[tokio::test]
async fn hard_cancels_a_task_run_that_does_not_unwind_cooperatively() {
    let clock = Arc::new(ManualClock::new(chrono::Utc::now()));
    let engine = support::build_engine_with_clock(clock.clone());
    support::seed_running_run(&engine, "task-run").await;

    let entry = entry_with_outcome(None);
    let handle = support::start_ctx(&engine, "dispatch-hard-cancel", move |ctx| {
        let entry = entry.clone();
        async move {
            let mut cursor = parent_session_cursor(&ctx);
            let view = cancel_owned_task(&ctx, &mut cursor, None, &entry)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::to_value(view).expect("view serializes"))
        }
    })
    .await;

    // Sends the cancel command (unreachable: no hook is seeded at "task-token"), reads
    // `task-run`'s status ("running"), and parks on the settle loop's first 250ms sleep.
    let outcome = support::pump(&engine, handle.run_id()).await;
    assert!(
        matches!(outcome, ExecutionOutcome::Parked { .. }),
        "expected the settle loop to park on its first sleep, got {outcome:?}"
    );
    assert_eq!(
        engine.get_run("task-run").status().await.unwrap(),
        RunStatus::Running
    );

    clock.advance(chrono::Duration::milliseconds(
        WORKFLOW_CANCELLATION_SETTLE_MS + 1,
    ));
    let outcome = pump_to_terminal(&engine, handle.run_id(), 8).await;
    assert!(
        matches!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed)),
        "expected cancel_owned_task's own run to finish, got {outcome:?}"
    );

    let view = handle
        .return_value()
        .await
        .expect("cancel_owned_task returns the cancelled view");
    assert_eq!(view["status"], serde_json::json!("cancelled"));
    assert_eq!(
        engine.get_run("task-run").status().await.unwrap(),
        RunStatus::Cancelled,
        "the stuck task-run must be hard-cancelled once the settle window elapses"
    );
}

/// eve: "allows cleanup lasting longer than one second without force-stopping or duplicating
/// delivery" / "preserves the committed parent notification when cancellation stops a slow task
/// run" (the cooperative half — the run finishes on its own before the deadline). `task-run` is
/// parked on a hook with a known token so the test can resume it mid-window to simulate the
/// child's own cleanup completing, then advances the clock only up to the next 250ms poll: the
/// watchdog's status read sees `"completed"` and returns without ever calling `Engine::cancel_run`.
#[tokio::test]
async fn cooperative_cleanup_finishing_inside_the_settle_window_avoids_a_hard_cancel() {
    let clock = Arc::new(ManualClock::new(chrono::Utc::now()));
    let engine = support::build_engine_with_clock(clock.clone());
    support::seed_hook_gated_run(&engine, "task-run", "task-run-done").await;

    let entry = entry_with_outcome(None);
    let handle = support::start_ctx(&engine, "dispatch-cooperative-settle", move |ctx| {
        let entry = entry.clone();
        async move {
            let mut cursor = parent_session_cursor(&ctx);
            let view = cancel_owned_task(&ctx, &mut cursor, None, &entry)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::to_value(view).expect("view serializes"))
        }
    })
    .await;

    let outcome = support::pump(&engine, handle.run_id()).await;
    assert!(matches!(outcome, ExecutionOutcome::Parked { .. }));
    assert_eq!(
        engine.get_run("task-run").status().await.unwrap(),
        RunStatus::Running
    );

    // Well inside the settle window (WORKFLOW_CANCELLATION_SETTLE_MS is 35s): still running.
    clock.advance(chrono::Duration::milliseconds(2_000));
    let outcome = support::pump(&engine, handle.run_id()).await;
    assert!(matches!(outcome, ExecutionOutcome::Parked { .. }));
    assert_eq!(
        engine.get_run("task-run").status().await.unwrap(),
        RunStatus::Running
    );

    // The child's own cooperative cleanup finishes now, independent of the watchdog.
    engine
        .resume_hook("task-run-done", serde_json::Value::Null)
        .await
        .expect("resume the seeded task-run hook");
    engine
        .execute_once("task-run")
        .await
        .expect("drive task-run to completion");
    assert_eq!(
        engine.get_run("task-run").status().await.unwrap(),
        RunStatus::Completed
    );

    clock.advance(chrono::Duration::milliseconds(250));
    let outcome = pump_to_terminal(&engine, handle.run_id(), 8).await;
    assert!(matches!(
        outcome,
        ExecutionOutcome::Terminal(RunStatus::Completed)
    ));

    let view = handle
        .return_value()
        .await
        .expect("cancel_owned_task returns the cancelled view");
    assert_eq!(view["status"], serde_json::json!("cancelled"));
    assert_eq!(
        engine.get_run("task-run").status().await.unwrap(),
        RunStatus::Completed,
        "cooperative completion must win the race; the watchdog must never hard-cancel it"
    );
}

/// eve: "retries child cancellation after the cancelled task's inbox has closed". The injected
/// [`TaskExecutorCancel`] fails once, then succeeds; the first `cancel_owned_task` call propagates
/// the failure (so the caller — e.g. the model's `task_cancel` retrying the same tool call — sees
/// it), and the second call, driven against the same failing-then-succeeding double, finishes the
/// cancellation. `task-run` is seeded completed throughout so the settle loop never needs the
/// watchdog timer, isolating the retry behaviour under test from the hard-cancel path exercised
/// above.
#[tokio::test]
async fn retries_child_cancellation_after_the_cancelled_tasks_inbox_has_closed() {
    struct FlakyOnceCancel {
        failed_once: std::sync::atomic::AtomicBool,
    }
    impl TaskExecutorCancel for FlakyOnceCancel {
        fn cancel_owned_work<'a>(
            &'a self,
            _input: TaskExecutorCancelContext<'a>,
        ) -> adam_definitions::BoxFuture<'a, SessionResult<()>> {
            Box::pin(async move {
                if !self
                    .failed_once
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(adam_session::error::SessionError::message(
                        "Child cancellation failed",
                    ));
                }
                Ok(())
            })
        }
    }

    let engine = support::build_engine();
    support::seed_completed_run(&engine, "task-run", serde_json::json!("done")).await;
    let cancel_owned_work = Arc::new(FlakyOnceCancel {
        failed_once: std::sync::atomic::AtomicBool::new(false),
    });

    let entry = entry_with_outcome(None);
    let first_entry = entry.clone();
    let first_cancel = Arc::clone(&cancel_owned_work);
    let (_engine, first_result) =
        support::run_ctx_on(&engine, "dispatch-retry-first", move |ctx| {
            let entry = first_entry.clone();
            let cancel_owned_work = Arc::clone(&first_cancel);
            async move {
                let mut cursor = parent_session_cursor(&ctx);
                let view =
                    cancel_owned_task(&ctx, &mut cursor, Some(cancel_owned_work.as_ref()), &entry)
                        .await
                        .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                Ok(serde_json::to_value(view).expect("view serializes"))
            }
        })
        .await;
    assert!(
        first_result.is_err(),
        "the first attempt must propagate the child's cancellation failure"
    );

    let second_entry = entry.clone();
    let (_engine, second_result) =
        support::run_ctx_on(&engine, "dispatch-retry-second", move |ctx| {
            let entry = second_entry.clone();
            let cancel_owned_work = Arc::clone(&cancel_owned_work);
            async move {
                let mut cursor = parent_session_cursor(&ctx);
                let view =
                    cancel_owned_task(&ctx, &mut cursor, Some(cancel_owned_work.as_ref()), &entry)
                        .await
                        .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                Ok(serde_json::to_value(view).expect("view serializes"))
            }
        })
        .await;
    let view = second_result.expect("the retried attempt finishes the cancellation");
    assert_eq!(view["status"], serde_json::json!("cancelled"));
}

#[test]
fn auth_helper_is_anonymous_by_default() {
    // Sanity check on the fixture helper above: TaskAgentDispatchContext::anonymous() carries a
    // default SessionAuth, matching eve's `{ auth: { current: null, initiator: null } }`.
    assert_eq!(
        TaskAgentDispatchContext::anonymous().auth,
        SessionAuth::default()
    );
}
