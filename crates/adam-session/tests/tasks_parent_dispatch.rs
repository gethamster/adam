//! Port of eve's `execution/tasks/parent/dispatch.test.ts`.
//!
//! eve mocks `sendTaskCommand`, `resumeSessionInbox`, `getRun` and `cancelRun` and asserts on the
//! mocks' calls and `invocationCallOrder`. Every case here instead runs `cancel_owned_task` /
//! `execute_task_control_action` inside a real workflow run on a virtual-time
//! [`support::World`]: one `Engine` whose store is an [`support::observed_store::ObservedStore`]
//! over a `MemoryStore`, both sharing one `ManualClock`. The mocks map onto real, observable
//! effects:
//!
//! - `sendTaskCommand` → a `hook_received` append on the task inbox token (`task-token`), which
//!   only lands when a run is parked on that hook (`support::seed_hook_gated_run`).
//! - `resumeSessionInbox` → a `hook_received` append on the parent session's physical inbox token.
//!   The parent run claims its own inbox (`SessionInbox::claim_session_hook`) exactly as eve's
//!   session workflow does, so a notification the code under test sends really lands.
//! - `getRun(...).status` → the seeded `task-run`'s real status; `cancelRun` → a `run_cancelled`
//!   append on `task-run`.
//! - `vi.advanceTimersByTimeAsync` → [`ManualClock`] jumps between [`support::pump`]s; the
//!   cancellation watchdog (`settle_workflow_tool_run_cancellation`) paces itself on
//!   `ctx.now()`/`ctx.sleep`, which follow that clock.
//! - `invocationCallOrder` → positions in the store's ordered append log, into which an injected
//!   `TaskExecutorCancel` double pushes its own marker ([`support::observed_store::ObservedStore::mark`]).
//!
//! eve's session-less `cancelOwnedTask({ entry })` form maps to `cancel_owned_task(ctx, None, ..)`.
//!
//! One adaptation: in "retries the parent notification after the cancelled task inbox is gone"
//! eve's `resumeSessionInbox` mock rejects exactly once and the *caller* retries. adam's
//! `notifyTaskParent` is a durable step, so a single transient failure would be absorbed by the
//! step's own retry inside the same call. To keep eve's shape (first call rejects, a second call
//! re-notifies with an identical delivery) the fault stays armed for the whole first call and is
//! disarmed before the second.

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{JsonObject, SessionAuth, TaskMetadata, ToolCallActionRequest, ToolCallKind};
use adam_session::error::SessionResult;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_session::tasks::parent::dispatch::{
    cancel_owned_task, execute_task_control_action, is_task_control_action,
};
use adam_session::tasks::parent::task_cancel::{TaskExecutorCancel, TaskExecutorCancelContext};
use adam_session::tools::workflow::cancel::WORKFLOW_CANCELLATION_SETTLE_MS;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin, find_background_workflow_tool_run,
    read_workflow_task_view,
};
use adam_workflow::Clock as _;
use adam_workflow::executor::ExecutionOutcome;
use adam_workflow::{RunStatus, WorkflowCtx, WorkflowError};
use serde_json::{Value as JsonValue, json};

use support::World;
use support::observed_store::Observed;

/// The parent session every case runs as (eve's `sessionId: "parent-session"`).
const PARENT_SESSION: &str = "parent-session";

/// The physical hook token `resumeSessionInbox("eve:session:parent-session:inbox", ..)` lands on.
fn parent_inbox_token() -> String {
    session_inbox_hook_token(&session_command_hook_token(PARENT_SESSION))
}

fn failed(error: impl std::fmt::Display) -> WorkflowError {
    WorkflowError::failed(error.to_string())
}

/// Claims the parent session's own inbox inside the running parent workflow (so a
/// `notify_task_parent` delivery really lands) and builds a cursor over `session`.
async fn parent_session_cursor(
    ctx: &WorkflowCtx,
    session: adam_harness::types::HarnessSession,
) -> SessionResult<SessionStateCursor> {
    let inbox = SessionInbox::new(ctx.clone(), PARENT_SESSION);
    inbox
        .claim_session_hook(&session_command_hook_token(PARENT_SESSION))
        .await?;
    let session_state = adam_session::durable_session_store::create_durable_session_state(&session);
    Ok(SessionStateCursor::new(
        inbox,
        ctx.writable(None),
        JsonObject::new(),
        session_state,
    ))
}

fn parent_session() -> adam_harness::types::HarnessSession {
    adam_harness::types::HarnessSession {
        session_id: PARENT_SESSION.to_string(),
        continuation_token: "parent".to_string(),
        ..Default::default()
    }
}

/// Claims the parent inbox (so "no notification" is a real observation, not an absent target)
/// without handing `cancel_owned_task` a session — eve's `cancelOwnedTask({ entry })`.
async fn claim_parent_inbox(ctx: &WorkflowCtx) -> SessionResult<SessionInbox> {
    let inbox = SessionInbox::new(ctx.clone(), PARENT_SESSION);
    inbox
        .claim_session_hook(&session_command_hook_token(PARENT_SESSION))
        .await?;
    Ok(inbox)
}

fn entry_with_outcome(outcome: Option<JsonValue>) -> BackgroundWorkflowToolRun {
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
            extra: Default::default(),
            turn_id: "turn-1".to_string(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
            hook_token: "task-token".to_string(),
            run_id: "task-run".to_string(),
        },
        task,
        extra: JsonObject::new(),
    }
}

/// eve's `view` literal: the cancelled view `cancelOwnedTask` produces for `entry`.
fn cancelled_view() -> JsonValue {
    json!({
        "metadata": { "kind": "tool", "name": "export" },
        "status": "cancelled",
        "taskId": "task-1",
    })
}

/// The `{ kind: "task-command", command: { kind: "cancel" } }` payload `sendTaskCommand` delivers.
fn is_cancel_command(entry: &Observed) -> bool {
    entry
        .payload
        .as_ref()
        .and_then(|payload| payload.pointer("/command/kind"))
        .and_then(JsonValue::as_str)
        == Some("cancel")
}

/// A `TaskExecutorCancel` double that fails its first call and records every call as a
/// `cancelOwnedWork` marker in the store's ordered log (eve's
/// `vi.fn().mockRejectedValueOnce(..).mockResolvedValueOnce(undefined)`).
struct FlakyOnceCancel {
    store: Arc<support::observed_store::ObservedStore>,
    failed_once: std::sync::atomic::AtomicBool,
}

impl TaskExecutorCancel for FlakyOnceCancel {
    fn cancel_owned_work<'a>(
        &'a self,
        _input: TaskExecutorCancelContext<'a>,
    ) -> adam_definitions::BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            self.store.mark("cancelOwnedWork");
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

/// Starts a parent run whose body cancels `entry` against the parent session (or, with
/// `with_session == false`, session-less), returning the started handle.
async fn start_cancel(
    world: &World,
    run_id: &str,
    entry: BackgroundWorkflowToolRun,
    with_session: bool,
    cancel_owned_work: Option<Arc<dyn TaskExecutorCancel>>,
) -> adam_workflow::RunHandle {
    support::start_ctx(&world.engine, run_id, move |ctx| {
        let entry = entry.clone();
        let cancel_owned_work = cancel_owned_work.clone();
        async move {
            let view = if with_session {
                let mut cursor = parent_session_cursor(&ctx, parent_session())
                    .await
                    .map_err(failed)?;
                cancel_owned_task(
                    &ctx,
                    Some(&mut cursor),
                    cancel_owned_work.as_deref(),
                    &entry,
                )
                .await
            } else {
                let _inbox = claim_parent_inbox(&ctx).await.map_err(failed)?;
                cancel_owned_task(&ctx, None, cancel_owned_work.as_deref(), &entry).await
            }
            .map_err(failed)?;
            Ok(serde_json::to_value(view).expect("view serializes"))
        }
    })
    .await
}

/// Advances virtual time in 250ms steps (one watchdog poll each), pumping `run_id` after each,
/// until the clock reaches `until` — eve's `vi.advanceTimersByTimeAsync(ms)` over the settle loop.
async fn advance_polls_until(world: &World, run_id: &str, until: chrono::DateTime<chrono::Utc>) {
    while world.clock.now() + chrono::Duration::milliseconds(250) <= until {
        world.clock.advance(chrono::Duration::milliseconds(250));
        let outcome = support::pump(&world.engine, run_id).await;
        assert!(
            matches!(outcome, ExecutionOutcome::Parked { .. }),
            "the watchdog must keep polling before its deadline, got {outcome:?}"
        );
    }
    world.clock.set(until);
}

mod task_cancellation {
    use super::*;

    /// eve: "cancels a live task despite an unrelated malformed retained result". The session
    /// indexes two tasks: an unrelated `old` one whose retained outcome is malformed (a bare
    /// `{status: "completed"}`), and the live `task-1`. Cancelling `task-1` must not trip over
    /// `old`, must record `task-1`'s cancelled view on the session, and must send exactly one
    /// cancel command to `task-1`'s inbox.
    #[tokio::test]
    async fn cancels_a_live_task_despite_an_unrelated_malformed_retained_result() {
        let world = World::new();
        support::seed_hook_gated_run(&world.engine, "task-run", "task-token").await;

        let session = adam_harness::types::HarnessSession {
            state: json!({
                "eve.workflowTool": {
                    "version": 3,
                    "runs": [
                        {
                            "callId": "old",
                            "toolName": "export",
                            "lifetime": "session",
                            "origin": { "turnId": "turn-1", "stepIndex": 0 },
                            "address": { "runId": "task-run", "hookToken": "task-token" },
                            "task": {
                                "dispatchContext": { "auth": { "current": null, "initiator": null } },
                                "metadata": { "kind": "tool", "name": "export" },
                                "taskId": "old",
                                "outcome": { "status": "completed" },
                            },
                        },
                        {
                            "callId": "task-1",
                            "toolName": "export",
                            "lifetime": "session",
                            "origin": { "turnId": "turn-1", "stepIndex": 0 },
                            "address": { "runId": "task-run", "hookToken": "task-token" },
                            "task": {
                                "dispatchContext": { "auth": { "current": null, "initiator": null } },
                                "metadata": { "kind": "tool", "name": "export" },
                                "taskId": "task-1",
                            },
                        },
                    ],
                },
            })
            .as_object()
            .cloned(),
            ..parent_session()
        };

        let handle = support::start_ctx(&world.engine, "dispatch-malformed-retained", move |ctx| {
            let session = session.clone();
            async move {
                let mut cursor = parent_session_cursor(&ctx, session).await.map_err(failed)?;
                let action = ToolCallActionRequest {
                    parent_call_id: None,
                    call_id: "cancel".to_string(),
                    input: json!({ "taskIds": ["task-1"] })
                        .as_object()
                        .cloned()
                        .unwrap_or_default(),
                    kind: ToolCallKind,
                    tool_name: "task_cancel".to_string(),
                };
                execute_task_control_action(&ctx, &mut cursor, None, &action)
                    .await
                    .map_err(failed)?;
                let state = cursor.session_state().session().state.clone();
                let recorded =
                    find_background_workflow_tool_run(state.as_ref(), "task-1").map_err(failed)?;
                let view = match &recorded {
                    Some(entry) => read_workflow_task_view(&entry.task).map_err(failed)?,
                    None => None,
                };
                Ok(json!({
                    "recorded": recorded.is_some(),
                    "view": serde_json::to_value(view).expect("view serializes"),
                }))
            }
        })
        .await;

        let outcome = world.drive(handle.run_id(), 64).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        let value = handle.return_value().await.expect("the control succeeds");
        assert_eq!(value["recorded"], json!(true));
        assert_eq!(value["view"]["status"], json!("cancelled"));

        // `sendTaskCommand` toHaveBeenCalledExactlyOnceWith({ command: { kind: "cancel" },
        // taskInboxToken: "task-token" }).
        let commands = world.store.resumes_of("task-token");
        assert_eq!(commands.len(), 1, "exactly one command: {commands:?}");
        assert!(is_cancel_command(&commands[0]), "{commands:?}");
    }

    /// eve: "signals cancellation before stopping task-owned work" — the session-less form. The
    /// cancel command is the first thing `task-token` receives, the run that honours it is never
    /// force-stopped, and without a session no parent notification is queued.
    #[tokio::test]
    async fn signals_cancellation_before_stopping_task_owned_work() {
        let world = World::new();
        support::seed_hook_gated_run(&world.engine, "task-run", "task-token").await;

        let handle = start_cancel(
            &world,
            "dispatch-sessionless",
            entry_with_outcome(None),
            false,
            None,
        )
        .await;
        let outcome = world.drive(handle.run_id(), 64).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        assert_eq!(
            handle.return_value().await.expect("cancelled view"),
            cancelled_view()
        );

        let commands = world.store.resumes_of("task-token");
        assert!(
            commands.first().is_some_and(is_cancel_command),
            "{commands:?}"
        );
        assert!(world.store.cancellations_of("task-run").is_empty());
        assert!(world.store.resumes_of(&parent_inbox_token()).is_empty());
    }

    /// eve: "retries child cancellation after the cancelled task's inbox has closed". The
    /// injected [`TaskExecutorCancel`] fails once, then succeeds. The first call propagates the
    /// failure and queues no parent notification; the retry (whose cancel command is now
    /// unreachable) still finishes the cancellation and notifies the parent exactly once — after
    /// the second `cancelOwnedWork` call (eve's `invocationCallOrder` assertion).
    #[tokio::test]
    async fn retries_child_cancellation_after_the_cancelled_tasks_inbox_has_closed() {
        let world = World::new();
        support::seed_completed_run(&world.engine, "task-run", json!("done")).await;
        let cancel_owned_work: Arc<dyn TaskExecutorCancel> = Arc::new(FlakyOnceCancel {
            store: world.store.clone(),
            failed_once: std::sync::atomic::AtomicBool::new(false),
        });

        let first = start_cancel(
            &world,
            "dispatch-retry-first",
            entry_with_outcome(None),
            true,
            Some(cancel_owned_work.clone()),
        )
        .await;
        let outcome = world.drive(first.run_id(), 64).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Failed));
        let error = first.return_value().await.expect_err("first attempt fails");
        assert!(
            error.to_string().contains("Child cancellation failed"),
            "{error}"
        );
        assert!(world.store.resumes_of(&parent_inbox_token()).is_empty());

        let second = start_cancel(
            &world,
            "dispatch-retry-second",
            entry_with_outcome(None),
            true,
            Some(cancel_owned_work),
        )
        .await;
        let outcome = world.drive(second.run_id(), 64).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        assert_eq!(
            second.return_value().await.expect("the retry finishes"),
            cancelled_view()
        );

        let log = world.store.log();
        let cancel_calls: Vec<usize> = log
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.kind == "cancelOwnedWork")
            .map(|(index, _)| index)
            .collect();
        assert_eq!(cancel_calls.len(), 2, "cancelOwnedWork called twice");
        let resumes = world.store.resumes_of(&parent_inbox_token());
        assert_eq!(resumes.len(), 1, "one parent notification: {resumes:?}");
        let resume_at = world
            .store
            .position(|entry| {
                entry.kind == "hook_received"
                    && entry.token.as_deref() == Some(parent_inbox_token().as_str())
            })
            .expect("the parent was notified");
        assert!(cancel_calls[1] < resume_at);
    }

    /// eve: "leaves child work untouched when completion won the cancellation race". A
    /// non-cancelled terminal outcome short-circuits with the recorded view: no command, no
    /// `cancelOwnedWork`, no notification. The injected double would record a marker if called.
    #[tokio::test]
    async fn leaves_child_work_untouched_when_completion_won_the_cancellation_race() {
        let world = World::new();
        let cancel_owned_work: Arc<dyn TaskExecutorCancel> = Arc::new(FlakyOnceCancel {
            store: world.store.clone(),
            failed_once: std::sync::atomic::AtomicBool::new(true),
        });
        let entry = entry_with_outcome(Some(json!({
            "status": "completed",
            "lastOutput": { "type": "result", "data": "Finished" },
        })));

        let handle = start_cancel(
            &world,
            "dispatch-completed-race",
            entry,
            false,
            Some(cancel_owned_work),
        )
        .await;
        let outcome = world.drive(handle.run_id(), 16).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        let view = handle.return_value().await.expect("the settled view");
        assert_eq!(view["status"], json!("completed"));
        assert!(
            world
                .store
                .position(|entry| entry.kind == "cancelOwnedWork")
                .is_none()
        );
        assert!(world.store.resumes_of("task-token").is_empty());
    }

    /// eve: "allows cleanup lasting longer than one second without force-stopping or duplicating
    /// delivery" (session-less). `task-run` is still running two seconds in; its own cleanup then
    /// finishes, and the next 250ms poll sees `"completed"`: the watchdog returns without ever
    /// cancelling the run, and nothing is delivered to the parent.
    #[tokio::test]
    async fn allows_cleanup_lasting_longer_than_one_second_without_force_stopping_or_duplicating_delivery()
     {
        let world = World::new();
        support::seed_hook_gated_run(&world.engine, "task-run", "task-run-done").await;

        let handle = start_cancel(
            &world,
            "dispatch-cooperative-settle",
            entry_with_outcome(None),
            false,
            None,
        )
        .await;
        let start = world.clock.now();
        let outcome = support::pump(&world.engine, handle.run_id()).await;
        assert!(matches!(outcome, ExecutionOutcome::Parked { .. }));

        advance_polls_until(
            &world,
            handle.run_id(),
            start + chrono::Duration::milliseconds(2_000),
        )
        .await;
        assert_eq!(
            world.engine.get_run("task-run").status().await.unwrap(),
            RunStatus::Running
        );
        assert!(world.store.cancellations_of("task-run").is_empty());

        // The child's own cooperative cleanup finishes now, independent of the watchdog.
        world
            .engine
            .resume_hook("task-run-done", JsonValue::Null)
            .await
            .expect("resume the seeded task-run hook");
        support::pump(&world.engine, "task-run").await;
        assert_eq!(
            world.engine.get_run("task-run").status().await.unwrap(),
            RunStatus::Completed
        );

        world.clock.advance(chrono::Duration::milliseconds(250));
        let outcome = world.drive(handle.run_id(), 8).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        assert_eq!(
            handle.return_value().await.expect("cancelled view"),
            cancelled_view()
        );
        assert!(
            world.store.cancellations_of("task-run").is_empty(),
            "cooperative completion must win; the watchdog must never hard-cancel it"
        );
        assert!(world.store.resumes_of(&parent_inbox_token()).is_empty());
    }

    /// eve: "hard-cancels a task run that does not unwind cooperatively" (session-less).
    /// `task-run` never settles; once the settle window elapses the watchdog cancels it with
    /// `cancelReason: "Task task-1 was cancelled."`.
    #[tokio::test]
    async fn hard_cancels_a_task_run_that_does_not_unwind_cooperatively() {
        let world = World::new();
        support::seed_running_run(&world.engine, "task-run").await;

        let handle = start_cancel(
            &world,
            "dispatch-hard-cancel",
            entry_with_outcome(None),
            false,
            None,
        )
        .await;
        // `vi.runAllTimersAsync()`: drive every due timer until the run ends.
        let outcome = world.drive(handle.run_id(), 400).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        assert_eq!(
            handle.return_value().await.expect("cancelled view"),
            cancelled_view()
        );

        let cancellations = world.store.cancellations_of("task-run");
        assert_eq!(cancellations.len(), 1);
        assert_eq!(
            cancellations[0].payload,
            Some(json!("Task task-1 was cancelled."))
        );
        assert_eq!(
            world.engine.get_run("task-run").status().await.unwrap(),
            RunStatus::Cancelled
        );
    }

    /// eve: "preserves the committed parent notification when cancellation stops a slow task
    /// run". One millisecond before the settle deadline nothing has been force-stopped or
    /// delivered; at the deadline the run is hard-cancelled and then the parent is notified
    /// exactly once with the cancelled view — `cancelRun` strictly before `resumeSessionInbox`.
    #[tokio::test]
    async fn preserves_the_committed_parent_notification_when_cancellation_stops_a_slow_task_run() {
        let world = World::new();
        support::seed_running_run(&world.engine, "task-run").await;

        let handle = start_cancel(
            &world,
            "dispatch-slow-notification",
            entry_with_outcome(None),
            true,
            None,
        )
        .await;
        let start = world.clock.now();
        let outcome = support::pump(&world.engine, handle.run_id()).await;
        assert!(matches!(outcome, ExecutionOutcome::Parked { .. }));

        advance_polls_until(
            &world,
            handle.run_id(),
            start + chrono::Duration::milliseconds(WORKFLOW_CANCELLATION_SETTLE_MS - 1),
        )
        .await;
        let outcome = support::pump(&world.engine, handle.run_id()).await;
        assert!(matches!(outcome, ExecutionOutcome::Parked { .. }));
        assert!(world.store.cancellations_of("task-run").is_empty());
        assert!(world.store.resumes_of(&parent_inbox_token()).is_empty());

        world.clock.advance(chrono::Duration::milliseconds(1));
        let outcome = world.drive(handle.run_id(), 8).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        assert_eq!(
            handle.return_value().await.expect("cancelled view"),
            cancelled_view()
        );

        assert_eq!(world.store.cancellations_of("task-run").len(), 1);
        let resumes = world.store.resumes_of(&parent_inbox_token());
        assert_eq!(resumes.len(), 1, "{resumes:?}");
        let delivered = resumes[0].payload.clone().expect("delivered command");
        assert_eq!(delivered["kind"], json!("send"));
        assert_eq!(
            delivered["payload"]["message"],
            json!("Background task task-1 (export) is cancelled.")
        );
        assert_eq!(
            delivered["payload"]["task"],
            json!({ "views": [cancelled_view()] })
        );
        assert_eq!(delivered["taskDeliveryId"], json!("task-1:ready:cancelled"));

        let cancel_at = world
            .store
            .position(|entry| entry.kind == "run_cancelled")
            .expect("cancelRun");
        let resume_at = world
            .store
            .position(|entry| {
                entry.kind == "hook_received"
                    && entry.token.as_deref() == Some(parent_inbox_token().as_str())
            })
            .expect("resumeSessionInbox");
        assert!(cancel_at < resume_at);
    }

    /// eve: "retries the parent notification after the cancelled task inbox is gone". The first
    /// call hard-cancels the stuck run but cannot deliver the parent notification (a transient
    /// store failure on the parent inbox, armed for the whole first call — see the module docs).
    /// The retry finds the task inbox gone and the run already cancelled, so it force-stops
    /// nothing more, and re-delivers the identical notification.
    #[tokio::test]
    async fn retries_the_parent_notification_after_the_cancelled_task_inbox_is_gone() {
        let world = World::new();
        support::seed_running_run(&world.engine, "task-run").await;
        let inbox = parent_inbox_token();
        world
            .store
            .fail_when("temporary delivery failure", move |entry| {
                entry.kind == "hook_received" && entry.token.as_deref() == Some(inbox.as_str())
            });

        let first = start_cancel(
            &world,
            "dispatch-notify-first",
            entry_with_outcome(None),
            true,
            None,
        )
        .await;
        let outcome = world.drive(first.run_id(), 400).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Failed));
        let error = first.return_value().await.expect_err("first call rejects");
        assert!(
            error.to_string().contains("temporary delivery failure"),
            "{error}"
        );
        world.store.disarm();

        let second = start_cancel(
            &world,
            "dispatch-notify-second",
            entry_with_outcome(None),
            true,
            None,
        )
        .await;
        let outcome = world.drive(second.run_id(), 64).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        assert_eq!(
            second.return_value().await.expect("the retry notifies"),
            cancelled_view()
        );

        assert_eq!(world.store.cancellations_of("task-run").len(), 1);
        let resumes = world.store.resumes_of(&parent_inbox_token());
        assert!(resumes.len() >= 2, "{resumes:?}");
        assert!(
            resumes[..resumes.len() - 1]
                .iter()
                .all(|entry| entry.faulted)
        );
        assert!(!resumes[resumes.len() - 1].faulted);
        assert!(
            resumes
                .iter()
                .all(|entry| entry.payload == resumes[0].payload),
            "every delivery attempt carries the identical command: {resumes:?}"
        );
    }
}

mod task_control_actions {
    use super::*;

    #[test]
    fn recognizes_task_cancel_as_a_task_control() {
        let action = ToolCallActionRequest {
            parent_call_id: None,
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
            parent_call_id: None,
            call_id: "call-1".to_string(),
            input: JsonObject::new(),
            kind: ToolCallKind,
            tool_name: "task_update".to_string(),
        };
        assert!(!is_task_control_action(&action));
    }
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
