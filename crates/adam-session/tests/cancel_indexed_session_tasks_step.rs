//! Port of eve's `execution/cancel-indexed-session-tasks-step.test.ts`.
//!
//! eve mocks `cancelOwnedTask`, `hydrateDurableSession` and `deserializeContext`; here each
//! indexed task is a real run parked on its command hook in an in-memory engine, and the
//! installed [`ChildSessionRuntime`] records the order in which owned work is cancelled (eve
//! asserts `cancelOwnedTaskMock` is called once per entry, in index order, through
//! `toHaveBeenNthCalledWith`).

#[path = "support/mod.rs"]
mod support;

use std::sync::{Arc, Mutex};

use adam_definitions::BoxFuture;
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, JsonValue};
use adam_session::cancel_indexed_session_tasks_step::cancel_all_indexed_session_tasks;
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_workflow::WorkflowError;
use serde_json::json;

/// Records the order in which task-owned work is cancelled.
#[derive(Default)]
struct RecordingChildren {
    order: Arc<Mutex<Vec<String>>>,
    /// Tasks whose cancellation fails (eve's `cancelOwnedTask` rejecting).
    failing: Vec<String>,
}

impl ChildSessionRuntime for RecordingChildren {
    fn cancel_task_owned_work<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        task_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        if self.failing.iter().any(|failing| failing == task_id) {
            return Box::pin(async {
                Err(adam_session::error::SessionError::message(
                    "Cancellation unavailable",
                ))
            });
        }
        self.order.lock().unwrap().push(task_id.to_string());
        Box::pin(async { Ok(()) })
    }
}

/// A [`ChildSessionRuntime`] that panics if any of its methods are called, standing in for
/// eve's runtime-context mocks that must never fire once there is nothing indexed to cancel.
struct PanicsIfCalled;

impl ChildSessionRuntime for PanicsIfCalled {
    fn cancel_task_owned_work<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
        _task_id: &'a str,
    ) -> BoxFuture<'a, SessionResult<()>> {
        panic!("cancel_task_owned_work must not run when no tasks are indexed");
    }
}

fn indexed_task(task_id: &str) -> JsonValue {
    json!({
        "callId": task_id,
        "toolName": "research",
        "lifetime": "session",
        "origin": { "turnId": "turn_0", "stepIndex": 0 },
        "address": { "runId": format!("{task_id}-run"), "hookToken": format!("{task_id}-inbox") },
        "task": {
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
            "metadata": { "kind": "tool", "name": "research" },
            "taskId": task_id,
        },
    })
}

fn session_state(session_id: &str, tasks: &[&str]) -> DurableSessionState {
    let runs: Vec<JsonValue> = tasks.iter().map(|task| indexed_task(task)).collect();
    create_durable_session_state(&HarnessSession {
        session_id: session_id.into(),
        continuation_token: format!("{session_id}-token"),
        state: json!({ "eve.workflowTool": { "version": 3, "runs": runs } })
            .as_object()
            .cloned(),
        ..Default::default()
    })
}

fn recorded_status(state: &JsonValue, task_id: &str) -> Option<String> {
    let runs = adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(state.as_object())
        .expect("a readable task index");
    let run = runs.iter().find(|run| run.task.task_id == task_id)?;
    let view = adam_tasks::workflow_tool_runs::read_workflow_task_view(&run.task)
        .expect("a readable task view")?;
    serde_json::to_value(view.status())
        .ok()?
        .as_str()
        .map(str::to_string)
}

#[tokio::test]
async fn cancels_every_indexed_task_sequentially_with_the_hydrated_parent_session() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "task-1-run", "task-1-inbox").await;
    support::seed_hook_gated_run(&world.engine, "task-2-run", "task-2-inbox").await;

    let children = Arc::new(RecordingChildren::default());
    let order = children.order.clone();
    let session_id = "parent-session";
    let handle = support::start_ctx(&world.engine, session_id, move |ctx| {
        let children = children.clone();
        async move {
            children.order.lock().unwrap().clear();
            let inbox = SessionInbox::new(ctx.clone(), session_id.to_string());
            inbox
                .claim_session_hook(&adam_protocol::inbox::session_command_hook_token(
                    session_id,
                ))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            inbox.dispose();
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                session_state(session_id, &["task-1", "task-2"]),
            );
            cancel_all_indexed_session_tasks(&ctx, &mut cursor, children.as_ref())
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            Ok(cursor
                .session_state()
                .session()
                .state
                .clone()
                .map(JsonValue::Object)
                .unwrap_or_default())
        }
    })
    .await;
    world.drive(handle.run_id(), 400).await;
    let state = handle
        .return_value()
        .await
        .expect("the cancellation step completes");

    assert_eq!(order.lock().unwrap().clone(), ["task-1", "task-2"]);
    assert_eq!(
        recorded_status(&state, "task-1").as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        recorded_status(&state, "task-2").as_deref(),
        Some("cancelled")
    );
}

#[tokio::test]
async fn leaves_a_task_working_when_cancellation_fails() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "failed-cancel-run", "failed-cancel-inbox").await;
    support::seed_hook_gated_run(&world.engine, "cancelled-run", "cancelled-inbox").await;

    let children = Arc::new(RecordingChildren {
        failing: vec!["failed-cancel".to_string()],
        ..Default::default()
    });
    let session_id = "parent-session-2";
    let handle = support::start_ctx(&world.engine, session_id, move |ctx| {
        let children = children.clone();
        async move {
            children.order.lock().unwrap().clear();
            let inbox = SessionInbox::new(ctx.clone(), session_id.to_string());
            inbox
                .claim_session_hook(&adam_protocol::inbox::session_command_hook_token(
                    session_id,
                ))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            inbox.dispose();
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                session_state(session_id, &["failed-cancel", "cancelled"]),
            );
            cancel_all_indexed_session_tasks(&ctx, &mut cursor, children.as_ref())
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            Ok(cursor
                .session_state()
                .session()
                .state
                .clone()
                .map(JsonValue::Object)
                .unwrap_or_default())
        }
    })
    .await;
    world.drive(handle.run_id(), 400).await;
    let state = handle
        .return_value()
        .await
        .expect("the cancellation step completes");

    // The failed entry keeps no recorded terminal view (still "working"); the other settles.
    assert_eq!(recorded_status(&state, "failed-cancel"), None);
    assert_eq!(
        recorded_status(&state, "cancelled").as_deref(),
        Some("cancelled")
    );
}

#[tokio::test]
async fn does_not_require_runtime_context_when_no_tasks_are_indexed() {
    let world = support::World::new();
    let session_id = "parent-session-3";
    let handle = support::start_ctx(&world.engine, session_id, move |ctx| async move {
        let inbox = SessionInbox::new(ctx.clone(), session_id.to_string());
        inbox
            .claim_session_hook(&adam_protocol::inbox::session_command_hook_token(
                session_id,
            ))
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        inbox.dispose();
        let mut cursor = SessionStateCursor::new(
            inbox.clone(),
            ctx.writable(None),
            JsonObject::new(),
            session_state(session_id, &[]),
        );
        cancel_all_indexed_session_tasks(&ctx, &mut cursor, &PanicsIfCalled)
            .await
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        Ok(cursor
            .session_state()
            .session()
            .state
            .clone()
            .map(JsonValue::Object)
            .unwrap_or_default())
    })
    .await;
    world.drive(handle.run_id(), 400).await;
    // No panic from `PanicsIfCalled` means no runtime context was ever touched.
    handle
        .return_value()
        .await
        .expect("the cancellation step completes without any indexed tasks");
}

#[tokio::test]
async fn clear_strict_failure_preserves_history_and_does_not_discard_task_deliveries() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "failed-clear-run", "failed-clear-inbox").await;
    let children = Arc::new(RecordingChildren {
        failing: vec!["failed-clear".into()],
        ..Default::default()
    });
    let handle = support::start_ctx(&world.engine, "strict-clear-failure", move |ctx| {
        let children = children.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), "strict-clear-failure");
            let mut session = session_state("strict-clear-failure", &["failed-clear"])
                .session()
                .clone();
            session.history = vec![adam_protocol::ModelMessage::user_text(
                "keep private history",
            )]
            .into();
            let durable = adam_session::durable_session_store::replace_durable_session_snapshot(
                &session_state("strict-clear-failure", &["failed-clear"]),
                &session,
            );
            let mut cursor =
                SessionStateCursor::new(inbox, ctx.writable(None), JsonObject::new(), durable);
            let before = cursor.session_state().clone();
            let error =
                adam_session::cancel_indexed_session_tasks_step::cancel_session_work_for_clear(
                    &ctx,
                    &mut cursor,
                    children.as_ref(),
                )
                .await
                .expect_err("strict failure cannot be swallowed");
            assert!(error.to_string().contains("Cancellation unavailable"));
            assert_eq!(cursor.session_state(), &before);
            assert!(
                !adam_tasks::workflow_tool_runs::task_results_discarded(
                    &adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(
                        cursor.session_state().session_state()
                    )
                    .unwrap()[0]
                        .task
                )
                .unwrap()
            );
            Ok(json!(true))
        }
    })
    .await;
    world.drive(handle.run_id(), 400).await;
    assert_eq!(handle.return_value().await.unwrap(), json!(true));
}

#[tokio::test]
async fn clear_stops_owned_task_then_reopened_state_suppresses_late_reports_and_results() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "old-run", "old-inbox").await;
    let children = Arc::new(RecordingChildren::default());
    let order = children.order.clone();
    let handle=support::start_ctx(&world.engine,"clear-reopen-task",move |ctx| {let children=children.clone();async move {
        let children = adam_session::child_session_steps::StepChildSessionRuntime::new(ctx.clone(), children);
        let inbox=SessionInbox::new(ctx.clone(),"clear-reopen-task");
        inbox.claim_session_hook(&adam_protocol::inbox::session_command_hook_token("clear-reopen-task")).await.map_err(|e|WorkflowError::failed(e.to_string()))?;
        inbox.dispose();
        let mut cursor=SessionStateCursor::new(inbox.clone(),ctx.writable(None),JsonObject::new(),session_state("clear-reopen-task",&["old"]));
        adam_session::cancel_indexed_session_tasks_step::cancel_session_work_for_clear(&ctx,&mut cursor,children.as_ref()).await.map_err(|e|WorkflowError::failed(e.to_string()))?;
        let committed=ctx.step("clearTaskCheckpoint",serde_json::to_value(cursor.session_state()).unwrap(),|_,value|async move {Ok(value)}).await?;
        let reopened:DurableSessionState=serde_json::from_value(committed).unwrap();
        let before=reopened.clone();
        let mut cursor=SessionStateCursor::new(inbox,ctx.writable(None),JsonObject::new(),reopened);
        for message in [json!({"kind":"report","from":{"callId":"old","toolName":"research","execution":"background","input":{},"runId":"old-run","sequence":0,"stepIndex":0,"turnId":"turn_0","taskId":"old"},"update":"late private report"}),
            json!({"kind":"outcome","from":{"callId":"old","toolName":"research","execution":"background","input":{},"runId":"old-run","sequence":0,"stepIndex":0,"turnId":"turn_0","taskId":"old"},"result":{"status":"completed","output":{"late":"result"}}})] {
            let message:adam_protocol::WorkflowToolRunMessage=serde_json::from_value(message).unwrap();
            let result=adam_session::session_workflow_tool_run::handle_workflow_tool_run_message(&ctx,&mut cursor,children.as_ref(),&message).await.map_err(|e|WorkflowError::failed(e.to_string()))?;
            assert!(matches!(result,adam_session::session_workflow_tool_run::WorkflowMessageOutcome::None));
        }
        assert_eq!(cursor.session_state(),&before);
        Ok(serde_json::to_value(cursor.session_state().session().state.clone()).unwrap())
    }}).await;
    world.drive(handle.run_id(), 500).await;
    let state = handle.return_value().await.unwrap();
    assert_eq!(*order.lock().unwrap(), ["old"]);
    assert_eq!(recorded_status(&state, "old").as_deref(), Some("cancelled"));
    assert!(
        adam_tasks::workflow_tool_runs::task_results_discarded(
            &adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(state.as_object())
                .unwrap()[0]
                .task
        )
        .unwrap()
    );
}
