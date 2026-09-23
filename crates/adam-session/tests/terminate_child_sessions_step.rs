//! The indexed-task half of eve's `execution/terminate-child-sessions-step.test.ts`
//! ("settles every indexed task cancellation before terminating local children" and "continues
//! finalization after an indexed task cancellation fails").
//!
//! eve's `terminateChildSessionsStep` runs `cancelAllIndexedSessionTasksStep` before terminating
//! the session's children; adam splits the step along its crate seam: the session tier cancels the
//! indexed tasks ([`terminate_child_sessions_step`]) and the installed [`ChildSessionRuntime`]
//! terminates the children (ported in `adam-subagents`' `terminate_child_sessions`). eve mocks
//! `cancelOwnedTask`; here each indexed task is a real run parked on its command hook in an
//! in-memory engine, and the child runtime records when each task's owned work is cancelled and
//! when the children are terminated.

#[path = "support/mod.rs"]
mod support;

use std::sync::{Arc, Mutex};

use adam_definitions::BoxFuture;
use adam_harness::types::HarnessSession;
use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{JsonObject, JsonValue};
use adam_session::child_session_runtime::ChildSessionRuntime;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::error::SessionResult;
use adam_session::session::finalization::terminate_child_sessions_step;
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session_inbox::SessionInbox;
use adam_workflow::WorkflowError;
use serde_json::json;

/// Records the order in which task-owned work is cancelled and children are terminated.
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
                    "task cancellation unavailable",
                ))
            });
        }
        self.order
            .lock()
            .unwrap()
            .push(format!("{task_id}-settled"));
        Box::pin(async { Ok(()) })
    }

    fn terminate_child_sessions<'a>(
        &'a self,
        _serialized_context: &'a JsonObject,
        _session_state: &'a DurableSessionState,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.order.lock().unwrap().push("child-cancelled".into());
        Box::pin(async { Ok(()) })
    }
}

fn indexed_task(task_id: &str) -> JsonValue {
    json!({
        "callId": task_id,
        "toolName": "research",
        "lifetime": "session",
        "origin": { "turnId": "turn-1", "stepIndex": 0 },
        "address": { "runId": format!("run-{task_id}"), "hookToken": format!("{task_id}:inbox") },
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

/// Runs the finalization step for a parent holding `tasks`, after its inbox was closed (as
/// session finalization does), and returns the recorded order plus the parent's task index.
async fn finalize(
    world: &support::World,
    session_id: &'static str,
    tasks: &'static [&'static str],
    failing: &[&str],
) -> (Vec<String>, JsonValue) {
    let children = Arc::new(RecordingChildren {
        failing: failing.iter().map(|task| task.to_string()).collect(),
        ..Default::default()
    });
    let order = children.order.clone();
    let handle = support::start_ctx(&world.engine, session_id, move |ctx| {
        let children = children.clone();
        async move {
            // The body replays from the top on every resume; keep only the final pass.
            children.order.lock().unwrap().clear();
            let inbox = SessionInbox::new(ctx.clone(), session_id.to_string());
            inbox
                .claim_session_hook(&session_command_hook_token(session_id))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            inbox.dispose();
            let mut cursor = SessionStateCursor::new(
                inbox.clone(),
                ctx.writable(None),
                JsonObject::new(),
                session_state(session_id, tasks),
            );
            terminate_child_sessions_step(&ctx, &mut cursor, children.as_ref())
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
        .expect("the finalization step completes");
    let order = order.lock().unwrap().clone();
    (order, state)
}

/// The terminal view recorded on the parent's index for `task_id`, as its status.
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
async fn settles_every_indexed_task_cancellation_before_terminating_local_children() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "run-task-1", "task-1:inbox").await;
    support::seed_hook_gated_run(&world.engine, "run-task-2", "task-2:inbox").await;

    let (order, state) = finalize(&world, "parent-session", &["task-1", "task-2"], &[]).await;

    assert_eq!(
        order,
        ["task-1-settled", "task-2-settled", "child-cancelled"]
    );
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
async fn continues_finalization_after_an_indexed_task_cancellation_fails() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "run-task-1", "task-1:inbox").await;
    support::seed_hook_gated_run(&world.engine, "run-task-2", "task-2:inbox").await;

    let (order, state) = finalize(
        &world,
        "parent-session-2",
        &["task-1", "task-2"],
        &["task-1"],
    )
    .await;

    assert_eq!(order, ["task-2-settled", "child-cancelled"]);
    assert_eq!(recorded_status(&state, "task-1"), None);
    assert_eq!(
        recorded_status(&state, "task-2").as_deref(),
        Some("cancelled")
    );
}
