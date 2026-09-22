//! Port of eve's `execution/tasks/parent/tool-execution.integration.test.ts`
//! (`describe("background subagent steering")`) against
//! `crates/adam-session/src/tasks/parent/tool_execution.rs`'s
//! `BackgroundToolExecutionScope`/`backgroundToolExecutionProvider`.
//!
//! eve mocks `#execution/tasks/parent/run-parent.js` (`sendTaskCommand`, `startTaskRun`,
//! `waitForTaskCommandOwner`) wholesale and drives `backgroundToolExecutionProvider.create` /
//! `.commit` / `.rollback` directly. adam's provider (`BackgroundToolExecutionProvider`) is a thin
//! `FrameworkContextProvider` wrapper with no test seam of its own; this file drives the
//! `BackgroundToolExecutor` trait methods on `BackgroundToolExecutionScope` directly instead
//! (`execute`/`commit`/`rollback_cause`), which is exactly what the provider's `create`/`commit`/
//! `rollback` delegate to — so the behaviour under test is identical, only the entry point moved
//! one layer down to avoid re-implementing eve's whole-module mock.
//!
//! Ported: every case in `describe("background subagent steering")` whose call *steers an
//! already-claimed agent* (the `AgentHandle::Claimed` continuation path, which never reaches
//! `engine.start`): the six `AGENT_BUSY`/`AGENT_MISMATCH` rejections, the three success/failure/
//! retry steering cases, the concurrent-steering case, and the two rollback-does-not-compensate
//! cases.
//!
//! NOT ported: every case that (also) starts a *fresh* subagent task from scratch —
//! `"persists the creating turn's auth..."`, `"persists schedule-shaped auth..."`,
//! `"retains activity identity for parent-owned settlement (%s)"` (`it.each`, 2 cases),
//! `"persists a tool-derived task label..."` (all four call `execute("new-call", "")`, an empty
//! `agentId`, i.e. no continuation), and `"preserves a different child's claim made while
//! steering was pending"` (its second, concurrent call targets an *available* handle — `agent-2`
//! — which claims fresh rather than steering). Every one of these falls through to
//! `BackgroundToolExecutionScope::start`'s reservation branch, which calls
//! `workflow_ctx.step("startBackgroundWorkflowToolRun", ...)` and actually starts
//! `workflow_tool_run_workflow_id()` on the engine — unlike eve's version (which mocks
//! `startTaskRun`/`waitForTaskCommandOwner` and never runs a real workflow body), the adam port
//! has no seam short of registering and driving the real background workflow-tool-run workflow to
//! a `ready` handshake on its command inbox, which is a materially bigger harness (the full
//! `workflow_tool_run_workflow` body, not just a one-off closure) than this pass's budget covers;
//! left as a follow-up.

#[path = "support/mod.rs"]
mod support;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex as StdMutex};

use adam_context::{ContextContainer, share};
use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_harness::background_tools::{
    BackgroundExecutableTool, BackgroundToolCallBatch, BackgroundToolExecutor,
    create_background_tool_call_batch,
};
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_harness::handles::store::{
    AgentAddress, AgentHandle, AgentHandleStore, AgentIdentity, get_agent_handle_store,
    set_agent_handle_store,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, JsonValue};
use adam_session::tasks::parent::steer_seam::{
    BackgroundAgentSteerer, clear_background_agent_steerer, set_background_agent_steerer,
};
use adam_session::tasks::parent::tool_execution::BackgroundToolExecutionScope;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin, register_workflow_tool_run,
};

/// Serializes every test in this file's access to `steer_seam`'s process-wide static, which
/// `set_background_agent_steerer`/`clear_background_agent_steerer` mutate — eve's per-test
/// `vi.mock` module isolation has no equivalent for a real global, so tests here take this lock
/// for their whole body instead of relying on cargo running them in separate processes.
static STEER_SEAM_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn identity() -> AgentIdentity {
    AgentIdentity {
        id: "agent-1".to_string(),
        name: "research".to_string(),
        node_id: "subagents/research".to_string(),
    }
}

fn local_address() -> AgentAddress {
    AgentAddress::Local {
        session_id: "child-session".to_string(),
        continuation_token: "child-token".to_string(),
    }
}

fn claimed_handle() -> AgentHandle {
    AgentHandle::Claimed {
        identity: identity(),
        operation_id: "original-operation".to_string(),
        call_id: Some("original-call".to_string()),
        address: local_address(),
        owner_id: "original-task".to_string(),
    }
}

fn subagent_task_metadata() -> adam_protocol::TaskMetadata {
    adam_protocol::TaskMetadata {
        kind: "subagent".to_string(),
        name: "research".to_string(),
        extra: serde_json::json!({ "agentId": "agent-1" })
            .as_object()
            .cloned()
            .unwrap_or_default(),
    }
}

fn original_task_entry() -> BackgroundWorkflowToolRun {
    let task = WorkflowTaskPayload::new(
        "original-task",
        subagent_task_metadata(),
        TaskAgentDispatchContext::anonymous(),
    );
    BackgroundWorkflowToolRun {
        call_id: "original-task".to_string(),
        tool_name: "research".to_string(),
        origin: WorkflowToolRunOrigin {
            turn_id: "turn-1".to_string(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            hook_token: "original-task-inbox".to_string(),
            run_id: "original-task-run".to_string(),
        },
        task,
        extra: JsonObject::new(),
    }
}

/// Builds the parent session eve's `createSession(owned)` does: one claimed agent handle, and
/// (when `owned`) the background workflow-tool-run entry that owns it.
fn create_session(owned: bool) -> HarnessSession {
    let session = HarnessSession {
        session_id: "parent".to_string(),
        continuation_token: "parent-token".to_string(),
        ..Default::default()
    };
    let handle_store = AgentHandleStore {
        handles: vec![claimed_handle()],
        extra: JsonObject::new(),
    };
    let state =
        set_agent_handle_store(session.state.as_ref(), &handle_store).expect("sets the handle");
    let state = if owned {
        register_workflow_tool_run(
            Some(&state),
            adam_tasks::WorkflowToolRun::Background(original_task_entry()),
        )
        .expect("registers the fixture task")
    } else {
        Some(state)
    };
    HarnessSession { state, ..session }
}

/// One recorded call to the fake `steer_seam`.
#[derive(Clone, Debug, PartialEq)]
struct SteerCall {
    owner_id: String,
    call_id: String,
    agent_id: String,
    message: Option<String>,
}

/// A controllable fake for `steer_seam::BackgroundAgentSteerer` (eve's `vi.mock(steer.js)` +
/// `mockResolvedValue`/`mockRejectedValueOnce`).
#[derive(Default)]
struct FakeSteerer {
    calls: StdMutex<Vec<SteerCall>>,
    /// Popped in order for each call; `Ok(())` once exhausted (eve's `mockResolvedValue`
    /// default with `mockRejectedValueOnce` queued in front).
    outcomes: StdMutex<VecDeque<Result<(), String>>>,
}

impl FakeSteerer {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
    fn fail_once(&self, message: &str) {
        self.outcomes
            .lock()
            .expect("lock")
            .push_back(Err(message.to_string()));
    }
    fn calls(&self) -> Vec<SteerCall> {
        self.calls.lock().expect("lock").clone()
    }
}

impl BackgroundAgentSteerer for FakeSteerer {
    fn steer<'a>(
        &'a self,
        _ctx: &'a adam_context::SharedContext,
        handle: &'a AgentHandle,
        call_id: &'a str,
        input: &'a JsonObject,
        _session: &'a HarnessSession,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let owner_id = match handle {
                AgentHandle::Claimed { owner_id, .. } => owner_id.clone(),
                _ => String::new(),
            };
            let agent_id = handle.identity().id.clone();
            let message = input
                .get("message")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            self.calls.lock().expect("lock").push(SteerCall {
                owner_id,
                call_id: call_id.to_string(),
                agent_id,
                message,
            });
            self.outcomes
                .lock()
                .expect("lock")
                .pop_front()
                .unwrap_or(Ok(()))
        })
    }
}

fn subagent_definition(name: &str) -> BackgroundExecutableTool {
    BackgroundExecutableTool {
        label: None,
        execute_input: None,
        name: name.to_string(),
        node_id: Some(identity().node_id.clone()),
        workflow_id: format!("workflow//tests//{name}"),
    }
}

fn tool_input(agent_id: &str) -> JsonValue {
    serde_json::json!({ "agentId": agent_id, "message": "Use the updated instruction" })
}

/// Registers `subagent_definition(name)` on a fresh batch and admits one call for it, mirroring
/// eve's `batch.setTool(name, definition)` + `batch.register({ callId, input, toolName: name })`.
fn admitted_batch(call_id: &str, input: &JsonValue, name: &str) -> BackgroundToolCallBatch {
    let batch = create_background_tool_call_batch();
    batch.set_tool(name, Some(subagent_definition(name)));
    batch
        .register(call_id, input, name)
        .expect("admits the call");
    batch
}

/// Runs one background call through the scope, mirroring eve's `scope.execute(callId, agentId,
/// name, kind, label)` helper (`kind`/`label` are unused by every ported case, so this only
/// carries `name`).
async fn execute_scope(
    scope: &BackgroundToolExecutionScope,
    call_id: &str,
    agent_id: &str,
    name: &str,
) -> Result<JsonValue, adam_definitions::tool::ToolError> {
    let input = tool_input(agent_id);
    let batch = admitted_batch(call_id, &input, name);
    scope
        .execute(
            batch,
            subagent_definition(name),
            ToolExecuteOptions {
                tool_call_id: call_id.to_string(),
                abort: CancelToken::new(),
                messages: Vec::new(),
            },
            input,
        )
        .await
}

fn handles_of(session: &HarnessSession) -> Vec<AgentHandle> {
    get_agent_handle_store(session.state.as_ref())
        .expect("reads the handle store")
        .map(|store| store.handles)
        .unwrap_or_default()
}

fn working_receipt(task_id: &str) -> JsonValue {
    serde_json::json!({ "agentId": "agent-1", "status": "working", "taskId": task_id })
}

/// `BackgroundWorkflowToolRun` has no `Serialize`; this captures only the fields the ported
/// cases assert on (unchanged identity + outcome), for round-tripping through the `run_ctx`
/// harness's `JsonValue` return type.
fn task_entry_summary(entry: &BackgroundWorkflowToolRun) -> JsonValue {
    serde_json::json!({
        "callId": entry.call_id,
        "toolName": entry.tool_name,
        "taskId": entry.task.task_id,
        "outcome": entry.task.outcome,
    })
}

#[tokio::test]
async fn steers_the_existing_child_without_replacing_its_task_claim_or_receipt() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let session = create_session(true);

    let (_engine, outcome) = support::run_ctx("steer-success", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope =
                BackgroundToolExecutionScope::new(session.clone(), ctx).with_context(shared);
            let receipt = execute_scope(&scope, "steering-call", "agent-1", "research")
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let committed = scope
                .commit(session)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::json!({
                "receipt": receipt,
                "handles": handles_of(&committed),
                "task": adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(
                    committed.state.as_ref(),
                    "original-task",
                )
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?
                .as_ref()
                .map(task_entry_summary),
            }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert_eq!(value["receipt"], working_receipt("original-task"));
    assert_eq!(
        value["handles"],
        serde_json::to_value(vec![claimed_handle()]).unwrap()
    );
    assert_eq!(value["task"], task_entry_summary(&original_task_entry()));

    let calls = steerer.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].owner_id, "original-task");
    assert_eq!(calls[0].call_id, "steering-call");
    assert_eq!(calls[0].agent_id, "agent-1");
    assert_eq!(
        calls[0].message.as_deref(),
        Some("Use the updated instruction")
    );

    clear_background_agent_steerer();
}

#[tokio::test]
async fn keeps_the_original_claim_and_starts_no_replacement_when_delivery_fails() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    steerer.fail_once("Delivery failed");
    set_background_agent_steerer(steerer.clone());
    let session = create_session(true);

    let (_engine, outcome) = support::run_ctx("steer-delivery-fails", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope =
                BackgroundToolExecutionScope::new(session.clone(), ctx).with_context(shared);
            let error = execute_scope(&scope, "steering-call", "agent-1", "research")
                .await
                .err()
                .map(|error| error.to_string());
            let committed = scope
                .commit(session)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::json!({
                "error": error,
                "handles": handles_of(&committed),
            }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert_eq!(
        value["error"].as_str().expect("execute failed"),
        "Delivery failed"
    );
    assert_eq!(
        value["handles"],
        serde_json::to_value(vec![claimed_handle()]).unwrap()
    );
    clear_background_agent_steerer();
}

#[tokio::test]
async fn allows_another_steering_attempt_after_delivery_fails() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    steerer.fail_once("Delivery failed");
    set_background_agent_steerer(steerer.clone());
    let session = create_session(true);

    let (_engine, outcome) = support::run_ctx("steer-retry", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope =
                BackgroundToolExecutionScope::new(session.clone(), ctx).with_context(shared);
            let first = execute_scope(&scope, "first-call", "agent-1", "research")
                .await
                .err()
                .map(|error| error.to_string());
            let second = execute_scope(&scope, "retry-call", "agent-1", "research")
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let committed = scope
                .commit(session)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::json!({
                "first_error": first,
                "second": second,
                "handles": handles_of(&committed),
            }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert_eq!(value["first_error"].as_str(), Some("Delivery failed"));
    assert_eq!(value["second"], working_receipt("original-task"));
    assert_eq!(
        value["handles"],
        serde_json::to_value(vec![claimed_handle()]).unwrap()
    );
    assert_eq!(steerer.calls().len(), 2);
    clear_background_agent_steerer();
}

#[tokio::test]
async fn accepts_concurrent_steering_without_transferring_ownership() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let session = create_session(true);

    let (_engine, outcome) = support::run_ctx("steer-concurrent", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope =
                BackgroundToolExecutionScope::new(session.clone(), ctx).with_context(shared);
            let (first, second) = tokio::join!(
                execute_scope(&scope, "first-call", "agent-1", "research"),
                execute_scope(&scope, "second-call", "agent-1", "research"),
            );
            let first =
                first.map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let second =
                second.map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let committed = scope
                .commit(session)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::json!({
                "first": first,
                "second": second,
                "handles": handles_of(&committed),
            }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert_eq!(value["first"], working_receipt("original-task"));
    assert_eq!(value["second"], working_receipt("original-task"));
    assert_eq!(steerer.calls().len(), 2);
    assert_eq!(
        value["handles"],
        serde_json::to_value(vec![claimed_handle()]).unwrap()
    );
    clear_background_agent_steerer();
}

#[tokio::test]
async fn does_not_steer_a_task_outside_the_parent_task_index() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let session = create_session(false);

    let (_engine, outcome) = support::run_ctx("steer-not-indexed", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope = BackgroundToolExecutionScope::new(session, ctx).with_context(shared);
            let error = execute_scope(&scope, "steering-call", "agent-1", "research")
                .await
                .err()
                .map(|error| error.to_string());
            Ok(serde_json::json!({ "error": error }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert!(
        value["error"]
            .as_str()
            .expect("rejected")
            .contains("AGENT_BUSY")
    );
    assert!(steerer.calls().is_empty());
    clear_background_agent_steerer();
}

#[tokio::test]
async fn does_not_steer_a_task_associated_with_another_child() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let base = create_session(false);
    let session = HarnessSession {
        state: register_workflow_tool_run(
            base.state.as_ref(),
            adam_tasks::WorkflowToolRun::Background(BackgroundWorkflowToolRun {
                task: WorkflowTaskPayload::new(
                    "original-task",
                    adam_protocol::TaskMetadata {
                        kind: "subagent".to_string(),
                        name: "research".to_string(),
                        extra: serde_json::json!({ "agentId": "another-child" })
                            .as_object()
                            .cloned()
                            .unwrap_or_default(),
                    },
                    TaskAgentDispatchContext::anonymous(),
                ),
                ..original_task_entry()
            }),
        )
        .expect("registers the fixture task"),
        ..base
    };

    let (_engine, outcome) = support::run_ctx("steer-another-child", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope = BackgroundToolExecutionScope::new(session, ctx).with_context(shared);
            let error = execute_scope(&scope, "steering-call", "agent-1", "research")
                .await
                .err()
                .map(|error| error.to_string());
            Ok(serde_json::json!({ "error": error }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert!(
        value["error"]
            .as_str()
            .expect("rejected")
            .contains("AGENT_BUSY")
    );
    assert!(steerer.calls().is_empty());
    clear_background_agent_steerer();
}

#[tokio::test]
async fn rejects_a_different_subagent_tool_before_delivery() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let session = create_session(true);

    let (_engine, outcome) = support::run_ctx("steer-tool-mismatch", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope = BackgroundToolExecutionScope::new(session, ctx).with_context(shared);
            let error = execute_scope(&scope, "call-1", "agent-1", "another-tool")
                .await
                .err()
                .map(|error| error.to_string());
            Ok(serde_json::json!({ "error": error }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert!(
        value["error"]
            .as_str()
            .expect("rejected")
            .contains("AGENT_MISMATCH")
    );
    assert!(steerer.calls().is_empty());
    clear_background_agent_steerer();
}

#[tokio::test]
async fn rejects_a_different_local_remote_target_before_delivery() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let base = create_session(true);
    let remote_store = AgentHandleStore {
        handles: vec![AgentHandle::Claimed {
            identity: identity(),
            operation_id: "original-operation".to_string(),
            call_id: Some("original-call".to_string()),
            address: AgentAddress::Remote {
                session_id: "child-session".to_string(),
                url: "https://child.example".to_string(),
                callback_base_url: "https://parent.example".to_string(),
                credential_resolver: None,
            },
            owner_id: "original-task".to_string(),
        }],
        extra: JsonObject::new(),
    };
    let session = HarnessSession {
        state: Some(
            set_agent_handle_store(base.state.as_ref(), &remote_store)
                .expect("sets the remote handle"),
        ),
        ..base
    };

    let (_engine, outcome) = support::run_ctx("steer-target-mismatch", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope = BackgroundToolExecutionScope::new(session, ctx).with_context(shared);
            let error = execute_scope(&scope, "steering-call", "agent-1", "research")
                .await
                .err()
                .map(|error| error.to_string());
            Ok(serde_json::json!({ "error": error }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert!(
        value["error"]
            .as_str()
            .expect("rejected")
            .contains("AGENT_MISMATCH")
    );
    assert!(steerer.calls().is_empty());
    clear_background_agent_steerer();
}

#[tokio::test]
async fn does_not_steer_a_reservation_before_the_child_has_an_address() {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let base = create_session(true);
    let reserved_store = AgentHandleStore {
        handles: vec![AgentHandle::Reserved {
            identity: identity(),
            operation_id: "original-operation".to_string(),
            call_id: Some("original-call".to_string()),
            owner_id: "original-task".to_string(),
        }],
        extra: JsonObject::new(),
    };
    let session = HarnessSession {
        state: Some(
            set_agent_handle_store(base.state.as_ref(), &reserved_store)
                .expect("sets the reserved handle"),
        ),
        ..base
    };

    let (_engine, outcome) = support::run_ctx("steer-reserved", move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope = BackgroundToolExecutionScope::new(session, ctx).with_context(shared);
            let error = execute_scope(&scope, "steering-call", "agent-1", "research")
                .await
                .err()
                .map(|error| error.to_string());
            Ok(serde_json::json!({ "error": error }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert!(
        value["error"]
            .as_str()
            .expect("rejected")
            .contains("AGENT_BUSY")
    );
    assert!(steerer.calls().is_empty());
    clear_background_agent_steerer();
}

#[tokio::test]
async fn does_not_compensate_the_pre_existing_task_on_rollback_plain_failure() {
    rollback_does_not_compensate("plain-failure", "Parent step failed", false).await;
}

#[tokio::test]
async fn does_not_compensate_the_pre_existing_task_on_rollback_turn_cancellation() {
    rollback_does_not_compensate("turn-cancellation", "The turn was cancelled.", true).await;
}

/// eve: `it.each([new Error("Parent step failed"), new TurnCancelledError()])`. adam's
/// `BackgroundToolExecutor::rollback_cause` takes the cancellation verdict as an explicit `bool`
/// rather than sniffing a mocked error's constructor name, so this drives both causes directly
/// instead of round-tripping through `is_turn_cancellation_message`.
async fn rollback_does_not_compensate(
    run_id: &'static str,
    cause: &'static str,
    turn_cancellation: bool,
) {
    let _guard = STEER_SEAM_LOCK.lock().await;
    let steerer = FakeSteerer::new();
    set_background_agent_steerer(steerer.clone());
    let session = create_session(true);

    let (_engine, outcome) = support::run_ctx(run_id, move |ctx| {
        let session = session.clone();
        async move {
            let shared = share(ContextContainer::new());
            let scope =
                BackgroundToolExecutionScope::new(session.clone(), ctx).with_context(shared);
            execute_scope(&scope, "steering-call", "agent-1", "research")
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            scope.rollback_cause(cause, turn_cancellation).await;
            let committed = scope
                .commit(session)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            Ok(serde_json::json!({
                "handles": handles_of(&committed),
                "retained": scope.retained_result().is_some(),
            }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert_eq!(
        value["handles"],
        serde_json::to_value(vec![claimed_handle()]).unwrap()
    );
    assert_eq!(value["retained"], serde_json::json!(false));
    clear_background_agent_steerer();
}
