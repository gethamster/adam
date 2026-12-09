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
//! Fresh dispatch (every case whose call starts a *new* task: `execute("new-call", "")`, an empty
//! `agentId`, and the concurrent claim of an *available* `agent-2` in "preserves a different
//! child's claim made while steering was pending") goes through
//! `BackgroundToolExecutionScope::start`'s reservation/claim branch, which really starts
//! `workflow_tool_run_workflow_id()` on the engine in its `startBackgroundWorkflowToolRun` step and
//! then waits for the run that owns the task inbox to accept `ready`
//! (`wait_for_task_command_owner`). eve mocks `startTaskRun`/`waitForTaskCommandOwner`; here
//! [`support::register_workflow_tool_run_stub`] registers a stand-in body under the real workflow
//! id that claims the inbox token and accepts commands, and [`support::World::drive`] runs parent
//! and task run side by side in virtual time until the handshake lands. eve's
//! `expect(startTaskRun).toHaveBeenCalledWith(workflow.input ...)` becomes a read of the started
//! run's durable input ([`support::World::runs_of`]).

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
    WorkflowToolRunAddress, WorkflowToolRunOrigin, find_background_workflow_tool_run,
    register_workflow_tool_run,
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
            extra: Default::default(),
            turn_id: "turn-1".to_string(),
            step_index: 0,
        },
        address: WorkflowToolRunAddress {
            extra: Default::default(),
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
                completion_lease: None,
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
            let result: adam_protocol::ActionResultData = serde_json::from_value(serde_json::json!({
                "result":{"kind":"tool-result","callId":"steering-call","toolName":"research","output":receipt},
                "status":"completed","sequence":8,"stepIndex":0,"turnId":"turn_0"
            })).unwrap();
            assert!(scope.defer_task_receipt(&result).unwrap());
            assert!(find_background_workflow_tool_run(session.state.as_ref(), "original-task").unwrap().unwrap().task.references.is_empty(), "attempted reference is not yet committed");
            let committed = scope
                .commit(session)
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let task = find_background_workflow_tool_run(committed.state.as_ref(), "original-task").unwrap().unwrap();
            let reference = &task.task.references[0];
            let owner = reference.task.as_ref().unwrap();
            assert_eq!((owner.owner_turn_id.as_str(),owner.owner_call_id.as_str()),("turn-1",task.call_id.as_str()));
            assert_eq!((owner.turn_id.as_str(),owner.call_id.as_str()),("turn_0","steering-call"));
            assert_eq!(reference.sequence,8);
            let decorated=scope.decorate(adam_harness::types::StepResult::new(adam_harness::types::StepNext::Continue,committed.clone()));
            let handoff=&decorated.background_tasks.as_ref().unwrap()[0];
            assert!(handoff.reference); assert_eq!(handoff.receipt.as_ref(),Some(reference));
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
            let retained = scope.retained_result();
            if turn_cancellation {
                let (retained_session, tasks) = retained.as_ref().expect("retains the reference");
                assert_eq!(handles_of(retained_session), handles_of(&committed));
                assert_eq!(tasks.len(), 1);
                let reference = &tasks[0];
                assert!(reference.reference);
                assert_eq!(reference.call_id.as_deref(), Some("steering-call"));
                assert_eq!(reference.task_id, "original-task");
                assert_eq!(reference.task_run_id, "original-task-run");
                assert_eq!(reference.task_inbox_token, "original-task-inbox");
                assert!(
                    reference.receipt.is_none(),
                    "direct execution emits no receipt"
                );
                assert_eq!(
                    find_background_workflow_tool_run(
                        retained_session.state.as_ref(),
                        "original-task"
                    )
                    .expect("retained registry"),
                    Some(original_task_entry())
                );
            }
            Ok(serde_json::json!({
                "handles": handles_of(&committed),
                "retained": retained.is_some(),
            }))
        }
    })
    .await;

    let value = outcome.expect("scope executes");
    assert_eq!(
        value["handles"],
        serde_json::to_value(vec![claimed_handle()]).unwrap()
    );
    assert_eq!(value["retained"], serde_json::json!(turn_cancellation));
    assert_eq!(steerer.calls().len(), 1);
    clear_background_agent_steerer();
}

mod fresh_dispatch {
    //! eve's fresh-dispatch cases: see the module docs above for how the task run is started and
    //! its `ready` handshake completed.

    use super::*;
    use adam_context::keys::{ACTIVITY_OBSERVER_KEY, AUTH_KEY, INITIATOR_AUTH_KEY};
    use adam_definitions::tool::ToolLabel;
    use adam_protocol::{ActivityObserverConfig, SessionAuth, SessionAuthContext};
    use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;
    use adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs;
    use adam_workflow::RunStatus;
    use adam_workflow::executor::ExecutionOutcome;

    /// What one fresh-dispatch case runs: the call's id, `agentId`, tool definition, and the
    /// step context's auth and activity observer (eve's `createScope(session, observer, auth)`).
    #[derive(Clone)]
    struct FreshCall {
        call_id: &'static str,
        agent_id: &'static str,
        definition: BackgroundExecutableTool,
        auth: SessionAuth,
        observer: Option<ActivityObserverConfig>,
    }

    fn fresh_call(definition: BackgroundExecutableTool) -> FreshCall {
        FreshCall {
            call_id: "new-call",
            agent_id: "",
            definition,
            auth: SessionAuth::default(),
            observer: None,
        }
    }

    /// eve's `definition` for `kind: "tool"`: an authored background tool with no node id.
    fn tool_definition(name: &str) -> BackgroundExecutableTool {
        BackgroundExecutableTool {
            node_id: None,
            ..subagent_definition(name)
        }
    }

    fn auth_context(principal_id: &str) -> SessionAuthContext {
        serde_json::from_value(serde_json::json!({
            "attributes": {},
            "authenticator": "test-idp",
            "issuer": "test-idp",
            "principalId": principal_id,
            "principalType": "user",
        }))
        .expect("auth context")
    }

    fn activity_observer() -> ActivityObserverConfig {
        serde_json::from_value(serde_json::json!({
            "sink": { "url": "https://parent.example/activity", "version": 1 },
            "workIdentity": {
                "id": "work:root",
                "kind": "root-turn",
                "rootSessionId": "parent",
                "rootTurnId": "turn-2",
            },
        }))
        .expect("activity observer")
    }

    fn step_context(call: &FreshCall) -> adam_context::SharedContext {
        let mut container = ContextContainer::new();
        container.set(&AUTH_KEY, call.auth.current.clone());
        container.set(&INITIATOR_AUTH_KEY, call.auth.initiator.clone());
        if let Some(observer) = &call.observer {
            container.set(&ACTIVITY_OBSERVER_KEY, observer.clone());
        }
        share(container)
    }

    async fn execute_definition(
        scope: &BackgroundToolExecutionScope,
        call_id: &str,
        agent_id: &str,
        definition: BackgroundExecutableTool,
    ) -> Result<JsonValue, adam_definitions::tool::ToolError> {
        let input = tool_input(agent_id);
        let batch = create_background_tool_call_batch();
        batch.set_tool(&definition.name, Some(definition.clone()));
        batch
            .register(call_id, &input, &definition.name)
            .expect("admits the call");
        scope
            .execute(
                batch,
                definition,
                ToolExecuteOptions {
                    completion_lease: None,
                    tool_call_id: call_id.to_string(),
                    abort: CancelToken::new(),
                    messages: Vec::new(),
                },
                input,
            )
            .await
    }

    /// The committed session's newly created task entry (eve's
    /// `getBackgroundWorkflowToolRuns(committed.state).find(taskId !== entry.task.taskId)`).
    fn created_task(session: &HarnessSession) -> Option<BackgroundWorkflowToolRun> {
        get_background_workflow_tool_runs(session.state.as_ref())
            .expect("reads the task index")
            .into_iter()
            .find(|candidate| candidate.task.task_id != "original-task")
    }

    /// Runs one fresh call through a scope over `create_session(true)` and commits it; returns
    /// the receipt, the created task's payload, and the world (for the started run's input).
    async fn dispatch_fresh(run_id: &'static str, call: FreshCall) -> (support::World, JsonValue) {
        let world = support::World::new();
        support::register_workflow_tool_run_stub(&world.engine);
        let session = create_session(true);
        let handle = support::start_ctx(&world.engine, run_id, move |ctx| {
            let session = session.clone();
            let call = call.clone();
            async move {
                let scope = BackgroundToolExecutionScope::new(session.clone(), ctx)
                    .with_context(step_context(&call));
                let receipt =
                    execute_definition(&scope, call.call_id, call.agent_id, call.definition)
                        .await
                        .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                let committed = scope
                    .commit(session)
                    .await
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                let task = created_task(&committed);
                Ok(serde_json::json!({
                    "receipt": receipt,
                    "task": task.as_ref().map(|task| serde_json::to_value(&task.task).expect("task")),
                    "runId": task.as_ref().map(|task| task.address.run_id.clone()),
                }))
            }
        })
        .await;
        let outcome = world.drive(handle.run_id(), 32).await;
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        let value = handle.return_value().await.expect("the fresh dispatch");
        (world, value)
    }

    #[tokio::test]
    async fn persists_the_creating_turns_auth_on_the_background_task() {
        let _guard = STEER_SEAM_LOCK.lock().await;
        let creator = SessionAuth {
            current: Some(auth_context("creator-current")),
            initiator: Some(auth_context("creator-initiator")),
        };
        let (world, value) = dispatch_fresh(
            "fresh-creator-auth",
            FreshCall {
                auth: creator.clone(),
                ..fresh_call(subagent_definition("research"))
            },
        )
        .await;
        assert_eq!(
            value["task"]["dispatchContext"],
            serde_json::json!({ "auth": serde_json::to_value(&creator).unwrap() })
        );

        // The started run is the task's recorded owner, and it carries the same session auth.
        let runs = world.runs_of(&workflow_tool_run_workflow_id()).await;
        assert_eq!(runs.len(), 1);
        assert_eq!(value["runId"], serde_json::json!(runs[0].run_id));
        assert_eq!(
            runs[0].input["session"]["auth"],
            serde_json::to_value(&creator).unwrap()
        );

        // Re-registering the same task under a later turn's auth keeps the creator's
        // (`registerWorkflowToolRun(committed, { ...task, dispatchContext: later })`).
        let task: WorkflowTaskPayload =
            serde_json::from_value(value["task"].clone()).expect("task payload");
        let created = BackgroundWorkflowToolRun {
            call_id: "new-call".to_string(),
            task,
            ..original_task_entry()
        };
        let committed = register_workflow_tool_run(
            create_session(true).state.as_ref(),
            adam_tasks::WorkflowToolRun::Background(created.clone()),
        )
        .expect("registers the created task");
        let mut later = created.clone();
        later.task.dispatch_context.auth = SessionAuth {
            current: Some(auth_context("later-current")),
            initiator: Some(auth_context("later-initiator")),
        };
        let replayed = register_workflow_tool_run(
            committed.as_ref(),
            adam_tasks::WorkflowToolRun::Background(later),
        )
        .expect("re-registers");
        let replayed = get_background_workflow_tool_runs(replayed.as_ref())
            .expect("reads the task index")
            .into_iter()
            .find(|candidate| candidate.task.task_id == created.task.task_id)
            .expect("replayed task");
        assert_eq!(replayed.task.dispatch_context.auth, creator);
    }

    #[tokio::test]
    async fn persists_schedule_shaped_auth_with_no_current_principal_and_one_session_initiator() {
        let _guard = STEER_SEAM_LOCK.lock().await;
        let schedule = SessionAuth {
            current: None,
            initiator: Some(auth_context("session-initiator")),
        };
        let (_world, value) = dispatch_fresh(
            "fresh-schedule-auth",
            FreshCall {
                auth: schedule.clone(),
                ..fresh_call(subagent_definition("research"))
            },
        )
        .await;
        assert_eq!(
            value["task"]["dispatchContext"],
            serde_json::json!({ "auth": serde_json::to_value(&schedule).unwrap() })
        );
    }

    async fn retains_activity_identity(run_id: &'static str, definition: BackgroundExecutableTool) {
        let _guard = STEER_SEAM_LOCK.lock().await;
        let (world, value) = dispatch_fresh(
            run_id,
            FreshCall {
                observer: Some(activity_observer()),
                ..fresh_call(definition)
            },
        )
        .await;
        let identity = &value["task"]["activityWorkIdentity"];
        // The started run carries the task's own observer (`startTaskRun({ activityObserver })`):
        // the parent's sink, addressed at the task's work identity.
        let runs = world.runs_of(&workflow_tool_run_workflow_id()).await;
        assert_eq!(runs.len(), 1);
        assert_eq!(
            runs[0].input["activityObserver"],
            serde_json::json!({
                "sink": { "url": "https://parent.example/activity", "version": 1 },
                "workIdentity": identity,
            })
        );
        assert_eq!(identity["callId"], serde_json::json!("new-call"), "{value}");
        assert_eq!(identity["kind"], serde_json::json!("task"));
        assert_eq!(identity["name"], serde_json::json!("research"));
        assert_eq!(identity["parentId"], serde_json::json!("work:root"));
        assert_eq!(identity["rootSessionId"], serde_json::json!("parent"));
        assert_eq!(identity["rootTurnId"], serde_json::json!("turn-2"));
    }

    /// eve: `it.each(["subagent", "tool"])("retains activity identity for parent-owned
    /// settlement (%s)")`.
    #[tokio::test]
    async fn retains_activity_identity_for_parent_owned_settlement_subagent() {
        retains_activity_identity("fresh-activity-subagent", subagent_definition("research")).await;
    }

    #[tokio::test]
    async fn retains_activity_identity_for_parent_owned_settlement_tool() {
        retains_activity_identity("fresh-activity-tool", tool_definition("research")).await;
    }

    /// eve: "persists a tool-derived task label without changing its subagent identity". eve's
    /// label callback also mutates its input to prove the run still starts with the original;
    /// adam's `LabelStartFn` takes `&JsonValue`, so that mutation cannot be expressed — the
    /// started run's input is still asserted unchanged.
    #[tokio::test]
    async fn persists_a_tool_derived_task_label_without_changing_its_subagent_identity() {
        let _guard = STEER_SEAM_LOCK.lock().await;
        let definition = BackgroundExecutableTool {
            label: Some(ToolLabel {
                start: Some(Arc::new(|_input: &JsonValue| "Investigator".to_string())),
                ..Default::default()
            }),
            ..subagent_definition("research")
        };
        let (world, value) = dispatch_fresh(
            "fresh-label",
            FreshCall {
                observer: Some(activity_observer()),
                ..fresh_call(definition)
            },
        )
        .await;

        let runs = world.runs_of(&workflow_tool_run_workflow_id()).await;
        assert_eq!(runs.len(), 1);
        assert_eq!(
            runs[0].input["input"],
            serde_json::json!({ "agentId": "", "message": "Use the updated instruction" })
        );
        assert_eq!(
            value["task"]["activityWorkIdentity"]["label"],
            serde_json::json!("Investigator"),
            "{value}"
        );
        assert_eq!(
            value["task"]["activityWorkIdentity"]["name"],
            serde_json::json!("research")
        );
        assert_eq!(
            value["task"]["metadata"]["name"],
            serde_json::json!("research")
        );
    }

    /// A steerer whose delivery stays pending until the test opens its gate (eve's
    /// `mockReturnValueOnce(delivery.promise)` + `delivery.resolve()`).
    struct GatedSteerer {
        gate: tokio::sync::watch::Receiver<bool>,
    }

    impl BackgroundAgentSteerer for GatedSteerer {
        fn steer<'a>(
            &'a self,
            _ctx: &'a adam_context::SharedContext,
            _handle: &'a AgentHandle,
            _call_id: &'a str,
            _input: &'a JsonObject,
            _session: &'a HarnessSession,
        ) -> BoxFuture<'a, Result<(), String>> {
            let mut gate = self.gate.clone();
            Box::pin(async move {
                gate.wait_for(|open| *open)
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            })
        }
    }

    /// eve: "preserves a different child's claim made while steering was pending". While the
    /// first call's steering of `agent-1` is still in flight, a second call claims the
    /// *available* `agent-2` and starts a fresh task for it; when the steering then settles,
    /// the commit keeps both the original claim and the new one.
    #[tokio::test]
    async fn preserves_a_different_childs_claim_made_while_steering_was_pending() {
        let _guard = STEER_SEAM_LOCK.lock().await;
        let (open, gate) = tokio::sync::watch::channel(false);
        let open = Arc::new(open);
        set_background_agent_steerer(Arc::new(GatedSteerer { gate }));

        let second_identity = AgentIdentity {
            id: "agent-2".to_string(),
            ..identity()
        };
        let base = create_session(true);
        let session = HarnessSession {
            state: Some(
                set_agent_handle_store(
                    base.state.as_ref(),
                    &AgentHandleStore {
                        handles: vec![
                            claimed_handle(),
                            AgentHandle::Available {
                                identity: second_identity.clone(),
                                address: AgentAddress::Local {
                                    session_id: "second-session".to_string(),
                                    continuation_token: "child-token".to_string(),
                                },
                            },
                        ],
                        extra: JsonObject::new(),
                    },
                )
                .expect("sets both handles"),
            ),
            ..base
        };

        let world = support::World::new();
        support::register_workflow_tool_run_stub(&world.engine);
        let handle = support::start_ctx(&world.engine, "fresh-pending-steer", move |ctx| {
            let session = session.clone();
            let open = Arc::clone(&open);
            async move {
                let scope = BackgroundToolExecutionScope::new(session.clone(), ctx)
                    .with_context(share(ContextContainer::new()));
                let first = execute_scope(&scope, "steering-call", "agent-1", "research");
                let second = async {
                    let result = execute_scope(&scope, "second-call", "agent-2", "research").await;
                    // `delivery.resolve()` only after the second call's claim has landed.
                    let _ = open.send(true);
                    result
                };
                let (first, second) = tokio::join!(first, second);
                first.map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                second.map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                let committed = scope
                    .commit(session)
                    .await
                    .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                Ok(serde_json::json!({ "handles": handles_of(&committed) }))
            }
        })
        .await;
        let outcome = world.drive(handle.run_id(), 32).await;
        clear_background_agent_steerer();
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        let value = handle.return_value().await.expect("both calls settle");

        let handles: Vec<AgentHandle> =
            serde_json::from_value(value["handles"].clone()).expect("handles");
        assert_eq!(handles.len(), 2, "{handles:?}");
        assert_eq!(handles[0], claimed_handle());
        match &handles[1] {
            AgentHandle::Claimed {
                identity, call_id, ..
            } => {
                assert_eq!(identity, &second_identity);
                assert_eq!(call_id.as_deref(), Some("second-call"));
            }
            other => panic!("agent-2 must be claimed by the second call, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn completed_provider_contexts_release_every_growing_session_snapshot() {
    use adam_context::ContextReaderExt;
    use adam_context::provider::FrameworkContextProvider;
    use adam_session::tasks::parent::tool_execution::BackgroundToolExecutionProvider;
    let (_, outcome) = support::run_ctx("provider-lifetime", |workflow_ctx| async move {
        let provider = BackgroundToolExecutionProvider { workflow_ctx };
        let mut session = HarnessSession::default();
        for index in 0..100 {
            session
                .history
                .push(adam_protocol::ModelMessage::user_text(format!(
                    "{index}: {}",
                    "x".repeat(1024)
                )));
            let context = share(ContextContainer::new());
            let lifetime = Arc::downgrade(&context);
            provider.create(&context, &session).await.unwrap();
            let executor = context
                .lock()
                .get(&adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY)
                .cloned()
                .unwrap();
            let executor_lifetime = Arc::downgrade(&executor);
            drop(context);
            assert!(
                lifetime.upgrade().is_none(),
                "step {index} retained its context and history through its provider"
            );
            drop(executor);
            assert!(executor_lifetime.upgrade().is_none());
        }
        Ok(serde_json::json!(true))
    })
    .await;
    assert_eq!(outcome.unwrap(), serde_json::json!(true));
}
