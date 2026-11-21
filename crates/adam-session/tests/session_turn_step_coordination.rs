//! `execution/session/turn-step.test.ts`: `describe("recordTaskInputRequestStep")` and
//! `describe("dispatchCoordinationStep")`.
//!
//! eve mocks `readDurableSession`/`createDurableSessionState` and the compiled-bundle cache. Here
//! `record_task_input_request` reads a real durable state, and `dispatch_coordination` runs inside
//! a real workflow run over a real session cursor whose inbox the run claims. eve's
//! `startMock`/`workflowWritesByNamespace` observations become "no child run started and nothing
//! written to the session stream" on the real store.

#![allow(clippy::result_large_err)]

mod support;

use std::sync::Arc;

use adam_harness::coordination::{get_pending_coordination_batch, set_pending_coordination_batch};
use adam_harness::emission_state::set_harness_emission_state;
use adam_harness::proxy_input_requests::get_proxy_input_requests;
use adam_harness::types::HarnessSession;
use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{JsonObject, JsonValue, TaskInputRequestDelivery};
use adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
use adam_session::coordination_dispatch_step::dispatch_coordination;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step::TurnStepDependencies;
use adam_session::session_inbox::SessionInbox;
use adam_session::tasks::parent::hitl_proxy_steps::{
    RecordedTaskInputRequest, record_task_input_request,
};
use adam_workflow::WorkflowError;
use parking_lot::Mutex;
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// describe("recordTaskInputRequestStep")
// ---------------------------------------------------------------------------------------------

fn task_request(task_id: &str) -> TaskInputRequestDelivery {
    serde_json::from_value(json!({
        "replyTo": "eve:workflow-tool-run-answer:run-1:0",
        "request": {
            "action": { "callId": "call-q", "input": {}, "kind": "tool-call", "toolName": "ask" },
            "kind": "question",
            "prompt": "Which?",
            "requestId": "request-1",
        },
        "sequence": 1,
        "stepIndex": 2,
        "taskId": task_id,
        "turnId": "turn_child",
    }))
    .expect("task input request")
}

/// eve's `createStubSession`.
fn stub_session() -> HarnessSession {
    HarnessSession {
        continuation_token: "test-token".into(),
        session_id: "sess-test".into(),
        ..Default::default()
    }
}

/// eve: "records an exact route only for a current task owned by this parent".
#[test]
fn records_an_exact_route_only_for_a_current_task_owned_by_this_parent() {
    let state: JsonObject = serde_json::from_value(json!({
        "eve.workflowTool": {
            "version": 3,
            "runs": [{
                "callId": "task-1",
                "toolName": "research",
                "lifetime": "session",
                "origin": { "turnId": "turn-parent", "stepIndex": 0 },
                "address": { "runId": "run-1", "hookToken": "task-token" },
                "task": {
                    "dispatchContext": { "auth": { "current": null, "initiator": null } },
                    "metadata": { "kind": "tool", "name": "research" },
                    "taskId": "task-1",
                },
            }],
        },
    }))
    .unwrap();
    let session = HarnessSession {
        state: Some(state),
        ..stub_session()
    };

    let recorded = record_task_input_request(
        &task_request("task-1"),
        &create_durable_session_state(&session),
    )
    .expect("record succeeds");
    let RecordedTaskInputRequest::Accepted {
        request,
        session_state,
        ..
    } = recorded
    else {
        panic!("expected the request to be accepted");
    };
    let routes = get_proxy_input_requests(session_state.session_state());
    assert_eq!(
        serde_json::to_value(routes.get("task-1:request-1").expect("the exact route")).unwrap(),
        json!({
            "childContinuationToken": "eve:workflow-tool-run-answer:run-1:0",
            "childRequestId": "request-1",
            "kind": "question",
            "taskId": "task-1",
        })
    );
    assert_eq!(
        request.request.as_ref().expect("the request")["requestId"],
        "task-1:request-1"
    );
}

/// eve: "rejects cross-session and stale batches without recording a route".
#[test]
fn rejects_cross_session_and_stale_batches_without_recording_a_route() {
    let session_state = create_durable_session_state(&stub_session());
    assert_eq!(
        record_task_input_request(&task_request("foreign-task"), &session_state)
            .expect("record succeeds"),
        RecordedTaskInputRequest::Rejected
    );
}

// ---------------------------------------------------------------------------------------------
// describe("dispatchCoordinationStep")
// ---------------------------------------------------------------------------------------------

/// A session with one pending coordination batch stored as eve's `setPendingCoordinationBatch`
/// would store it. `runtime_actions` is written raw: eve's fixtures park `subagent-call`
/// requests adam's typed batch cannot hold.
fn with_pending_batch(
    session: HarnessSession,
    runtime_actions: JsonValue,
    event: JsonValue,
) -> HarnessSession {
    let typed = set_pending_coordination_batch(
        Vec::new(),
        Vec::new(),
        serde_json::from_value(event).expect("event"),
        None,
        Vec::new(),
        &session,
    )
    .expect("batch");
    let mut state = typed.state.clone().unwrap_or_default();
    state
        .get_mut("eve.runtime.pendingCoordinationBatch")
        .expect("the batch")["runtimeActions"] = runtime_actions;
    HarnessSession {
        state: Some(state),
        ..typed
    }
}

struct Dispatched {
    result: Result<usize, String>,
    session_state: DurableSessionState,
    stream_events: usize,
}

/// Runs `dispatchCoordinationStep({ action: "park", ... })` inside a real workflow run.
async fn dispatch(run_id: &str, session: HarnessSession) -> Dispatched {
    type Slot = Arc<Mutex<Option<(Result<usize, String>, DurableSessionState)>>>;
    let slot: Slot = Arc::default();
    let out = slot.clone();
    let session_id = session.session_id.clone();
    let (engine, outcome) = support::run_ctx(run_id, move |ctx| {
        let (out, session, session_id) = (out.clone(), session.clone(), session_id.clone());
        async move {
            let inbox = SessionInbox::new(ctx.clone(), &session_id);
            inbox
                .claim_session_hook(&session_command_hook_token(&session_id))
                .await
                .map_err(|error| WorkflowError::failed(error.to_string()))?;
            let mut cursor = SessionStateCursor::new(
                inbox,
                ctx.writable(None),
                JsonObject::new(),
                create_durable_session_state(&session),
            );
            let deps = TurnStepDependencies::new(ctx.writable(None));
            let result = dispatch_coordination(
                &ctx,
                &mut cursor,
                &RootOnlyChildSessionRuntime,
                &serde_json::from_value(json!({ "inbox": "generated-owner-token" })).unwrap(),
                &deps,
                &Default::default(),
            )
            .await
            .map(|results| results.len())
            .map_err(|error| error.to_string());
            *out.lock() = Some((result, cursor.session_state().clone()));
            Ok(JsonValue::Null)
        }
    })
    .await;
    outcome.expect("the run completes");
    let store = engine.store();
    let mut stream_events = 0;
    for stream in store.list_streams(run_id).await.expect("streams") {
        let chunks = store
            .stream_chunks(run_id, &stream, 0, 10_000)
            .await
            .expect("chunks");
        stream_events += chunks.chunks.len();
    }
    let (result, session_state) = slot.lock().take().expect("dispatched");
    Dispatched {
        result,
        session_state,
        stream_events,
    }
}

/// eve: "repairs an empty pending turn id from the active session turn". Parity bug fixed here:
/// adam dispatched the batch under its empty turn id.
#[tokio::test]
async fn repairs_an_empty_pending_turn_id_from_the_active_session_turn() {
    let session = with_pending_batch(
        stub_session(),
        json!([{ "callId": "call-1", "input": {}, "kind": "tool-call", "toolName": "task_cancel" }]),
        json!({ "sequence": 3, "stepIndex": 2, "turnId": "" }),
    );
    let session = set_harness_emission_state(
        &session,
        &serde_json::from_value(
            json!({ "sequence": 3, "sessionStarted": true, "stepIndex": 2, "turnId": "" }),
        )
        .unwrap(),
    );
    let before = create_durable_session_state(&session);
    let dispatched = dispatch("coordination-repair", session).await;
    dispatched.result.expect("dispatched");
    assert_ne!(dispatched.session_state, before);
    assert_eq!(
        get_pending_coordination_batch(dispatched.session_state.session_state())
            .expect("the batch")
            .event
            .turn_id,
        "turn_3"
    );
}

fn delegated_parent() -> HarnessSession {
    HarnessSession {
        continuation_token: "http:parent".into(),
        root_session_id: Some("root-session".into()),
        session_id: "parent-session".into(),
        ..Default::default()
    }
}

fn turn_0() -> JsonValue {
    json!({ "sequence": 0, "stepIndex": 0, "turnId": "turn_0" })
}

async fn assert_rejects_subagent_call(run_id: &str, session: HarnessSession) {
    let before = create_durable_session_state(&session);
    let dispatched = dispatch(run_id, session).await;
    assert_eq!(
        dispatched.result,
        Err("Unsupported coordination request \"subagent-call\".".to_string())
    );
    assert_eq!(dispatched.session_state, before);
    assert_eq!(dispatched.stream_events, 0);
}

/// eve: "rejects direct agent actions outside a workflow-tool execute". Parity bug fixed here:
/// adam's typed batch read the unsupported request as "no batch" and dispatched nothing,
/// leaving the turn waiting on a call nobody would answer.
#[tokio::test]
async fn rejects_direct_agent_actions_outside_a_workflow_tool_execute() {
    let session = with_pending_batch(
        delegated_parent(),
        json!([{
            "callId": "call-1",
            "description": "Runtime action event description.",
            "input": { "message": "investigate latest routing" },
            "kind": "subagent-call",
            "name": "agent",
            "nodeId": "subagents/agent",
            "subagentName": "agent",
        }]),
        turn_0(),
    );
    assert_rejects_subagent_call("coordination-direct-agent", session).await;
}

/// eve: "blocks a stale recursive agent call from a delegated session".
#[tokio::test]
async fn blocks_a_stale_recursive_agent_call_from_a_delegated_session() {
    let session = with_pending_batch(
        delegated_parent(),
        json!([{
            "callId": "call-1",
            "description": "Delegate the work.",
            "input": { "message": "try to recurse" },
            "kind": "subagent-call",
            "name": "agent",
            "nodeId": "__root__",
            "subagentName": "agent",
        }]),
        turn_0(),
    );
    assert_rejects_subagent_call("coordination-stale-recursive", session).await;
}

/// eve: "blocks a dynamic subagent call when the current selection omits it".
#[tokio::test]
async fn blocks_a_dynamic_subagent_call_when_the_current_selection_omits_it() {
    let session = with_pending_batch(
        HarnessSession {
            root_session_id: None,
            ..delegated_parent()
        },
        json!([{
            "callId": "call-dynamic",
            "description": "Research the request.",
            "input": { "message": "investigate" },
            "kind": "subagent-call",
            "name": "researcher",
            "nodeId": "subagents/researcher",
            "subagentName": "researcher",
        }]),
        turn_0(),
    );
    assert_rejects_subagent_call("coordination-dynamic-omitted", session).await;
}
