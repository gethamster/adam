//! Restored workflow requests must prove exact gate admission before any child run is started.
#![allow(clippy::result_large_err)]

mod support;

use std::sync::Arc;

use adam_harness::coordination::{
    PendingCoordinationEventMetadata, set_pending_coordination_batch,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, JsonValue, RuntimeActionResult, WorkflowTaskRequest};
use adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
use adam_session::coordination_dispatch_step::dispatch_coordination;
use adam_session::durable_session_store::{DurableSessionState, create_durable_session_state};
use adam_session::session::state_cursor::SessionStateCursor;
use adam_session::session::turn_step::TurnStepDependencies;
use adam_session::session_inbox::SessionInbox;
use adam_tasks::{BlockingWorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin};
use parking_lot::Mutex;
use serde_json::json;

fn task(call_id: &str) -> WorkflowTaskRequest {
    serde_json::from_value(json!({
        "callId":call_id, "toolName":"deploy", "workflowId":"workflow//captured/deploy",
        "nodeId":"workers/deployer", "input":{"z":[1,null],"a":{"y":true,"b":3}},
        "executeInput":{"target":"staging","options":{"z":2,"a":1}}
    }))
    .unwrap()
}

fn event() -> PendingCoordinationEventMetadata {
    PendingCoordinationEventMetadata {
        sequence: 1,
        step_index: 0,
        turn_id: "turn_1".into(),
    }
}

fn pending(tasks: Vec<WorkflowTaskRequest>, reserved: Option<&str>) -> HarnessSession {
    let mut session = HarnessSession {
        continuation_token: "admission-parent-token".into(),
        session_id: "admission-parent".into(),
        ..Default::default()
    };
    // This background sibling already owns session capacity and must never be pruned on refusal.
    session.state = Some(
        serde_json::from_value(json!({"eve.workflowTool": {
            "version":3,"runs":[{
                "callId":"background-sibling","toolName":"research","lifetime":"session",
                "origin":{"turnId":"turn_old","stepIndex":0},
                "address":{"runId":"background-run","hookToken":"background-token"},
                "task":{"dispatchContext":{"auth":{"current":null,"initiator":null}},
                    "metadata":{"kind":"tool","name":"research"},"taskId":"background-task"}
            }]
        }}))
        .unwrap(),
    );
    if let Some(call_id) = reserved {
        session.state = adam_tasks::register_workflow_tool_run(
            session.state.as_ref(),
            BlockingWorkflowToolRun {
                call_id: call_id.into(),
                tool_name: "deploy".into(),
                origin: WorkflowToolRunOrigin {
                    turn_id: event().turn_id,
                    step_index: 0,
                    extra: Default::default(),
                },
                address: WorkflowToolRunAddress {
                    run_id: "reserved-old-run".into(),
                    hook_token: "reserved-token".into(),
                    extra: Default::default(),
                },
                extra: Default::default(),
            }
            .into(),
        )
        .unwrap();
    }
    let calls: Vec<_> = tasks.iter().map(|task| json!({
        "type":"tool-call", "toolCallId":task.call_id, "toolName":task.tool_name, "input":task.input
    })).collect();
    let messages = serde_json::from_value(json!([{"role":"assistant","content":calls}])).unwrap();
    set_pending_coordination_batch(Vec::new(), tasks, event(), None, messages, &session).unwrap()
}

struct Observed {
    results: Vec<RuntimeActionResult>,
    state: DurableSessionState,
    started: Vec<adam_workflow::WorkflowRun>,
}

async fn dispatch(run_id: &str, session: HarnessSession, direct: bool) -> Observed {
    type Slot = Arc<Mutex<Option<(Vec<RuntimeActionResult>, DurableSessionState)>>>;
    let slot: Slot = Arc::default();
    let output = slot.clone();
    // Reconstruct the pending request from its actual durable codec; no live gate witness is kept.
    let session: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&session).unwrap()).unwrap();
    let engine = support::build_engine();
    support::register_workflow_tool_run_stub(&engine);
    let (engine, result) = support::run_ctx_on(&engine, run_id, move |ctx| {
        let output = output.clone();
        let session = session.clone();
        async move {
            let inbox = SessionInbox::new(ctx.clone(), &session.session_id);
            inbox
                .claim_session_hook(&adam_protocol::inbox::session_command_hook_token(
                    &session.session_id,
                ))
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
            let mut cursor = SessionStateCursor::new(
                inbox,
                ctx.writable(None),
                JsonObject::new(),
                create_durable_session_state(&session),
            );
            let owner = serde_json::from_value(json!({"inbox":"owner-inbox"})).unwrap();
            let results = if direct {
                let request = adam_harness::coordination::get_pending_coordination_batch(
                    cursor.session_state().session_state(),
                )
                .unwrap()
                .tasks[0]
                    .clone();
                adam_session::tools::workflow::start::start_workflow_task(
                    &ctx,
                    &mut cursor,
                    adam_session::tools::workflow::start::StartWorkflowTaskInput {
                        agents: Default::default(),
                        owner,
                        task: request,
                        event: event(),
                        requester: None,
                    },
                )
                .await
                .map_err(|e| adam_workflow::WorkflowError::failed(e.to_string()))?
                .map(RuntimeActionResult::ToolResult)
                .into_iter()
                .collect()
            } else {
                dispatch_coordination(
                    &ctx,
                    &mut cursor,
                    &RootOnlyChildSessionRuntime,
                    &owner,
                    &TurnStepDependencies::new(ctx.writable(None)),
                    &Default::default(),
                )
                .await
                .map_err(|e| adam_workflow::WorkflowError::failed(e.to_string()))?
            };
            *output.lock() = Some((results, cursor.session_state().clone()));
            Ok(JsonValue::Null)
        }
    })
    .await;
    result.unwrap();
    let started = engine
        .store()
        .list_runs(adam_workflow::store::ListRunsParams {
            workflow_name: Some(
                adam_session::tools::workflow::start::workflow_tool_run_workflow_id(),
            ),
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data;
    let (results, state) = slot.lock().take().unwrap();
    Observed {
        results,
        state,
        started,
    }
}

async fn assert_terminal_settlement(observed: &Observed, call_id: &str) {
    let durable = observed.state.session();
    let session = HarnessSession {
        state: durable.state.clone(),
        history: durable.history.clone(),
        ..Default::default()
    };
    let settled = adam_harness::coordination::resolve_pending_coordination(
        None,
        &session,
        Some(&adam_harness::types::StepInput {
            runtime_action_results: Some(observed.results.clone()),
            ..Default::default()
        }),
        None,
    )
    .await
    .unwrap();
    assert!(
        adam_harness::coordination::get_pending_coordination_batch(settled.session.state.as_ref())
            .is_none()
    );
    let messages = serde_json::to_value(settled.messages).unwrap();
    let results: Vec<_> = messages
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == json!("tool-result") && part["toolCallId"] == json!(call_id))
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0]["output"]["value"]["tool"]["result"],
        json!("not_run")
    );
}

#[tokio::test]
async fn workflow_admission_refuses_missing_and_modified_requests_before_start() {
    let admitted = serde_json::to_value(task("call-a").admitted()).unwrap();
    for (index, (key, value)) in [
        ("admission", json!(null)),
        ("admission", json!("malformed")),
        (
            "admission",
            json!({"callId":"call-a","fingerprint":"wrong","extra":true}),
        ),
        ("callId", json!("changed-call")),
        ("toolName", json!("changed-tool")),
        ("workflowId", json!("workflow//other")),
        ("nodeId", json!("other-node")),
        ("input", json!({"changed":true})),
        ("executeInput", json!({"target":"production"})),
    ]
    .into_iter()
    .enumerate()
    {
        let mut changed = admitted.clone();
        changed[key] = value;
        let task: WorkflowTaskRequest = serde_json::from_value(changed).unwrap();
        let session = pending(vec![task.clone()], Some(&task.call_id));
        let observed = dispatch(
            &format!("workflow-admission-rejected-{index}"),
            session,
            false,
        )
        .await;
        assert!(observed.started.is_empty(), "started modified {key}");
        assert_eq!(observed.results.len(), 1);
        let RuntimeActionResult::ToolResult(result) = &observed.results[0] else {
            panic!("not a tool denial")
        };
        assert_eq!(result.call_id, task.call_id);
        assert_eq!(result.output["code"], json!("TOOL_EXECUTION_DENIED"));
        assert_eq!(result.output["tool"]["result"], json!("not_run"));
        assert_terminal_settlement(&observed, &task.call_id).await;
        assert!(
            adam_tasks::get_blocking_workflow_tool_runs(observed.state.session_state(), None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            adam_tasks::get_background_workflow_tool_runs(observed.state.session_state())
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn workflow_admission_allows_key_reordered_siblings_and_preserves_refused_pairing() {
    let mut changed = task("bad").admitted();
    changed.input.insert("changed".into(), json!(true));
    let mut encoded = serde_json::to_value(task("good-a").admitted()).unwrap();
    encoded["input"] = serde_json::from_str(r#"{"a":{"b":3,"y":true},"z":[1,null]}"#).unwrap();
    encoded["executeInput"] =
        serde_json::from_str(r#"{"options":{"a":1,"z":2},"target":"staging"}"#).unwrap();
    let good_a: WorkflowTaskRequest = serde_json::from_value(encoded).unwrap();
    let observed = dispatch(
        "workflow-admission-siblings",
        pending(
            vec![good_a, changed, task("good-b").admitted()],
            Some("bad"),
        ),
        false,
    )
    .await;
    assert_eq!(observed.started.len(), 2);
    let mut calls: Vec<_> = observed
        .started
        .iter()
        .map(|run| run.input["callId"].as_str().unwrap())
        .collect();
    calls.sort_unstable();
    assert_eq!(calls, ["good-a", "good-b"]);
    for run in &observed.started {
        assert_eq!(run.input["workflowId"], json!("workflow//captured/deploy"));
        assert_eq!(run.input["executeInput"]["target"], json!("staging"));
    }
    assert_eq!(observed.results.len(), 1);
    let RuntimeActionResult::ToolResult(result) = &observed.results[0] else {
        panic!("not a refusal")
    };
    assert_eq!(result.call_id, "bad");
    assert_eq!(result.output["tool"]["result"], json!("not_run"));
    let blocking =
        adam_tasks::get_blocking_workflow_tool_runs(observed.state.session_state(), None).unwrap();
    assert_eq!(blocking.len(), 2);
    assert!(blocking.iter().all(|run| run.call_id != "bad"));
    assert_eq!(
        adam_tasks::get_background_workflow_tool_runs(observed.state.session_state())
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn workflow_admission_direct_starter_refuses_unadmitted_request() {
    let observed = dispatch(
        "workflow-admission-direct",
        pending(vec![task("unadmitted")], Some("unadmitted")),
        true,
    )
    .await;
    assert!(observed.started.is_empty());
    assert_eq!(observed.results.len(), 1);
    assert!(
        adam_tasks::get_blocking_workflow_tool_runs(observed.state.session_state(), None)
            .unwrap()
            .is_empty()
    );
}
