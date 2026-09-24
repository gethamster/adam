//! Port of `execution/settle-cancelled-turn-step.integration.test.ts`.
//!
//! eve's `bindSessionInstrumentationSpy` assertion (that `bindSessionInstrumentation` sees the
//! agent name) is adapted: adam has no mocking seam for that call, and the port instead exercises
//! the real emission path end to end (the handle-store and task-registry assertions below already
//! require it to run without error).

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_context::ContextContainer;
use adam_context::emission_state::HarnessEmissionState;
use adam_harness::coordination::{
    PendingCoordinationEventMetadata, set_pending_coordination_batch,
};
use adam_harness::emission_state::set_harness_emission_state;
use adam_harness::handles::operation_id::derive_agent_operation_id;
use adam_harness::handles::store::{
    AgentAddress, AgentHandle, AgentHandleStore, AgentIdentity, AgentOperation, derive_agent_id,
    get_agent_handle_store, write_handles,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, SessionAuth, TaskMetadata};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::settle_cancelled_turn_step::settle_cancelled_turn;
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, BlockingWorkflowToolRun, TaskAgentDispatchContext,
    WorkflowTaskPayload, WorkflowToolRun, WorkflowToolRunAddress, WorkflowToolRunOrigin,
    get_workflow_tool_runs, register_workflow_tool_run,
};
use adam_workflow::{MemoryStore, RunWritable};
use serde_json::json;

const PARENT_SESSION_ID: &str = "parent-session-cancel-handles";
const CONTINUATION_TOKEN: &str = "http:settle-cancel-handles";

async fn serialized_context() -> JsonObject {
    support::bundle::install_bundle().await;
    let bundle =
        get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
            .await
            .expect("the bundled agent resolves");
    let mut ctx = ContextContainer::new();
    ctx.set(&BUNDLE_KEY, bundle);
    ctx.set(
        &CHANNEL_KEY,
        adam_channel::adapter::ChannelAdapter::bare("http"),
    );
    adam_context::serialize_context(&ctx).expect("serializes")
}

fn writable() -> RunWritable {
    let store: adam_workflow::store::SharedStore = Arc::new(MemoryStore::default());
    RunWritable::new(store, "settle-cancel-handles".into(), None)
}

fn base_session() -> HarnessSession {
    let session = HarnessSession {
        session_id: PARENT_SESSION_ID.into(),
        continuation_token: CONTINUATION_TOKEN.into(),
        output_schema: Some(json!({ "type": "object" }).as_object().unwrap().clone()),
        ..Default::default()
    };
    set_harness_emission_state(
        &session,
        &HarnessEmissionState {
            assistant_output_started: None,
            sequence: 3,
            session_started: true,
            step_index: 1,
            turn_id: "turn-1".into(),
        },
    )
}

fn identity(name: &str, operation_id: &str, node_id: &str) -> AgentIdentity {
    AgentIdentity {
        id: derive_agent_id(name, operation_id),
        name: name.into(),
        node_id: node_id.into(),
    }
}

fn local_address(session_id: &str, continuation_token: &str) -> AgentAddress {
    AgentAddress::Local {
        session_id: session_id.into(),
        continuation_token: continuation_token.into(),
    }
}

/// eve: "parks abandoned running handles as cancelled and keeps parked ones".
#[tokio::test]
async fn parks_abandoned_running_handles_as_cancelled_and_keeps_parked_ones() {
    let running_operation_id = derive_agent_operation_id("call-1", PARENT_SESSION_ID, "turn-1");
    let running = AgentHandle::Running {
        identity: identity("research", &running_operation_id, "subagents/research"),
        operation: AgentOperation::Start {
            id: running_operation_id.clone(),
            call_id: "call-1".into(),
            parent_turn_id: "turn-1".into(),
        },
        address: local_address("child-session-running", "subagent:child-running"),
    };
    let parked_operation_id = derive_agent_operation_id("call-0", PARENT_SESSION_ID, "turn-0");
    let parked = AgentHandle::Parked {
        identity: identity("writer", &parked_operation_id, "subagents/writer"),
        address: local_address("child-session-parked", "subagent:child-parked"),
        last_status: "draft ready".into(),
    };

    let session = write_handles(&base_session(), vec![running.clone(), parked.clone()])
        .expect("handles write");
    let session_state = create_durable_session_state(&session);

    let result = settle_cancelled_turn(&serialized_context().await, &session_state, &writable())
        .await
        .expect("settlement completes");

    let session_state = result.transition.session_state.expect("session state");
    let store = get_agent_handle_store(session_state.session_state())
        .expect("handle store reads")
        .expect("handle store present");
    let AgentHandle::Running {
        identity, address, ..
    } = running
    else {
        unreachable!()
    };
    assert_eq!(
        store,
        AgentHandleStore {
            handles: vec![
                AgentHandle::Parked {
                    identity,
                    address,
                    last_status: "(cancelled)".into(),
                },
                parked,
            ],
            extra: JsonObject::new(),
        }
    );
    assert_eq!(
        session_state.session().output_schema,
        None,
        "the output schema is cleared alongside the cancelled turn"
    );
}

/// eve: "releases a cancelled workflow claim with a resumable cancelled status".
#[tokio::test]
async fn releases_a_cancelled_workflow_claim_with_a_resumable_cancelled_status() {
    let claimed = AgentHandle::Claimed {
        identity: identity("research", "workflow-operation", "subagents/research"),
        operation_id: "workflow-operation".into(),
        call_id: Some("workflow-call".into()),
        address: local_address("child-session-claimed", "subagent:child-claimed"),
        owner_id: "workflow-run".into(),
    };
    let session = write_handles(&base_session(), vec![claimed.clone()]).expect("handles write");
    let state = register_workflow_tool_run(
        session.state.as_ref(),
        WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
            call_id: "workflow-call".into(),
            tool_name: "Workflow".into(),
            origin: WorkflowToolRunOrigin {
                turn_id: "turn-1".into(),
                step_index: 0,
                extra: JsonObject::new(),
            },
            address: WorkflowToolRunAddress {
                run_id: "workflow-run".into(),
                hook_token: "workflow-hook".into(),
                extra: JsonObject::new(),
            },
            extra: JsonObject::new(),
        }),
    )
    .expect("workflow tool run registers");
    let session = session.with_state(state);
    let session_state = create_durable_session_state(&session);

    let result = settle_cancelled_turn(&serialized_context().await, &session_state, &writable())
        .await
        .expect("settlement completes");

    let session_state = result.transition.session_state.expect("session state");
    let store = get_agent_handle_store(session_state.session_state())
        .expect("handle store reads")
        .expect("handle store present");
    let AgentHandle::Claimed {
        identity, address, ..
    } = claimed
    else {
        unreachable!()
    };
    assert_eq!(
        store,
        AgentHandleStore {
            handles: vec![AgentHandle::Parked {
                identity,
                address,
                last_status: "(cancelled)".into(),
            }],
            extra: JsonObject::new(),
        }
    );
}

fn background_run(
    call_id: &str,
    task_id: &str,
    outcome: Option<serde_json::Value>,
) -> WorkflowToolRun {
    let mut task = WorkflowTaskPayload::new(
        task_id,
        TaskMetadata {
            kind: "tool".into(),
            name: "research".into(),
            extra: JsonObject::new(),
        },
        TaskAgentDispatchContext {
            auth: SessionAuth::default(),
            session_dynamic_subagent_selections: None,
            turn_dynamic_subagent_selections: None,
        },
    );
    task.outcome = outcome;
    WorkflowToolRun::Background(BackgroundWorkflowToolRun {
        call_id: call_id.into(),
        tool_name: "research".into(),
        origin: WorkflowToolRunOrigin {
            turn_id: "turn-1".into(),
            step_index: 0,
            extra: JsonObject::new(),
        },
        address: WorkflowToolRunAddress {
            run_id: format!("{call_id}-run"),
            hook_token: format!("{call_id}-hook"),
            extra: JsonObject::new(),
        },
        task,
        extra: JsonObject::new(),
    })
}

/// eve: "retains task payloads on turn cancellation (paused=%s)" (`false`, `true`).
#[tokio::test]
async fn retains_task_payloads_on_turn_cancellation() {
    for paused in [false, true] {
        let mut session = base_session();
        let state = register_workflow_tool_run(
            session.state.as_ref(),
            background_run("background-call", "background-task", None),
        )
        .expect("registers");
        session = session.with_state(state);
        let state = register_workflow_tool_run(
            session.state.as_ref(),
            background_run(
                "completed-call",
                "completed-task",
                Some(json!({
                    "status": "completed",
                    "lastOutput": { "type": "result", "data": "retained output" },
                })),
            ),
        )
        .expect("registers");
        session = session.with_state(state);
        let retained_tasks =
            get_workflow_tool_runs(session.state.as_ref()).expect("reads workflow tool runs");

        let state = register_workflow_tool_run(
            session.state.as_ref(),
            WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
                call_id: "waiting-call".into(),
                tool_name: "research".into(),
                origin: WorkflowToolRunOrigin {
                    turn_id: "turn-1".into(),
                    step_index: 0,
                    extra: JsonObject::new(),
                },
                address: WorkflowToolRunAddress {
                    run_id: "waiting-run".into(),
                    hook_token: "waiting-hook".into(),
                    extra: JsonObject::new(),
                },
                extra: JsonObject::new(),
            }),
        )
        .expect("registers");
        session = session.with_state(state);

        if paused {
            session = set_harness_emission_state(
                &session,
                &HarnessEmissionState {
                    assistant_output_started: None,
                    sequence: 4,
                    session_started: true,
                    step_index: 0,
                    turn_id: String::new(),
                },
            );
            session = set_pending_coordination_batch(
                Vec::new(),
                Vec::new(),
                PendingCoordinationEventMetadata {
                    sequence: 3,
                    step_index: 1,
                    turn_id: "turn-1".into(),
                },
                None,
                Vec::new(),
                &session,
            )
            .expect("sets pending coordination batch");
        }

        let session_state = create_durable_session_state(&session);
        let result =
            settle_cancelled_turn(&serialized_context().await, &session_state, &writable())
                .await
                .unwrap_or_else(|error| panic!("settlement completes (paused={paused}): {error}"));

        let session_state = result.transition.session_state.expect("session state");
        assert_eq!(
            get_workflow_tool_runs(session_state.session_state()).expect("reads tool runs"),
            retained_tasks,
            "paused={paused}"
        );
    }
}
