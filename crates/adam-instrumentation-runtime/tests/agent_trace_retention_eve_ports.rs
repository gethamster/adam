//! 1:1 ports of eve's `tracing/agent-trace-retention.test.ts`. The fourth case ("unpins
//! completed activation traces only after the writer flushes") drives `AgentTraceSpanProcessor`
//! and lives in `adam-tracing`'s `agent_trace_span_processor_eve_ports.rs`.

use adam_context::container::{ContextContainer, scoped, share};
use adam_context::{SharedContext, serialize_context};
use adam_instrumentation::lifecycle::InstrumentationActionKind;
use adam_instrumentation_runtime::agent_trace_context_store::{
    ContextAgentTraceStateStore, prune_agent_trace_state,
};
use adam_protocol::message::RuntimeTraceContext;
use adam_protocol::{JsonObject, JsonValue};
use adam_tasks::task_id::{DeriveTaskIdInput, derive_task_id};
use adam_tracing::agent_trace_context_codec::AGENT_TRACE_CONTEXT_KEY;
use adam_tracing::agent_trace_state::{AgentActionTraceState, AgentTraceStateStore};
use serde_json::json;

fn anchor() -> AgentActionTraceState {
    AgentActionTraceState {
        attempt_index: 0,
        call_id: "call".into(),
        channel_audience: None,
        input_attribute: None,
        is_workflow_tool: None,
        kind: InstrumentationActionKind::ToolCall,
        name: "workflow".into(),
        parent: RuntimeTraceContext {
            is_remote: None,
            span_id: "1".repeat(16),
            trace_flags: 1,
            trace_id: "2".repeat(32),
        },
        root_session_id: "session".into(),
        session_id: "session".into(),
        span_id: "3".repeat(16),
        start_time_ms: 1.0,
        step_index: 0,
        turn_id: "turn".into(),
        workflow_name: None,
    }
}

async fn context_with(anchors: Vec<(String, AgentActionTraceState)>) -> SharedContext {
    let context = share(ContextContainer::new());
    scoped(context.clone(), async {
        let store = ContextAgentTraceStateStore::new();
        for (key, anchor) in anchors {
            store.set_action_anchor(&key, anchor).await;
        }
    })
    .await;
    context
}

fn anchors(context: &SharedContext) -> JsonValue {
    serialize_context(&context.lock()).expect("serializes")[AGENT_TRACE_CONTEXT_KEY]["actionAnchors"]
        .clone()
}

fn state(value: JsonValue) -> JsonObject {
    value.as_object().cloned().expect("object")
}

#[tokio::test]
async fn does_not_turn_a_task_index_compatibility_problem_into_an_execution_failure() {
    let context = context_with(vec![("key".into(), anchor())]).await;
    let before = serialize_context(&context.lock()).expect("serializes");
    prune_agent_trace_state(
        &mut context.lock(),
        "session",
        Some(&state(
            json!({ "eve.workflowTool": { "version": 99, "runs": [] } }),
        )),
    );
    assert_eq!(
        serialize_context(&context.lock()).expect("serializes"),
        before
    );
}

#[tokio::test]
async fn does_not_accumulate_anchors_across_1000_completed_turns() {
    let context = share(ContextContainer::new());
    for index in 0..1000 {
        scoped(context.clone(), async {
            ContextAgentTraceStateStore::new()
                .set_action_anchor(
                    &format!("key-{index}"),
                    AgentActionTraceState {
                        call_id: format!("call-{index}"),
                        turn_id: format!("turn-{index}"),
                        ..anchor()
                    },
                )
                .await;
        })
        .await;
        prune_agent_trace_state(&mut context.lock(), "session", None);
    }
    assert_eq!(anchors(&context), json!({}));
}

#[tokio::test]
async fn keeps_background_anchors_until_their_recorded_task_finishes() {
    let context = context_with(vec![("key".into(), anchor())]).await;
    let task_id = derive_task_id(DeriveTaskIdInput {
        call_id: "call",
        parent_session_id: "session",
        parent_turn_id: "turn",
    });
    let task = json!({
        "callId": task_id,
        "toolName": "workflow",
        "lifetime": "session",
        "origin": { "turnId": "turn", "stepIndex": 0 },
        "address": { "runId": "task-run", "hookToken": "task-token" },
        "task": {
            "dispatchContext": { "auth": { "current": null, "initiator": null } },
            "taskId": task_id,
            "metadata": { "kind": "tool", "name": "workflow" },
        },
    });
    prune_agent_trace_state(
        &mut context.lock(),
        "session",
        Some(&state(
            json!({ "eve.workflowTool": { "version": 3, "runs": [task.clone()] } }),
        )),
    );
    assert_eq!(anchors(&context)["key"]["callId"], "call");

    let mut settled = task;
    settled["task"]["outcome"] =
        json!({ "status": "completed", "lastOutput": { "type": "result", "data": "done" } });
    prune_agent_trace_state(
        &mut context.lock(),
        "session",
        Some(&state(
            json!({ "eve.workflowTool": { "version": 3, "runs": [settled] } }),
        )),
    );
    assert_eq!(anchors(&context), json!({}));
}
