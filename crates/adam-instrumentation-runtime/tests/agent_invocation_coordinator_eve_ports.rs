//! 1:1 ports of eve's `tracing/agent-invocation-coordinator.test.ts`.

use adam_context::container::{ContextContainer, scoped, share};
use adam_context::keys::SESSION_TRACE_SEED_KEY;
use adam_context::{SharedContext, deserialize_context, serialize_context};
use adam_instrumentation::lifecycle::{InstrumentationActionKind, action_idempotency_key};
use adam_instrumentation_runtime::agent_invocation_coordinator::{
    AgentInvocationIdentity, PrepareAgentInvocationTraceInput, PreparedAgentInvocationTrace,
    prepare_agent_invocation_trace,
};
use adam_instrumentation_runtime::agent_invocation_terminal::settle_agent_invocation_trace;
use adam_instrumentation_runtime::agent_trace_context_store::ContextAgentTraceStateStore;
use adam_protocol::conversation::ConversationContext;
use adam_protocol::instrumentation::InstrumentationDecision;
use adam_protocol::message::RuntimeTraceContext;
use adam_protocol::session::SessionTraceContext;
use adam_protocol::{ChannelAudience, JsonObject};
use adam_tasks::task_id::{DeriveTaskIdInput, derive_task_id};
use adam_tracing::agent_span_id_generator::derive_agent_action_span_id;
use adam_tracing::agent_trace_state::{
    AgentActionTraceState, AgentInvocationKind, AgentInvocationTraceState, AgentTraceStateStore,
    AgentTurnTraceState,
};
use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};
use serde_json::json;

fn outer_key() -> String {
    action_idempotency_key("session-1", "turn-1", "workflow")
}

fn conversation() -> ConversationContext {
    serde_json::from_value(json!({
        "audience": "private",
        "channel": { "kind": "http" },
        "environment": "production",
        "mode": "conversation",
        "principalType": "anonymous",
    }))
    .expect("conversation")
}

fn session_state() -> JsonObject {
    json!({
        "eve.workflowTool": {
            "version": 3,
            "runs": [{
                "callId": "workflow",
                "toolName": "coordinate",
                "lifetime": "turn",
                "origin": { "turnId": "turn-1", "stepIndex": 0 },
                "address": { "runId": "workflow-run", "hookToken": "workflow-hook" },
            }],
        },
    })
    .as_object()
    .cloned()
    .expect("object")
}

fn parent(trace_flags: u32) -> RuntimeTraceContext {
    RuntimeTraceContext {
        is_remote: None,
        span_id: "2".repeat(16),
        trace_flags,
        trace_id: "1".repeat(32),
    }
}

fn outer_action() -> AgentActionTraceState {
    AgentActionTraceState {
        attempt_index: 0,
        call_id: "workflow".into(),
        channel_audience: Some(ChannelAudience::Private),
        input_attribute: None,
        is_workflow_tool: Some(true),
        kind: InstrumentationActionKind::ToolCall,
        name: "coordinate".into(),
        parent: parent(1),
        root_session_id: "session-1".into(),
        session_id: "session-1".into(),
        span_id: "3".repeat(16),
        start_time_ms: 1.0,
        step_index: 0,
        turn_id: "turn-1".into(),
        workflow_name: None,
    }
}

fn span_context(parent: &RuntimeTraceContext) -> SpanContext {
    SpanContext::new(
        TraceId::from_hex(&parent.trace_id).expect("trace id"),
        SpanId::from_hex(&parent.span_id).expect("span id"),
        TraceFlags::new(parent.trace_flags as u8),
        false,
        TraceState::default(),
    )
}

fn turn(parent: &RuntimeTraceContext) -> AgentTurnTraceState {
    AgentTurnTraceState {
        caller: None,
        channel_delivery: None,
        context: span_context(parent),
        current_principal: None,
        initiator_principal: None,
        parent_lineage: None,
        model_usage: None,
        root_session_id: "session-1".into(),
        sequence: 0,
        start_time_ms: 1.0,
        subagent_name: None,
        terminal: None,
    }
}

fn serialize(context: &SharedContext) -> JsonObject {
    serialize_context(&context.lock()).expect("context serializes")
}

async fn in_context<F: std::future::Future>(
    serialized: &JsonObject,
    f: impl FnOnce() -> F,
) -> F::Output {
    let restored = share(
        deserialize_context(serialized.clone())
            .await
            .expect("context deserializes"),
    );
    scoped(restored, f()).await
}

async fn context_with_action_anchor() -> JsonObject {
    let context = share(ContextContainer::new());
    scoped(context.clone(), async {
        ContextAgentTraceStateStore::new()
            .set_action_anchor(&outer_key(), outer_action())
            .await;
    })
    .await;
    serialize(&context)
}

async fn read_invocations(serialized: &JsonObject) -> Vec<AgentInvocationTraceState> {
    in_context(serialized, || async {
        ContextAgentTraceStateStore::new()
            .find_invocations(Some("session-1"), Some("turn-1"), Some("workflow"))
            .await
    })
    .await
}

async fn read_action_anchor(serialized: &JsonObject) -> Option<AgentActionTraceState> {
    in_context(serialized, || async {
        ContextAgentTraceStateStore::new()
            .find_action_anchor("session-1", "turn-1", "workflow")
            .await
    })
    .await
}

fn prepare_with(
    serialized: &JsonObject,
    call_id: &str,
    kind: AgentInvocationKind,
    owner_id: &str,
    task_id: Option<&str>,
    turn_id: &str,
) -> PreparedAgentInvocationTrace {
    let conversation = conversation();
    let session_state = session_state();
    prepare_agent_invocation_trace(PrepareAgentInvocationTraceInput {
        conversation: task_id.is_none().then_some(&conversation),
        invocation: AgentInvocationIdentity {
            call_id: call_id.into(),
            kind,
            name: "research".into(),
        },
        owner_id,
        serialized_context: serialized,
        session_id: "session-1",
        session_state: task_id.is_none().then_some(&session_state),
        start_time_ms: 2.0,
        task_id,
        turn_id,
    })
}

fn prepare(serialized: &JsonObject, call_id: &str) -> PreparedAgentInvocationTrace {
    prepare_with(
        serialized,
        call_id,
        AgentInvocationKind::SubagentCall,
        "workflow-run",
        None,
        "turn-1",
    )
}

fn subagent_result(value: serde_json::Value) -> adam_protocol::action_types::SubagentResult {
    serde_json::from_value(value).expect("subagent result")
}

#[tokio::test]
async fn keeps_parallel_invocation_identities_and_caller_contexts_independent() {
    let serialized = context_with_action_anchor().await;
    let first = prepare(&serialized, "workflow:first");
    let second = prepare(&first.serialized_context, "workflow:second");

    assert_eq!(
        first
            .dispatch
            .parent_trace_context
            .as_ref()
            .map(|c| c.span_id.clone()),
        Some(derive_agent_action_span_id(
            "session-1",
            "turn-1",
            "workflow:first"
        ))
    );
    assert_eq!(
        second
            .dispatch
            .parent_trace_context
            .as_ref()
            .map(|c| c.span_id.clone()),
        Some(derive_agent_action_span_id(
            "session-1",
            "turn-1",
            "workflow:second"
        ))
    );

    let invocations = read_invocations(&second.serialized_context).await;
    let calls: Vec<(&str, &str)> = invocations
        .iter()
        .map(|i| (i.call_id.as_str(), i.parent_action_call_id.as_str()))
        .collect();
    assert_eq!(
        calls,
        vec![
            ("workflow:first", "workflow"),
            ("workflow:second", "workflow")
        ]
    );
    let anchor = read_action_anchor(&second.serialized_context)
        .await
        .expect("anchor");
    assert_eq!(anchor.is_workflow_tool, Some(true));
    assert_eq!(anchor.workflow_name.as_deref(), Some("coordinate"));
}

#[tokio::test]
async fn replays_one_invocation_with_the_same_caller_coordinates() {
    let serialized = context_with_action_anchor().await;
    let first = prepare(&serialized, "workflow:first");
    let replay = prepare(&first.serialized_context, "workflow:first");

    assert_eq!(
        replay.dispatch.parent_trace_context,
        first.dispatch.parent_trace_context
    );
    assert_eq!(
        replay.dispatch.origin_audience,
        first.dispatch.origin_audience
    );
    assert_eq!(read_invocations(&replay.serialized_context).await.len(), 1);
    assert_eq!(
        prepare(&serialized, "workflow:first").serialized_context,
        first.serialized_context
    );
}

#[tokio::test]
async fn falls_back_to_the_turn_when_a_nested_caller_anchor_is_missing() {
    for trace_flags in [0, 1] {
        let parent = parent(trace_flags);
        let context = share(ContextContainer::new());
        scoped(context.clone(), async {
            ContextAgentTraceStateStore::new()
                .set_turn("session-1", "turn-1", turn(&parent))
                .await;
        })
        .await;
        let prepared = prepare(&serialize(&context), "workflow:nested");
        let dispatched = prepared
            .dispatch
            .parent_trace_context
            .expect("turn fallback");
        assert_eq!(dispatched.trace_id, parent.trace_id);
        assert_eq!(dispatched.span_id, parent.span_id);
        assert_eq!(dispatched.trace_flags, parent.trace_flags);
        assert!(
            read_invocations(&prepared.serialized_context)
                .await
                .is_empty()
        );
    }
}

#[tokio::test]
async fn caps_kind_context_with_or_without_a_recorded_caller() {
    for (kind, recorded) in [
        (AgentInvocationKind::SubagentCall, true),
        (AgentInvocationKind::SubagentCall, false),
        (AgentInvocationKind::RemoteAgentCall, true),
        (AgentInvocationKind::RemoteAgentCall, false),
    ] {
        let action = outer_action();
        let mut container = ContextContainer::new();
        container.set(
            &SESSION_TRACE_SEED_KEY,
            serde_json::from_value::<SessionTraceContext>(json!({
                "spanId": action.parent.span_id,
                "traceFlags": action.parent.trace_flags,
                "traceId": action.parent.trace_id,
                "decision": { "action": "record", "recordInputs": true, "recordOutputs": true },
                "forwardedTracePolicy": {
                    "originAudience": "public",
                    "ceiling": { "recordInputs": true, "recordOutputs": true },
                },
            }))
            .expect("seed"),
        );
        let context = share(container);
        scoped(context.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            store
                .set_turn("session-1", "turn-1", turn(&action.parent))
                .await;
            if recorded {
                store.set_action(&outer_key(), action.clone()).await;
                store.set_action_anchor(&outer_key(), action.clone()).await;
            }
        })
        .await;

        let prepared = prepare_with(
            &serialize(&context),
            "workflow",
            kind,
            "workflow-run",
            None,
            "turn-1",
        );
        let dispatched = prepared
            .dispatch
            .parent_trace_context
            .clone()
            .expect("capped parent");
        assert_eq!(dispatched.trace_id, action.parent.trace_id);
        assert_eq!(
            dispatched.span_id,
            if recorded {
                action.span_id.clone()
            } else {
                action.parent.span_id.clone()
            },
            "{kind:?} recorded={recorded}"
        );
        assert_eq!(
            dispatched.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: false,
                record_outputs: false,
            }),
            "{kind:?} recorded={recorded}"
        );
        assert_eq!(prepared.dispatch.origin_audience, ChannelAudience::Public);

        let (action_kind, anchor, invocations) =
            in_context(&prepared.serialized_context, || async {
                let store = ContextAgentTraceStateStore::new();
                (
                    store.get_action(&outer_key()).await.map(|a| a.kind),
                    store
                        .find_action_anchor("session-1", "turn-1", "workflow")
                        .await,
                    store.find_invocations(Some("session-1"), None, None).await,
                )
            })
            .await;
        let expected_kind = match kind {
            AgentInvocationKind::SubagentCall => InstrumentationActionKind::SubagentCall,
            AgentInvocationKind::RemoteAgentCall => InstrumentationActionKind::RemoteAgentCall,
        };
        assert_eq!(action_kind, recorded.then_some(expected_kind));
        assert_eq!(
            anchor.as_ref().map(|a| a.kind),
            recorded.then_some(expected_kind)
        );
        assert_eq!(anchor.as_ref().and_then(|a| a.is_workflow_tool), None);
        assert_eq!(anchor.as_ref().and_then(|a| a.workflow_name.clone()), None);
        assert!(invocations.is_empty());
    }
}

#[tokio::test]
async fn uses_the_persisted_action_anchor_after_the_live_action_is_gone() {
    let context = share(ContextContainer::new());
    scoped(context.clone(), async {
        let store = ContextAgentTraceStateStore::new();
        store.set_action(&outer_key(), outer_action()).await;
        store.set_action_anchor(&outer_key(), outer_action()).await;
        store.delete_action(&outer_key()).await;
    })
    .await;
    let task_id = derive_task_id(DeriveTaskIdInput {
        call_id: "workflow",
        parent_session_id: "session-1",
        parent_turn_id: "turn-1",
    });

    let prepared = prepare_with(
        &serialize(&context),
        "workflow:background",
        AgentInvocationKind::SubagentCall,
        "background-task",
        Some(&task_id),
        "later-turn",
    );

    assert_eq!(
        prepared
            .dispatch
            .parent_trace_context
            .as_ref()
            .map(|c| c.span_id.clone()),
        Some(derive_agent_action_span_id(
            "session-1",
            "turn-1",
            "workflow:background"
        ))
    );
    let invocations = read_invocations(&prepared.serialized_context).await;
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].call_id, "workflow:background");
    assert_eq!(invocations[0].parent_action_call_id, "workflow");

    let failed = prepared.fail(
        &subagent_result(json!({
            "callId": "workflow:background",
            "isError": true,
            "kind": "subagent-result",
            "origin": "dispatch",
            "output": "unreachable",
            "subagentName": "research",
        })),
        3.0,
    );
    let invocations = read_invocations(&failed).await;
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].turn_id, "turn-1");
    assert_eq!(
        invocations[0].terminal.as_ref().map(|t| t.outcome),
        Some(adam_instrumentation::lifecycle::InstrumentationActionOutcome::Failed)
    );
}

#[tokio::test]
async fn does_not_infer_an_outer_call_from_caller_chosen_invocation_ids() {
    let prepared = prepare_with(
        &context_with_action_anchor().await,
        "workflow:unowned",
        AgentInvocationKind::SubagentCall,
        "other-run",
        None,
        "turn-1",
    );
    assert!(prepared.dispatch.parent_trace_context.is_none());
    assert!(
        read_invocations(&prepared.serialized_context)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn records_settlement_on_the_matching_invocation_only() {
    let first = prepare(&context_with_action_anchor().await, "workflow:first");
    let second = prepare(&first.serialized_context, "workflow:second");
    let result = serde_json::from_value(json!({
        "callId": "workflow:first",
        "kind": "subagent-result",
        "origin": "child",
        "outcome": {
            "kind": "parked",
            "result": { "kind": "succeeded", "output": "done" },
            "usageDelta": {
                "cacheReadTokens": 1,
                "cacheWriteTokens": 2,
                "inputTokens": 3,
                "outputTokens": 4,
            },
        },
        "output": "done",
        "subagentName": "research",
    }))
    .expect("child result");
    let serialized =
        settle_agent_invocation_trace(3.0, &result, &second.serialized_context, "session-1");

    let invocations = read_invocations(&serialized).await;
    let settled = invocations
        .iter()
        .find(|i| i.call_id == "workflow:first")
        .and_then(|i| i.terminal.clone())
        .expect("first settled");
    assert_eq!(settled.accepted_at_ms, Some(3.0));
    assert_eq!(
        settled.outcome,
        adam_instrumentation::lifecycle::InstrumentationActionOutcome::Completed
    );
    let usage = settled.usage.expect("usage");
    assert_eq!(usage.input_tokens, Some(3));
    assert_eq!(usage.output_tokens, Some(4));
    assert!(
        invocations
            .iter()
            .find(|i| i.call_id == "workflow:second")
            .and_then(|i| i.terminal.clone())
            .is_none()
    );
}
