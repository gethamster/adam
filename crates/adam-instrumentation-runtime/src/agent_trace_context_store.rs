//! The durable [`AgentTraceStateStore`] backed by the session's serialized workflow context
//! (`tracing/agent-trace-context-store.ts`).
//!
//! `adam-tracing` ships the trait and an in-memory implementation; the durable one lives here
//! because it needs `adam-context`'s codec registry, the workflow-tool-run registry on session
//! state, and the task-id derivation.

use adam_context::key::{ContextKeyCodec, ContextReader};
use adam_context::keys::SessionTraceSeed;
use adam_context::{
    ContextContainer, ContextReaderExt, context_key, current_context, load_context,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::types::SessionStateMap;
use adam_instrumentation::lifecycle::action_idempotency_key;
use adam_protocol::instrumentation::{
    InstrumentationDecision, decision_to_trace_content_ceiling, resolve_forwarded_trace_seed,
};
use adam_protocol::session::SessionTraceContext;
use adam_protocol::{JsonObject, JsonValue};
use adam_tasks::task_id::{DeriveTaskIdInput, derive_task_id};
use adam_tasks::workflow_tool_runs::{
    get_background_workflow_tool_runs, get_blocking_workflow_tool_runs,
};
use adam_tracing::agent_trace_context_codec::{
    AGENT_TRACE_CONTEXT_KEY, AgentTraceContextState, deserialize_agent_trace_context_state,
    serialize_agent_trace_context_state,
};
use adam_tracing::agent_trace_state::{
    AgentActionTraceState, AgentInvocationKind, AgentInvocationTraceState, AgentSessionTraceState,
    AgentTraceStateStore, AgentTurnTraceState,
};
use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};

mod capture;

struct AgentTraceContextCodec;

impl ContextKeyCodec<AgentTraceContextState> for AgentTraceContextCodec {
    fn serialize(&self, value: &AgentTraceContextState) -> Result<JsonValue, BoxError> {
        Ok(serialize_agent_trace_context_state(value))
    }
    fn deserialize<'a>(
        &'a self,
        data: JsonValue,
        _ctx: &'a dyn ContextReader,
    ) -> BoxFuture<'a, Result<AgentTraceContextState, BoxError>> {
        Box::pin(async move { Ok(deserialize_agent_trace_context_state(&data)) })
    }
}

static AGENT_TRACE_CONTEXT_CODEC: AgentTraceContextCodec = AgentTraceContextCodec;

context_key!(
    codec
    /// Durable agent trace state, serialized under `eve.harness.agentTrace`.
    pub static AGENT_TRACE_CONTEXT_STATE_KEY: AgentTraceContextState = AGENT_TRACE_CONTEXT_KEY,
    &AGENT_TRACE_CONTEXT_CODEC
);

fn turn_key(session_id: &str, turn_id: &str) -> String {
    format!("{session_id}\0{turn_id}")
}

/// Reconciles trace ownership against the live workflow-tool-run registry, dropping anchors and
/// invocations no open call or task still needs (`pruneAgentTraceState`).
///
/// Run after task-provider commits, so a returned background receipt keeps its anchor.
pub fn prune_agent_trace_state(
    context: &mut ContextContainer,
    session_id: &str,
    session_state: Option<&SessionStateMap>,
) {
    if let Err(error) = prune_trace_ownership(context, session_id, session_state) {
        tracing::warn!(%error, "could not reconcile trace ownership; preserving trace state");
    }
}

fn prune_trace_ownership(
    context: &mut ContextContainer,
    session_id: &str,
    session_state: Option<&SessionStateMap>,
) -> Result<(), BoxError> {
    let Some(state) = context.get(&AGENT_TRACE_CONTEXT_STATE_KEY).cloned() else {
        return Ok(());
    };
    let calls: Vec<String> = get_blocking_workflow_tool_runs(session_state, None)?
        .into_iter()
        .map(|run| run.call_id)
        .collect();
    let tasks: Vec<String> = get_background_workflow_tool_runs(session_state)?
        .into_iter()
        .filter(|run| run.task.outcome.is_none())
        .map(|run| run.task.task_id)
        .collect();
    let mut next = state.clone();
    next.action_anchors.retain(|key, action| {
        action.session_id != session_id
            || state.actions.contains_key(key)
            || calls.iter().any(|call_id| call_id == &action.call_id)
            || tasks.contains(&derive_task_id(DeriveTaskIdInput {
                call_id: &action.call_id,
                parent_session_id: session_id,
                parent_turn_id: &action.turn_id,
            }))
    });
    let retained_calls: Vec<String> = next
        .action_anchors
        .values()
        .filter(|action| action.session_id == session_id)
        .map(|action| action.call_id.clone())
        .collect();
    next.invocations.retain(|_, invocation| {
        invocation.session_id != session_id
            || invocation.terminal.is_some()
            || retained_calls.contains(&invocation.parent_action_call_id)
    });
    context.set(&AGENT_TRACE_CONTEXT_STATE_KEY, next);
    Ok(())
}

/// Reads the decision already bound to a session in the current worker context.
pub fn read_current_session_trace_decision(session_id: &str) -> Option<InstrumentationDecision> {
    let ctx = current_context()?;
    let guard = ctx.lock();
    read_session_trace_decision(&guard, session_id)
}

pub fn read_session_trace_decision(
    context: &ContextContainer,
    session_id: &str,
) -> Option<InstrumentationDecision> {
    context
        .get(&AGENT_TRACE_CONTEXT_STATE_KEY)?
        .sessions
        .get(session_id)?
        .decision
}

/// Keeps only framework trace state from an interrupted step's context changes
/// (`preserveSerializedAgentTraceState`).
pub fn preserve_serialized_agent_trace_state(
    original: &JsonObject,
    interrupted: &JsonObject,
) -> JsonObject {
    let Some(trace_state) = interrupted.get(AGENT_TRACE_CONTEXT_KEY) else {
        return original.clone();
    };
    let mut next = original.clone();
    next.insert(AGENT_TRACE_CONTEXT_KEY.to_string(), trace_state.clone());
    next
}

/// Reads the active turn context straight out of a serialized workflow context.
pub fn read_turn_trace_context(
    serialized_context: &JsonObject,
    session_id: &str,
    turn_id: &str,
) -> Option<SessionTraceContext> {
    let raw = serialized_context.get(AGENT_TRACE_CONTEXT_KEY)?;
    let state = deserialize_agent_trace_context_state(raw);
    let turn = state.turns.get(&turn_key(session_id, turn_id))?;
    Some(with_trace_decision(
        serialized_context,
        &turn.context,
        state.sessions.get(session_id).and_then(|s| s.decision),
    ))
}

/// Reads the durable action span that should parent a dispatched child agent.
pub fn read_action_trace_context(
    serialized_context: &JsonObject,
    session_id: &str,
    turn_id: &str,
    call_id: &str,
) -> Option<SessionTraceContext> {
    let raw = serialized_context.get(AGENT_TRACE_CONTEXT_KEY)?;
    let state = deserialize_agent_trace_context_state(raw);
    let key = action_idempotency_key(session_id, turn_id, call_id);
    let (span_id, parent_trace_id, parent_trace_flags, owner_session_id) =
        if let Some(invocation) = state.invocations.get(&key) {
            (
                invocation.span_id.clone(),
                invocation.parent.trace_id.clone(),
                invocation.parent.trace_flags,
                invocation.session_id.clone(),
            )
        } else {
            let action = state
                .actions
                .get(&key)
                .or_else(|| state.action_anchors.get(&key))?;
            (
                action.span_id.clone(),
                action.parent.trace_id.clone(),
                action.parent.trace_flags,
                action.session_id.clone(),
            )
        };
    let context = SpanContext::new(
        TraceId::from_hex(&parent_trace_id).unwrap_or(TraceId::INVALID),
        SpanId::from_hex(&span_id).unwrap_or(SpanId::INVALID),
        TraceFlags::new(parent_trace_flags as u8),
        false,
        TraceState::default(),
    );
    Some(with_trace_decision(
        serialized_context,
        &context,
        state
            .sessions
            .get(&owner_session_id)
            .and_then(|s| s.decision),
    ))
}

/// Task IDs already bind the originating call and turn, including after that turn ends.
pub fn read_task_action_trace(
    serialized_context: &JsonObject,
    session_id: &str,
    task_id: &str,
) -> Option<AgentActionTraceState> {
    let raw = serialized_context.get(AGENT_TRACE_CONTEXT_KEY)?;
    let state = deserialize_agent_trace_context_state(raw);
    state
        .action_anchors
        .values()
        .find(|action| {
            action.session_id == session_id
                && derive_task_id(DeriveTaskIdInput {
                    call_id: &action.call_id,
                    parent_session_id: session_id,
                    parent_turn_id: &action.turn_id,
                }) == task_id
        })
        .cloned()
}

/// `recordNestedAgentInvocation`'s input.
pub struct RecordNestedAgentInvocationInput<'a> {
    pub call_id: &'a str,
    pub kind: AgentInvocationKind,
    pub name: &'a str,
    pub outer_call_id: &'a str,
    pub record_outputs: bool,
    pub serialized_context: &'a JsonObject,
    pub session_id: &'a str,
    pub span_id: &'a str,
    pub start_time_ms: f64,
    pub turn_id: &'a str,
}

pub fn record_nested_agent_invocation(input: RecordNestedAgentInvocationInput<'_>) -> JsonObject {
    let Some(raw) = input.serialized_context.get(AGENT_TRACE_CONTEXT_KEY) else {
        return input.serialized_context.clone();
    };
    let mut state = deserialize_agent_trace_context_state(raw);
    let outer_key = action_idempotency_key(input.session_id, input.turn_id, input.outer_call_id);
    let Some(outer) = state
        .actions
        .get(&outer_key)
        .or_else(|| state.action_anchors.get(&outer_key))
        .cloned()
    else {
        return input.serialized_context.clone();
    };
    let key = action_idempotency_key(input.session_id, input.turn_id, input.call_id);
    // A workflow tool that turned out to be an agent dispatch keeps its own name as the workflow
    // name so the invocation span can take the agent name.
    let promote = |action: &mut AgentActionTraceState| {
        if action.is_workflow_tool == Some(true)
            && action.kind == adam_instrumentation::lifecycle::InstrumentationActionKind::ToolCall
        {
            action.workflow_name = Some(action.name.clone());
        }
    };
    if let Some(action) = state.actions.get_mut(&outer_key) {
        promote(action);
    }
    if let Some(anchor) = state.action_anchors.get_mut(&outer_key) {
        promote(anchor);
    }
    if let indexmap::map::Entry::Vacant(entry) = state.invocations.entry(key) {
        entry.insert(AgentInvocationTraceState {
            attempt_index: outer.attempt_index,
            call_id: input.call_id.to_string(),
            channel_audience: outer.channel_audience,
            kind: input.kind,
            name: input.name.to_string(),
            parent: adam_instrumentation::lifecycle::InstrumentationTraceContext {
                is_remote: None,
                span_id: outer.span_id.clone(),
                trace_flags: outer.parent.trace_flags,
                trace_id: outer.parent.trace_id.clone(),
            },
            parent_action_call_id: input.outer_call_id.to_string(),
            record_outputs: Some(input.record_outputs),
            root_session_id: outer.root_session_id.clone(),
            session_id: outer.session_id.clone(),
            span_id: input.span_id.to_string(),
            start_time_ms: input.start_time_ms,
            step_index: outer.step_index,
            terminal: None,
            turn_id: outer.turn_id.clone(),
        });
    }
    write_state(input.serialized_context, &state)
}

/// `recordActionInvocationKind`: an action that turned out to *be* the agent invocation keeps its
/// own span and just adopts the invocation kind.
pub fn record_action_invocation_kind(
    serialized_context: &JsonObject,
    session_id: &str,
    turn_id: &str,
    call_id: &str,
    kind: AgentInvocationKind,
) -> JsonObject {
    let Some(raw) = serialized_context.get(AGENT_TRACE_CONTEXT_KEY) else {
        return serialized_context.clone();
    };
    let mut state = deserialize_agent_trace_context_state(raw);
    let action_kind = match kind {
        AgentInvocationKind::RemoteAgentCall => {
            adam_instrumentation::lifecycle::InstrumentationActionKind::RemoteAgentCall
        }
        AgentInvocationKind::SubagentCall => {
            adam_instrumentation::lifecycle::InstrumentationActionKind::SubagentCall
        }
    };
    let update = |action: &mut AgentActionTraceState| {
        if action.session_id == session_id && action.turn_id == turn_id && action.call_id == call_id
        {
            action.is_workflow_tool = None;
            action.kind = action_kind;
            action.workflow_name = None;
        }
    };
    for action in state.actions.values_mut() {
        update(action);
    }
    for anchor in state.action_anchors.values_mut() {
        update(anchor);
    }
    write_state(serialized_context, &state)
}

fn write_state(serialized_context: &JsonObject, state: &AgentTraceContextState) -> JsonObject {
    let mut next = serialized_context.clone();
    next.insert(
        AGENT_TRACE_CONTEXT_KEY.to_string(),
        serialize_agent_trace_context_state(state),
    );
    next
}

/// Couples the stored decision, the session trace seed and the forwarded assertion so neither can
/// widen the other (`withTraceDecision`).
fn with_trace_decision(
    serialized_context: &JsonObject,
    context: &SpanContext,
    stored_decision: Option<InstrumentationDecision>,
) -> SessionTraceContext {
    let seed: Option<SessionTraceSeed> = serialized_context
        .get(adam_context::keys::SESSION_TRACE_SEED_KEY.name())
        .and_then(|value| serde_json::from_value(value.clone()).ok());
    let seed_state = adam_protocol::instrumentation::ForwardedTraceSeedState {
        decision: stored_decision
            .or_else(|| seed.as_ref().and_then(|seed| seed.decision))
            .map(|decision| serde_json::to_value(decision).expect("decision serializes")),
        forwarded_trace_policy: seed
            .as_ref()
            .and_then(|seed| seed.forwarded_trace_policy)
            .map(|policy| serde_json::to_value(policy).expect("assertion serializes")),
        trace_flags: context.trace_flags().to_u8() as u32,
    };
    let resolved = resolve_forwarded_trace_seed(Some(&seed_state), None)
        .expect("a present seed always resolves");
    let decision = resolved.decision;
    let ceiling = decision_to_trace_content_ceiling(
        decision
            .map(|d| serde_json::to_value(d).expect("decision serializes"))
            .as_ref(),
    );
    let forwarded_trace_policy = resolved.forwarded_trace_policy.map(|policy| match ceiling {
        None => policy,
        Some(ceiling) => adam_protocol::instrumentation::ForwardedTraceAssertion {
            ceiling,
            origin_audience: policy.origin_audience,
        },
    });
    SessionTraceContext {
        decision,
        forwarded_trace_policy,
        span_id: context.span_id().to_string(),
        trace_flags: resolved.trace_flags,
        trace_id: context.trace_id().to_string(),
    }
}

/// Durable trace state backed by adam's serialized workflow context
/// (`ContextAgentTraceStateStore`).
#[derive(Clone, Copy, Debug, Default)]
pub struct ContextAgentTraceStateStore;

impl ContextAgentTraceStateStore {
    pub fn new() -> Self {
        Self
    }
}

/// Reads the durable trace state, defaulting to empty outside an active context.
fn read_state() -> AgentTraceContextState {
    current_context()
        .map(|ctx| {
            let mut guard = ctx.lock();
            let mut state = guard
                .get(&AGENT_TRACE_CONTEXT_STATE_KEY)
                .cloned()
                .unwrap_or_default();
            if capture::narrow_accepted_capture(&guard, &mut state) {
                guard.set(&AGENT_TRACE_CONTEXT_STATE_KEY, state.clone());
            }
            state
        })
        .unwrap_or_default()
}

/// Reads, mutates and writes back the durable trace state. A no-op outside an active context --
/// this store is only ever driven from inside a turn step.
fn update_state(update: impl FnOnce(&mut AgentTraceContextState)) {
    let Ok(ctx) = load_context() else {
        return;
    };
    let mut guard = ctx.lock();
    let mut state = guard
        .get(&AGENT_TRACE_CONTEXT_STATE_KEY)
        .cloned()
        .unwrap_or_default();
    update(&mut state);
    capture::narrow_accepted_capture(&guard, &mut state);
    guard.set(&AGENT_TRACE_CONTEXT_STATE_KEY, state);
}

fn ready<'a, T: Send + 'a>(value: T) -> BoxFuture<'a, T> {
    Box::pin(async move { value })
}

impl AgentTraceStateStore for ContextAgentTraceStateStore {
    fn delete_action<'a>(&'a self, idempotency_key: &'a str) -> BoxFuture<'a, ()> {
        update_state(|state| {
            state.actions.remove(idempotency_key);
        });
        ready(())
    }

    fn delete_action_anchors<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        update_state(|state| {
            state
                .action_anchors
                .retain(|_, action| action.session_id != session_id);
        });
        ready(())
    }

    fn delete_actions<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()> {
        update_state(|state| {
            state.actions.retain(|_, action| {
                !(action.session_id == session_id && turn_id.is_none_or(|t| action.turn_id == t))
            });
        });
        ready(())
    }

    fn delete_invocation<'a>(&'a self, idempotency_key: &'a str) -> BoxFuture<'a, ()> {
        update_state(|state| {
            state.invocations.shift_remove(idempotency_key);
        });
        ready(())
    }

    fn delete_invocations<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()> {
        update_state(|state| {
            state.invocations.retain(|_, invocation| {
                !(invocation.session_id == session_id
                    && turn_id.is_none_or(|t| invocation.turn_id == t))
            });
        });
        ready(())
    }

    fn delete_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        update_state(|state| {
            state.sessions.remove(session_id);
        });
        ready(())
    }

    fn delete_turn<'a>(&'a self, session_id: &'a str, turn_id: &'a str) -> BoxFuture<'a, ()> {
        let key = turn_key(session_id, turn_id);
        update_state(|state| {
            state.turns.remove(&key);
        });
        ready(())
    }

    fn find_action<'a>(
        &'a self,
        session_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        let found = read_state()
            .actions
            .values()
            .find(|action| action.session_id == session_id && action.call_id == call_id)
            .cloned();
        ready(found)
    }

    fn find_action_anchor<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        let found = read_state()
            .action_anchors
            .values()
            .find(|action| {
                action.session_id == session_id
                    && action.turn_id == turn_id
                    && action.call_id == call_id
            })
            .cloned();
        ready(found)
    }

    fn find_invocations<'a>(
        &'a self,
        session_id: Option<&'a str>,
        turn_id: Option<&'a str>,
        parent_action_call_id: Option<&'a str>,
    ) -> BoxFuture<'a, Vec<AgentInvocationTraceState>> {
        let found: Vec<_> = read_state()
            .invocations
            .values()
            .filter(|invocation| {
                session_id.is_none_or(|s| invocation.session_id == s)
                    && turn_id.is_none_or(|t| invocation.turn_id == t)
                    && parent_action_call_id.is_none_or(|p| invocation.parent_action_call_id == p)
            })
            .cloned()
            .collect();
        ready(found)
    }

    fn get_action<'a>(
        &'a self,
        idempotency_key: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        ready(read_state().actions.get(idempotency_key).cloned())
    }

    fn get_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentSessionTraceState>> {
        ready(read_state().sessions.get(session_id).cloned())
    }

    fn get_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentTurnTraceState>> {
        ready(
            read_state()
                .turns
                .get(&turn_key(session_id, turn_id))
                .cloned(),
        )
    }

    fn set_action<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentActionTraceState,
    ) -> BoxFuture<'a, ()> {
        update_state(|stored| {
            stored.actions.insert(idempotency_key.to_string(), state);
        });
        ready(())
    }

    fn set_action_anchor<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentActionTraceState,
    ) -> BoxFuture<'a, ()> {
        update_state(|stored| {
            stored
                .action_anchors
                .insert(idempotency_key.to_string(), state);
        });
        ready(())
    }

    fn set_invocation<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentInvocationTraceState,
    ) -> BoxFuture<'a, ()> {
        update_state(|stored| {
            stored
                .invocations
                .insert(idempotency_key.to_string(), state);
        });
        ready(())
    }

    fn set_session<'a>(
        &'a self,
        session_id: &'a str,
        state: AgentSessionTraceState,
    ) -> BoxFuture<'a, ()> {
        update_state(|stored| {
            stored.sessions.insert(session_id.to_string(), state);
        });
        ready(())
    }

    fn set_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        state: AgentTurnTraceState,
    ) -> BoxFuture<'a, ()> {
        let key = turn_key(session_id, turn_id);
        update_state(|stored| {
            stored.turns.insert(key, state);
        });
        ready(())
    }

    fn update_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        update: Box<dyn FnOnce(AgentTurnTraceState) -> AgentTurnTraceState + Send + 'a>,
    ) -> BoxFuture<'a, ()> {
        let key = turn_key(session_id, turn_id);
        update_state(|stored| {
            if let Some(existing) = stored.turns.remove(&key) {
                stored.turns.insert(key.clone(), update(existing));
            }
        });
        ready(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::container::{scoped, share};

    fn span_context() -> SpanContext {
        SpanContext::empty_context()
    }

    #[tokio::test]
    async fn session_state_round_trips() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            let session = AgentSessionTraceState {
                channel_audience: None,
                agent_name: Some("hello".into()),
                channel_kind: None,
                channel_type: None,
                context: span_context(),
                decision: None,
                parent_lineage: None,
                root_session_id: "s1".into(),
                schedule_id: None,
                title: None,
            };
            store.set_session("s1", session).await;
            assert!(store.get_session("s1").await.is_some());
            store.delete_session("s1").await;
            assert!(store.get_session("s1").await.is_none());
        })
        .await;
    }

    #[tokio::test]
    async fn turn_state_is_keyed_by_session_and_turn() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            let turn = AgentTurnTraceState {
                caller: None,
                channel_delivery: None,
                context: span_context(),
                current_principal: None,
                initiator_principal: None,
                parent_lineage: None,
                model_usage: None,
                root_session_id: "s1".into(),
                sequence: 1,
                start_time_ms: 0.0,
                subagent_name: None,
                terminal: None,
            };
            store.set_turn("s1", "t1", turn).await;
            assert!(store.get_turn("s1", "t1").await.is_some());
            assert!(store.get_turn("s1", "t2").await.is_none());
            store.delete_turn("s1", "t1").await;
            assert!(store.get_turn("s1", "t1").await.is_none());
        })
        .await;
    }

    #[test]
    fn preserving_trace_state_keeps_only_the_framework_slot() {
        let mut original = JsonObject::new();
        original.insert("eve.sessionId".into(), JsonValue::String("s1".into()));
        let mut interrupted = JsonObject::new();
        interrupted.insert("eve.sessionId".into(), JsonValue::String("hijack".into()));
        interrupted.insert(
            AGENT_TRACE_CONTEXT_KEY.into(),
            serde_json::json!({"sessions": {}}),
        );
        let preserved = preserve_serialized_agent_trace_state(&original, &interrupted);
        assert_eq!(
            preserved.get("eve.sessionId").and_then(JsonValue::as_str),
            Some("s1")
        );
        assert!(preserved.contains_key(AGENT_TRACE_CONTEXT_KEY));
    }

    #[test]
    fn a_context_without_trace_state_reads_nothing() {
        let serialized = JsonObject::new();
        assert!(read_turn_trace_context(&serialized, "s1", "t1").is_none());
        assert!(read_action_trace_context(&serialized, "s1", "t1", "c1").is_none());
        assert!(read_task_action_trace(&serialized, "s1", "task_1").is_none());
    }

    // The rest of this module ports `tracing/agent-trace-context-store.test.ts` 1:1.

    use adam_context::keys::SESSION_TRACE_SEED_KEY;
    use adam_context::serialize::{deserialize_context, serialize_context};
    use adam_instrumentation::lifecycle::{
        InstrumentationActionKind, InstrumentationActionOutcome, InstrumentationPrincipalSummary,
        InstrumentationPrincipalType,
    };
    use adam_protocol::ChannelAudience;
    use adam_protocol::instrumentation::{ForwardedTraceAssertion, TraceContentCeiling};
    use adam_tracing::agent_trace_state::{
        AgentActionTraceTerminalState, AgentTurnChannelDeliveryTraceState, AgentTurnModelUsage,
        AgentTurnTraceTerminal, TurnSettledKind,
    };

    fn spanctx(trace_id: char, span_id: char) -> SpanContext {
        SpanContext::new(
            TraceId::from_hex(&trace_id.to_string().repeat(32)).unwrap(),
            SpanId::from_hex(&span_id.to_string().repeat(16)).unwrap(),
            TraceFlags::new(1),
            false,
            TraceState::default(),
        )
    }

    #[tokio::test]
    async fn restores_serializable_session_and_turn_context() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            store
                .set_session(
                    "session-1",
                    AgentSessionTraceState {
                        channel_audience: None,
                        agent_name: Some("weather".into()),
                        channel_kind: None,
                        channel_type: Some("http".into()),
                        context: spanctx('1', '2'),
                        decision: None,
                        parent_lineage: None,
                        root_session_id: "session-1".into(),
                        schedule_id: None,
                        title: None,
                    },
                )
                .await;
            store
                .set_turn(
                    "session-1",
                    "turn-1",
                    AgentTurnTraceState {
                        caller: Some(spanctx('4', '2')),
                        channel_delivery: Some(AgentTurnChannelDeliveryTraceState {
                            channel_kind: "channel:slack".into(),
                            channel_name: "slack".into(),
                            delivery_id: "delivery-1".into(),
                            input_attribute: Some("{\"message\":\"hello\"}".into()),
                            request_id: Some("request-1".into()),
                            request_trace_context: Some(spanctx('5', '6')),
                        }),
                        context: spanctx('1', '3'),
                        current_principal: Some(InstrumentationPrincipalSummary {
                            id: Some("user-123".into()),
                            kind: InstrumentationPrincipalType::User,
                        }),
                        initiator_principal: Some(InstrumentationPrincipalSummary {
                            id: None,
                            kind: InstrumentationPrincipalType::None,
                        }),
                        parent_lineage: None,
                        model_usage: Some(AgentTurnModelUsage {
                            input_tokens: Some(12),
                            output_tokens: Some(4),
                        }),
                        root_session_id: "session-1".into(),
                        sequence: 0,
                        start_time_ms: 1_700_000_000_000.0,
                        subagent_name: Some("researcher".into()),
                        terminal: Some(AgentTurnTraceTerminal::Failed {
                            error: serde_json::json!({"message": "failed"}),
                        }),
                    },
                )
                .await;
        })
        .await;

        let serialized = serialize_context(&ctx.lock()).expect("serializes");
        let restored = deserialize_context(serialized).await.expect("deserializes");
        let restored = share(restored);
        scoped(restored.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            let session = store.get_session("session-1").await.expect("session");
            assert_eq!(session.channel_type.as_deref(), Some("http"));
            assert_eq!(session.context, spanctx('1', '2'));

            let turn = store.get_turn("session-1", "turn-1").await.expect("turn");
            assert_eq!(turn.context, spanctx('1', '3'));
            let delivery = turn.channel_delivery.expect("channel delivery");
            assert_eq!(delivery.channel_kind, "channel:slack");
            assert_eq!(delivery.channel_name, "slack");
            assert_eq!(delivery.delivery_id, "delivery-1");
            assert_eq!(
                delivery.input_attribute.as_deref(),
                Some("{\"message\":\"hello\"}")
            );
            assert_eq!(delivery.request_id.as_deref(), Some("request-1"));
            assert_eq!(delivery.request_trace_context, Some(spanctx('5', '6')));
            assert_eq!(
                turn.current_principal,
                Some(InstrumentationPrincipalSummary {
                    id: Some("user-123".into()),
                    kind: InstrumentationPrincipalType::User,
                })
            );
            assert_eq!(
                turn.initiator_principal,
                Some(InstrumentationPrincipalSummary {
                    id: None,
                    kind: InstrumentationPrincipalType::None,
                })
            );
            assert_eq!(
                turn.model_usage,
                Some(AgentTurnModelUsage {
                    input_tokens: Some(12),
                    output_tokens: Some(4),
                })
            );
            assert_eq!(turn.caller, Some(spanctx('4', '2')));
            assert_eq!(turn.start_time_ms, 1_700_000_000_000.0);
            assert_eq!(turn.subagent_name.as_deref(), Some("researcher"));
            match turn.terminal {
                Some(AgentTurnTraceTerminal::Failed { error }) => {
                    assert_eq!(error["message"], serde_json::json!("failed"));
                }
                other => panic!("expected a failed terminal state, got {other:?}"),
            }
        })
        .await;
    }

    /// Ports "removes terminal state" (`tracing/agent-trace-context-store.test.ts`).
    #[tokio::test]
    async fn delete_turn_and_session_removes_state() {
        let ctx = share(ContextContainer::new());
        scoped(ctx, async {
            let store = ContextAgentTraceStateStore::new();
            store
                .set_session(
                    "session-1",
                    AgentSessionTraceState {
                        channel_audience: None,
                        agent_name: None,
                        channel_kind: None,
                        channel_type: None,
                        context: spanctx('1', '2'),
                        decision: None,
                        parent_lineage: None,
                        root_session_id: "session-1".into(),
                        schedule_id: None,
                        title: None,
                    },
                )
                .await;
            store
                .set_turn(
                    "session-1",
                    "turn-1",
                    AgentTurnTraceState {
                        caller: Some(spanctx('4', '2')),
                        channel_delivery: None,
                        context: spanctx('1', '3'),
                        current_principal: None,
                        initiator_principal: None,
                        parent_lineage: None,
                        model_usage: None,
                        root_session_id: "session-1".into(),
                        sequence: 0,
                        start_time_ms: 1_700_000_000_000.0,
                        subagent_name: None,
                        terminal: None,
                    },
                )
                .await;

            store.delete_turn("session-1", "turn-1").await;
            store.delete_session("session-1").await;

            assert!(store.get_turn("session-1", "turn-1").await.is_none());
            assert!(store.get_session("session-1").await.is_none());
        })
        .await;
    }

    #[tokio::test]
    async fn composes_atomic_turn_updates_without_recreating_deleted_turns() {
        let ctx = share(ContextContainer::new());
        scoped(ctx, async {
            let store = ContextAgentTraceStateStore::new();
            store
                .set_turn(
                    "session-1",
                    "turn-1",
                    AgentTurnTraceState {
                        caller: Some(spanctx('4', '2')),
                        channel_delivery: None,
                        context: spanctx('1', '3'),
                        current_principal: None,
                        initiator_principal: None,
                        parent_lineage: None,
                        model_usage: None,
                        root_session_id: "session-1".into(),
                        sequence: 0,
                        start_time_ms: 1_700_000_000_000.0,
                        subagent_name: None,
                        terminal: None,
                    },
                )
                .await;

            store
                .update_turn(
                    "session-1",
                    "turn-1",
                    Box::new(|mut turn| {
                        turn.model_usage = Some(AgentTurnModelUsage {
                            input_tokens: Some(12),
                            output_tokens: Some(4),
                        });
                        turn
                    }),
                )
                .await;
            store
                .update_turn(
                    "session-1",
                    "turn-1",
                    Box::new(|mut turn| {
                        turn.terminal = Some(AgentTurnTraceTerminal::Settled {
                            kind: TurnSettledKind::Completed,
                        });
                        turn
                    }),
                )
                .await;

            let turn = store.get_turn("session-1", "turn-1").await.expect("turn");
            assert_eq!(
                turn.model_usage,
                Some(AgentTurnModelUsage {
                    input_tokens: Some(12),
                    output_tokens: Some(4),
                })
            );
            assert!(matches!(
                turn.terminal,
                Some(AgentTurnTraceTerminal::Settled {
                    kind: TurnSettledKind::Completed
                })
            ));

            store.delete_turn("session-1", "turn-1").await;
            store
                .update_turn(
                    "session-1",
                    "turn-1",
                    Box::new(|mut turn| {
                        turn.model_usage = Some(AgentTurnModelUsage {
                            input_tokens: Some(99),
                            output_tokens: None,
                        });
                        turn
                    }),
                )
                .await;
            assert!(store.get_turn("session-1", "turn-1").await.is_none());
        })
        .await;
    }

    #[tokio::test]
    async fn preserves_only_trace_state_from_an_interrupted_context() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            ContextAgentTraceStateStore::new()
                .set_session(
                    "session-1",
                    AgentSessionTraceState {
                        channel_audience: None,
                        agent_name: None,
                        channel_kind: None,
                        channel_type: None,
                        context: spanctx('1', '2'),
                        decision: None,
                        parent_lineage: None,
                        root_session_id: "session-1".into(),
                        schedule_id: None,
                        title: None,
                    },
                )
                .await;
        })
        .await;

        let interrupted = serialize_context(&ctx.lock()).expect("serializes");
        let mut original = JsonObject::new();
        original.insert("authored".into(), JsonValue::String("original".into()));
        let preserved = preserve_serialized_agent_trace_state(&original, &interrupted);

        assert_eq!(
            preserved.get("authored").and_then(JsonValue::as_str),
            Some("original")
        );
        assert!(preserved.contains_key(AGENT_TRACE_CONTEXT_KEY));
    }

    #[tokio::test]
    async fn read_turn_trace_context_reads_one_active_turn_out_of_a_serialized_context() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            ctx.lock().set(
                &SESSION_TRACE_SEED_KEY,
                SessionTraceContext {
                    decision: Some(InstrumentationDecision::Record {
                        record_inputs: true,
                        record_outputs: true,
                    }),
                    forwarded_trace_policy: Some(ForwardedTraceAssertion {
                        ceiling: TraceContentCeiling {
                            record_inputs: true,
                            record_outputs: true,
                        },
                        origin_audience: ChannelAudience::Private,
                    }),
                    span_id: "2".repeat(16),
                    trace_flags: 1,
                    trace_id: "1".repeat(32),
                },
            );
            let store = ContextAgentTraceStateStore::new();
            store
                .set_session(
                    "session-1",
                    AgentSessionTraceState {
                        channel_audience: None,
                        agent_name: None,
                        channel_kind: None,
                        channel_type: None,
                        context: spanctx('1', '2'),
                        decision: Some(InstrumentationDecision::Record {
                            record_inputs: true,
                            record_outputs: false,
                        }),
                        parent_lineage: None,
                        root_session_id: "session-1".into(),
                        schedule_id: None,
                        title: None,
                    },
                )
                .await;
            store
                .set_turn(
                    "session-1",
                    "turn-1",
                    AgentTurnTraceState {
                        caller: None,
                        channel_delivery: None,
                        context: spanctx('3', '4'),
                        current_principal: None,
                        initiator_principal: None,
                        parent_lineage: None,
                        model_usage: None,
                        root_session_id: "session-1".into(),
                        sequence: 0,
                        start_time_ms: 1.0,
                        subagent_name: None,
                        terminal: None,
                    },
                )
                .await;
        })
        .await;
        let serialized = serialize_context(&ctx.lock()).expect("serializes");

        let read = read_turn_trace_context(&serialized, "session-1", "turn-1").expect("turn");
        assert_eq!(read.span_id, "4".repeat(16));
        assert_eq!(read.trace_id, "3".repeat(32));
        assert_eq!(
            read.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false,
            })
        );
        assert_eq!(
            read.forwarded_trace_policy,
            Some(ForwardedTraceAssertion {
                ceiling: TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: false,
                },
                origin_audience: ChannelAudience::Private,
            })
        );
        assert!(read_turn_trace_context(&serialized, "session-1", "turn-2").is_none());
        assert!(read_turn_trace_context(&JsonObject::new(), "session-1", "turn-1").is_none());
    }

    #[tokio::test]
    async fn read_turn_trace_context_preserves_a_stored_decision_without_a_trace_seed() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            store
                .set_session(
                    "session-1",
                    AgentSessionTraceState {
                        channel_audience: None,
                        agent_name: None,
                        channel_kind: None,
                        channel_type: None,
                        context: spanctx('1', '2'),
                        decision: Some(InstrumentationDecision::Record {
                            record_inputs: false,
                            record_outputs: true,
                        }),
                        parent_lineage: None,
                        root_session_id: "session-1".into(),
                        schedule_id: None,
                        title: None,
                    },
                )
                .await;
            store
                .set_turn(
                    "session-1",
                    "turn-1",
                    AgentTurnTraceState {
                        caller: None,
                        channel_delivery: None,
                        context: spanctx('3', '4'),
                        current_principal: None,
                        initiator_principal: None,
                        parent_lineage: None,
                        model_usage: None,
                        root_session_id: "session-1".into(),
                        sequence: 0,
                        start_time_ms: 1.0,
                        subagent_name: None,
                        terminal: None,
                    },
                )
                .await;
        })
        .await;
        let serialized = serialize_context(&ctx.lock()).expect("serializes");

        let read = read_turn_trace_context(&serialized, "session-1", "turn-1").expect("turn");
        assert_eq!(
            read.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: false,
                record_outputs: true,
            })
        );
        assert_eq!(read.forwarded_trace_policy, None);
    }

    #[tokio::test]
    async fn read_current_session_trace_decision_reads_the_decision_bound_in_the_worker_context() {
        let ctx = share(ContextContainer::new());
        let decision = InstrumentationDecision::Record {
            record_inputs: false,
            record_outputs: true,
        };
        scoped(ctx, async {
            ContextAgentTraceStateStore::new()
                .set_session(
                    "session-1",
                    AgentSessionTraceState {
                        channel_audience: None,
                        agent_name: None,
                        channel_kind: None,
                        channel_type: None,
                        context: spanctx('1', '2'),
                        decision: Some(decision),
                        parent_lineage: None,
                        root_session_id: "session-1".into(),
                        schedule_id: None,
                        title: None,
                    },
                )
                .await;
            assert_eq!(
                read_current_session_trace_decision("session-1"),
                Some(decision)
            );
        })
        .await;
    }

    #[tokio::test]
    async fn read_action_trace_context_reads_the_invoking_action_span() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            ctx.lock().set(
                &SESSION_TRACE_SEED_KEY,
                SessionTraceContext {
                    decision: Some(InstrumentationDecision::Record {
                        record_inputs: true,
                        record_outputs: false,
                    }),
                    forwarded_trace_policy: Some(ForwardedTraceAssertion {
                        ceiling: TraceContentCeiling {
                            record_inputs: true,
                            record_outputs: true,
                        },
                        origin_audience: ChannelAudience::Private,
                    }),
                    span_id: "2".repeat(16),
                    trace_flags: 1,
                    trace_id: "1".repeat(32),
                },
            );
            ContextAgentTraceStateStore::new()
                .set_action(
                    "action:session-1:turn-1:call-1",
                    AgentActionTraceState {
                        attempt_index: 0,
                        call_id: "call-1".into(),
                        channel_audience: None,
                        input_attribute: None,
                        is_workflow_tool: None,
                        kind: InstrumentationActionKind::SubagentCall,
                        name: "researcher".into(),
                        parent: adam_instrumentation::lifecycle::InstrumentationTraceContext {
                            is_remote: None,
                            trace_id: "1".repeat(32),
                            span_id: "2".repeat(16),
                            trace_flags: 1,
                        },
                        root_session_id: "session-1".into(),
                        session_id: "session-1".into(),
                        span_id: "3".repeat(16),
                        start_time_ms: 1_700_000_000_000.0,
                        step_index: 0,
                        turn_id: "turn-1".into(),
                        workflow_name: None,
                    },
                )
                .await;
        })
        .await;
        let serialized = serialize_context(&ctx.lock()).expect("serializes");

        let read = read_action_trace_context(&serialized, "session-1", "turn-1", "call-1")
            .expect("action");
        assert_eq!(read.span_id, "3".repeat(16));
        assert_eq!(read.trace_id, "1".repeat(32));
        assert_eq!(read.trace_flags, 1);
        assert_eq!(
            read.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false,
            })
        );
        assert_eq!(
            read.forwarded_trace_policy,
            Some(ForwardedTraceAssertion {
                ceiling: TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: false,
                },
                origin_audience: ChannelAudience::Private,
            })
        );
        assert!(read_action_trace_context(&serialized, "session-1", "turn-1", "missing").is_none());
    }

    #[tokio::test]
    async fn read_action_trace_context_propagates_the_stored_session_decision() {
        let ctx = share(ContextContainer::new());
        scoped(ctx.clone(), async {
            let store = ContextAgentTraceStateStore::new();
            store
                .set_session(
                    "session-1",
                    AgentSessionTraceState {
                        channel_audience: None,
                        agent_name: None,
                        channel_kind: None,
                        channel_type: None,
                        context: spanctx('1', '2'),
                        decision: Some(InstrumentationDecision::Record {
                            record_inputs: true,
                            record_outputs: false,
                        }),
                        parent_lineage: None,
                        root_session_id: "session-1".into(),
                        schedule_id: None,
                        title: None,
                    },
                )
                .await;
            store
                .set_action(
                    "action:session-1:turn-1:call-1",
                    AgentActionTraceState {
                        attempt_index: 0,
                        call_id: "call-1".into(),
                        channel_audience: None,
                        input_attribute: None,
                        is_workflow_tool: None,
                        kind: InstrumentationActionKind::SubagentCall,
                        name: "researcher".into(),
                        parent: adam_instrumentation::lifecycle::InstrumentationTraceContext {
                            is_remote: None,
                            trace_id: "1".repeat(32),
                            span_id: "2".repeat(16),
                            trace_flags: 1,
                        },
                        root_session_id: "session-1".into(),
                        session_id: "session-1".into(),
                        span_id: "3".repeat(16),
                        start_time_ms: 1_700_000_000_000.0,
                        step_index: 0,
                        turn_id: "turn-1".into(),
                        workflow_name: None,
                    },
                )
                .await;
        })
        .await;
        let serialized = serialize_context(&ctx.lock()).expect("serializes");

        let read = read_action_trace_context(&serialized, "session-1", "turn-1", "call-1")
            .expect("action");
        assert_eq!(
            read.decision,
            Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false,
            })
        );
    }

    /// Exercises the outcome-suppression variant of a terminal invocation state (used by the
    /// invocation coordinator when an invocation records no outputs). Not present verbatim in
    /// eve's suite but kept alongside it because it shares fixtures with the tests above.
    #[test]
    fn action_trace_terminal_state_carries_outcome() {
        let terminal = AgentActionTraceTerminalState {
            accepted_at_ms: Some(1.0),
            error: None,
            outcome: InstrumentationActionOutcome::Completed,
            usage: None,
        };
        assert_eq!(terminal.outcome, InstrumentationActionOutcome::Completed);
    }
}
