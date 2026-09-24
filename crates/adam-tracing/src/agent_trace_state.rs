//! Durable per-session/turn/action/invocation OTel span-context bookkeeping
//! (`tracing/agent-trace-state.ts`).
//!
//! [`AgentTraceStateStore`] is provider-owned serializable storage: a durable implementation
//! (backed by `adam-session`'s durable context) is out of this crate's reach (see the crate's
//! module docs on the `adam-runtime`/`adam-host`/`adam-session` dependency boundary), so this
//! module ports the trait and [`InMemoryAgentTraceStateStore`] verbatim and leaves the durable
//! implementation to whichever crate owns durable session storage.

use std::collections::HashMap;
use std::sync::Mutex;

use adam_definitions::BoxFuture;
use adam_instrumentation::lifecycle::{
    InstrumentationActionKind, InstrumentationActionOutcome, InstrumentationParentLineage,
    InstrumentationPrincipalSummary, InstrumentationTraceContext, InstrumentationUsage,
};
use adam_protocol::ChannelAudience;
use adam_protocol::instrumentation::InstrumentationDecision;
use opentelemetry::trace::SpanContext;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentSessionTraceState {
    pub channel_audience: Option<ChannelAudience>,
    pub agent_name: Option<String>,
    pub channel_kind: Option<String>,
    pub channel_type: Option<String>,
    pub context: SpanContext,
    pub decision: Option<InstrumentationDecision>,
    pub parent_lineage: Option<InstrumentationParentLineage>,
    pub root_session_id: String,
    pub schedule_id: Option<String>,
    pub title: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTurnChannelDeliveryTraceState {
    pub channel_kind: String,
    pub channel_name: String,
    pub delivery_id: String,
    pub input_attribute: Option<String>,
    pub request_id: Option<String>,
    pub request_trace_context: Option<SpanContext>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgentTurnModelUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AgentTurnTraceTerminal {
    Failed { error: serde_json::Value },
    Settled { kind: TurnSettledKind },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnSettledKind {
    Cancelled,
    Completed,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AgentTurnTraceState {
    pub caller: Option<SpanContext>,
    pub channel_delivery: Option<AgentTurnChannelDeliveryTraceState>,
    pub context: SpanContext,
    pub current_principal: Option<InstrumentationPrincipalSummary>,
    pub initiator_principal: Option<InstrumentationPrincipalSummary>,
    pub parent_lineage: Option<InstrumentationParentLineage>,
    pub model_usage: Option<AgentTurnModelUsage>,
    pub root_session_id: String,
    pub sequence: u64,
    pub start_time_ms: f64,
    pub subagent_name: Option<String>,
    pub terminal: Option<AgentTurnTraceTerminal>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AgentActionTraceState {
    pub attempt_index: u32,
    pub call_id: String,
    pub channel_audience: Option<ChannelAudience>,
    pub input_attribute: Option<String>,
    pub is_workflow_tool: Option<bool>,
    pub kind: InstrumentationActionKind,
    pub name: String,
    pub parent: InstrumentationTraceContext,
    pub root_session_id: String,
    pub session_id: String,
    pub span_id: String,
    pub start_time_ms: f64,
    pub step_index: u32,
    pub turn_id: String,
    pub workflow_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AgentActionTraceTerminalState {
    pub accepted_at_ms: Option<f64>,
    pub error: Option<serde_json::Value>,
    pub outcome: InstrumentationActionOutcome,
    pub usage: Option<InstrumentationUsage>,
}

/// `AgentActionTraceState` minus `input_attribute`/`is_workflow_tool`/`kind`/`workflow_name`,
/// plus invocation-specific fields (`AgentInvocationTraceState`).
#[derive(Clone, Debug, PartialEq)]
pub struct AgentInvocationTraceState {
    pub attempt_index: u32,
    pub call_id: String,
    pub channel_audience: Option<ChannelAudience>,
    pub kind: AgentInvocationKind,
    /// The invoked agent's name, for the caller-side span's `agent.action.name`/`gen_ai.agent.name`.
    pub name: String,
    pub parent: InstrumentationTraceContext,
    pub parent_action_call_id: String,
    pub record_outputs: Option<bool>,
    pub root_session_id: String,
    pub session_id: String,
    pub span_id: String,
    pub start_time_ms: f64,
    pub step_index: u32,
    pub terminal: Option<AgentActionTraceTerminalState>,
    pub turn_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentInvocationKind {
    RemoteAgentCall,
    SubagentCall,
}

fn turn_key(session_id: &str, turn_id: &str) -> String {
    format!("{session_id}:{turn_id}")
}

/// Provider-owned serializable storage for durable agent trace state (`AgentTraceStateStore`).
///
/// Every method returns a boxed future so a durable implementation (backed by a session store,
/// a database, ...) can do real I/O; [`InMemoryAgentTraceStateStore`] just resolves immediately.
pub trait AgentTraceStateStore: Send + Sync {
    fn delete_action<'a>(&'a self, idempotency_key: &'a str) -> BoxFuture<'a, ()>;
    fn delete_action_anchors<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()>;
    fn delete_actions<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()>;
    fn delete_invocation<'a>(&'a self, idempotency_key: &'a str) -> BoxFuture<'a, ()>;
    fn delete_invocations<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()>;
    fn delete_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()>;
    fn delete_turn<'a>(&'a self, session_id: &'a str, turn_id: &'a str) -> BoxFuture<'a, ()>;
    fn find_action<'a>(
        &'a self,
        session_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>>;
    fn find_action_anchor<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>>;
    fn find_invocations<'a>(
        &'a self,
        session_id: Option<&'a str>,
        turn_id: Option<&'a str>,
        parent_action_call_id: Option<&'a str>,
    ) -> BoxFuture<'a, Vec<AgentInvocationTraceState>>;
    fn get_action<'a>(
        &'a self,
        idempotency_key: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>>;
    fn get_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentSessionTraceState>>;
    fn get_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentTurnTraceState>>;
    fn set_action<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentActionTraceState,
    ) -> BoxFuture<'a, ()>;
    fn set_action_anchor<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentActionTraceState,
    ) -> BoxFuture<'a, ()>;
    fn set_invocation<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentInvocationTraceState,
    ) -> BoxFuture<'a, ()>;
    fn set_session<'a>(
        &'a self,
        session_id: &'a str,
        state: AgentSessionTraceState,
    ) -> BoxFuture<'a, ()>;
    fn set_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        state: AgentTurnTraceState,
    ) -> BoxFuture<'a, ()>;
    /// Atomically updates an existing turn and does nothing once that turn is deleted.
    fn update_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        update: Box<dyn FnOnce(AgentTurnTraceState) -> AgentTurnTraceState + Send + 'a>,
    ) -> BoxFuture<'a, ()>;
}

/// In-memory trace state used by tests and non-durable runtimes (`InMemoryAgentTraceStateStore`).
#[derive(Default)]
pub struct InMemoryAgentTraceStateStore {
    action_anchors: Mutex<HashMap<String, AgentActionTraceState>>,
    actions: Mutex<HashMap<String, AgentActionTraceState>>,
    invocations: Mutex<indexmap::IndexMap<String, AgentInvocationTraceState>>,
    sessions: Mutex<HashMap<String, AgentSessionTraceState>>,
    turns: Mutex<HashMap<String, AgentTurnTraceState>>,
}

impl InMemoryAgentTraceStateStore {
    pub fn new() -> Self {
        Self::default()
    }
}

fn ready<'a, T: Send + 'a>(value: T) -> BoxFuture<'a, T> {
    Box::pin(async move { value })
}

impl AgentTraceStateStore for InMemoryAgentTraceStateStore {
    fn delete_action<'a>(&'a self, idempotency_key: &'a str) -> BoxFuture<'a, ()> {
        self.actions
            .lock()
            .expect("not poisoned")
            .remove(idempotency_key);
        ready(())
    }

    fn delete_action_anchors<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        self.action_anchors
            .lock()
            .expect("not poisoned")
            .retain(|_, state| state.session_id != session_id);
        ready(())
    }

    fn delete_actions<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()> {
        self.actions
            .lock()
            .expect("not poisoned")
            .retain(|_, state| {
                !(state.session_id == session_id && turn_id.is_none_or(|t| state.turn_id == t))
            });
        ready(())
    }

    fn delete_invocation<'a>(&'a self, idempotency_key: &'a str) -> BoxFuture<'a, ()> {
        self.invocations
            .lock()
            .expect("not poisoned")
            .shift_remove(idempotency_key);
        ready(())
    }

    fn delete_invocations<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: Option<&'a str>,
    ) -> BoxFuture<'a, ()> {
        self.invocations
            .lock()
            .expect("not poisoned")
            .retain(|_, state| {
                !(state.session_id == session_id && turn_id.is_none_or(|t| state.turn_id == t))
            });
        ready(())
    }

    fn delete_session<'a>(&'a self, session_id: &'a str) -> BoxFuture<'a, ()> {
        self.sessions
            .lock()
            .expect("not poisoned")
            .remove(session_id);
        ready(())
    }

    fn delete_turn<'a>(&'a self, session_id: &'a str, turn_id: &'a str) -> BoxFuture<'a, ()> {
        self.turns
            .lock()
            .expect("not poisoned")
            .remove(&turn_key(session_id, turn_id));
        ready(())
    }

    fn find_action<'a>(
        &'a self,
        session_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        let found = self
            .actions
            .lock()
            .expect("not poisoned")
            .values()
            .find(|state| state.session_id == session_id && state.call_id == call_id)
            .cloned();
        ready(found)
    }

    fn find_action_anchor<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        call_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        let found = self
            .action_anchors
            .lock()
            .expect("not poisoned")
            .values()
            .find(|state| {
                state.session_id == session_id
                    && state.turn_id == turn_id
                    && state.call_id == call_id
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
        let found: Vec<_> = self
            .invocations
            .lock()
            .expect("not poisoned")
            .values()
            .filter(|state| {
                session_id.is_none_or(|s| state.session_id == s)
                    && turn_id.is_none_or(|t| state.turn_id == t)
                    && parent_action_call_id.is_none_or(|p| state.parent_action_call_id == p)
            })
            .cloned()
            .collect();
        ready(found)
    }

    fn get_action<'a>(
        &'a self,
        idempotency_key: &'a str,
    ) -> BoxFuture<'a, Option<AgentActionTraceState>> {
        ready(
            self.actions
                .lock()
                .expect("not poisoned")
                .get(idempotency_key)
                .cloned(),
        )
    }

    fn get_session<'a>(
        &'a self,
        session_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentSessionTraceState>> {
        ready(
            self.sessions
                .lock()
                .expect("not poisoned")
                .get(session_id)
                .cloned(),
        )
    }

    fn get_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
    ) -> BoxFuture<'a, Option<AgentTurnTraceState>> {
        ready(
            self.turns
                .lock()
                .expect("not poisoned")
                .get(&turn_key(session_id, turn_id))
                .cloned(),
        )
    }

    fn set_action<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentActionTraceState,
    ) -> BoxFuture<'a, ()> {
        self.actions
            .lock()
            .expect("not poisoned")
            .insert(idempotency_key.to_string(), state);
        ready(())
    }

    fn set_action_anchor<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentActionTraceState,
    ) -> BoxFuture<'a, ()> {
        self.action_anchors
            .lock()
            .expect("not poisoned")
            .insert(idempotency_key.to_string(), state);
        ready(())
    }

    fn set_invocation<'a>(
        &'a self,
        idempotency_key: &'a str,
        state: AgentInvocationTraceState,
    ) -> BoxFuture<'a, ()> {
        self.invocations
            .lock()
            .expect("not poisoned")
            .insert(idempotency_key.to_string(), state);
        ready(())
    }

    fn set_session<'a>(
        &'a self,
        session_id: &'a str,
        state: AgentSessionTraceState,
    ) -> BoxFuture<'a, ()> {
        self.sessions
            .lock()
            .expect("not poisoned")
            .insert(session_id.to_string(), state);
        ready(())
    }

    fn set_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        state: AgentTurnTraceState,
    ) -> BoxFuture<'a, ()> {
        self.turns
            .lock()
            .expect("not poisoned")
            .insert(turn_key(session_id, turn_id), state);
        ready(())
    }

    fn update_turn<'a>(
        &'a self,
        session_id: &'a str,
        turn_id: &'a str,
        update: Box<dyn FnOnce(AgentTurnTraceState) -> AgentTurnTraceState + Send + 'a>,
    ) -> BoxFuture<'a, ()> {
        let mut turns = self.turns.lock().expect("not poisoned");
        let key = turn_key(session_id, turn_id);
        if let Some(state) = turns.remove(&key) {
            turns.insert(key, update(state));
        }
        drop(turns);
        ready(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span_context() -> SpanContext {
        SpanContext::empty_context()
    }

    #[tokio::test]
    async fn set_then_get_session_round_trips() {
        let store = InMemoryAgentTraceStateStore::new();
        let state = AgentSessionTraceState {
            channel_audience: Some(ChannelAudience::Public),
            agent_name: Some("agent".into()),
            channel_kind: None,
            channel_type: None,
            context: span_context(),
            decision: None,
            parent_lineage: None,
            root_session_id: "s1".into(),
            schedule_id: None,
            title: None,
        };
        store.set_session("s1", state.clone()).await;
        assert_eq!(store.get_session("s1").await, Some(state));
        assert_eq!(store.get_session("missing").await, None);
    }

    #[tokio::test]
    async fn update_turn_is_a_no_op_once_deleted() {
        let store = InMemoryAgentTraceStateStore::new();
        let state = AgentTurnTraceState {
            caller: None,
            channel_delivery: None,
            context: span_context(),
            current_principal: None,
            initiator_principal: None,
            parent_lineage: None,
            model_usage: None,
            root_session_id: "root".into(),
            sequence: 0,
            start_time_ms: 0.0,
            subagent_name: None,
            terminal: None,
        };
        store.set_turn("s1", "t1", state).await;
        store
            .update_turn(
                "s1",
                "t1",
                Box::new(|mut s| {
                    s.sequence = 1;
                    s
                }),
            )
            .await;
        assert_eq!(store.get_turn("s1", "t1").await.unwrap().sequence, 1);

        store.delete_turn("s1", "t1").await;
        store
            .update_turn(
                "s1",
                "t1",
                Box::new(|mut s| {
                    s.sequence = 99;
                    s
                }),
            )
            .await;
        assert!(store.get_turn("s1", "t1").await.is_none());
    }

    #[tokio::test]
    async fn find_action_scopes_by_session_and_call_id() {
        let store = InMemoryAgentTraceStateStore::new();
        let action = AgentActionTraceState {
            attempt_index: 0,
            call_id: "c1".into(),
            channel_audience: None,
            input_attribute: None,
            is_workflow_tool: None,
            kind: InstrumentationActionKind::ToolCall,
            name: "search".into(),
            parent: InstrumentationTraceContext {
                is_remote: None,
                trace_id: "0".repeat(32),
                span_id: "0".repeat(16),
                trace_flags: 1,
            },
            root_session_id: "root".into(),
            session_id: "s1".into(),
            span_id: "a".repeat(16),
            start_time_ms: 0.0,
            step_index: 0,
            turn_id: "t1".into(),
            workflow_name: None,
        };
        store.set_action("action:s1:t1:c1", action.clone()).await;
        assert_eq!(store.find_action("s1", "c1").await, Some(action));
        assert_eq!(store.find_action("s1", "missing").await, None);
    }
}
