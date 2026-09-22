//! Routes spans from agent-owned traces to provider-neutral child processors
//! (`tracing/agent-trace-span-processor.ts`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use opentelemetry::Context;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};

use crate::agent_span_contract::{AgentSpanRecord, is_agent_activation_span};

const REMEMBERED_TRACE_LIMIT: usize = 2048;

fn conversation_id_of(attributes: &[opentelemetry::KeyValue]) -> Option<String> {
    attributes
        .iter()
        .find(|kv| kv.key.as_str() == "gen_ai.conversation.id")
        .map(|kv| kv.value.to_string())
}

struct AgentTraceState {
    owned_trace_ids: HashSet<String>,
    completed_trace_ids: HashSet<String>,
    remembered_trace_ids: VecDeque<String>,
    remembered_set: HashSet<String>,
    trace_conversations: HashMap<String, String>,
}

/// Routes spans from agent-owned traces to provider-neutral child processors, keeping every
/// destination the plan's `spanProcessors` list carries out of eve's own accept filter.
#[derive(Debug)]
pub struct AgentTraceSpanProcessor {
    children: Vec<Arc<dyn SpanProcessor>>,
    state: Mutex<AgentTraceState>,
}

impl std::fmt::Debug for AgentTraceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentTraceState")
            .field("owned_trace_ids", &self.owned_trace_ids.len())
            .finish_non_exhaustive()
    }
}

impl AgentTraceSpanProcessor {
    pub fn new(children: Vec<Arc<dyn SpanProcessor>>) -> Self {
        Self {
            children,
            state: Mutex::new(AgentTraceState {
                owned_trace_ids: HashSet::new(),
                completed_trace_ids: HashSet::new(),
                remembered_trace_ids: VecDeque::new(),
                remembered_set: HashSet::new(),
                trace_conversations: HashMap::new(),
            }),
        }
    }

    /// Trace IDs protected by an unfinished activation or pending final writes.
    pub fn active_trace_ids(&self) -> HashSet<String> {
        self.state
            .lock()
            .expect("not poisoned")
            .owned_trace_ids
            .clone()
    }

    /// Called only after writes drain; recently completed IDs still accept late descendants.
    /// Returns whether anything was released (the caller uses this to decide whether a prune
    /// sweep is worth requesting).
    pub fn release_completed_traces(&self) -> bool {
        let mut state = self.state.lock().expect("not poisoned");
        if state.completed_trace_ids.is_empty() {
            return false;
        }
        let completed: Vec<String> = state.completed_trace_ids.drain().collect();
        for trace_id in completed {
            state.owned_trace_ids.remove(&trace_id);
            state.trace_conversations.remove(&trace_id);
            if state.remembered_set.insert(trace_id.clone()) {
                state.remembered_trace_ids.push_back(trace_id);
            }
        }
        while state.remembered_trace_ids.len() > REMEMBERED_TRACE_LIMIT {
            if let Some(oldest) = state.remembered_trace_ids.pop_front() {
                state.remembered_set.remove(&oldest);
            }
        }
        true
    }

    /// Releases only traces owned by this conversation.
    pub fn release_conversation(&self, conversation_id: &str) -> bool {
        let mut state = self.state.lock().expect("not poisoned");
        let matching: Vec<String> = state
            .trace_conversations
            .iter()
            .filter(|(_, cid)| cid.as_str() == conversation_id)
            .map(|(trace_id, _)| trace_id.clone())
            .collect();
        for trace_id in &matching {
            state.owned_trace_ids.remove(trace_id);
            state.completed_trace_ids.remove(trace_id);
            state.trace_conversations.remove(trace_id);
        }
        !matching.is_empty()
    }

    fn accepts(&self, trace_id: &str, instrumentation_scope_name: &str) -> bool {
        if instrumentation_scope_name == "workflow" {
            return false;
        }
        let state = self.state.lock().expect("not poisoned");
        state.owned_trace_ids.contains(trace_id) || state.remembered_set.contains(trace_id)
    }
}

impl SpanProcessor for AgentTraceSpanProcessor {
    fn on_start(&self, span: &mut Span, parent_context: &Context) {
        // eve reads the starting span's attributes here: a span that starts with a
        // `gen_ai.conversation.id` makes its trace owned (protected from pruning, releasable by
        // that conversation) while the run is still in flight. `exported_data` is the SDK's
        // read-only view of the live span; a non-recording span has none and is not routed.
        let Some(data) = span.exported_data() else {
            return;
        };
        let trace_id = format!("{:032x}", data.span_context.trace_id());
        if let Some(conversation_id) = conversation_id_of(&data.attributes) {
            let mut state = self.state.lock().expect("not poisoned");
            let known = state.owned_trace_ids.contains(&trace_id)
                || state.remembered_set.contains(&trace_id);
            if !known {
                state.owned_trace_ids.insert(trace_id.clone());
                state
                    .trace_conversations
                    .insert(trace_id.clone(), conversation_id);
            }
        }
        if !self.accepts(&trace_id, data.instrumentation_scope.name()) {
            return;
        }
        for child in &self.children {
            child.on_start(span, parent_context);
        }
    }

    fn on_end(&self, span: SpanData) {
        let trace_id = format!("{:032x}", span.span_context.trace_id());
        let conversation_id = conversation_id_of(&span.attributes);
        if let Some(conversation_id) = &conversation_id {
            let mut state = self.state.lock().expect("not poisoned");
            let known = state.owned_trace_ids.contains(&trace_id)
                || state.remembered_set.contains(&trace_id);
            if !known {
                state.owned_trace_ids.insert(trace_id.clone());
                state
                    .trace_conversations
                    .insert(trace_id.clone(), conversation_id.clone());
            }
        }
        let scope_name = span.instrumentation_scope.name();
        if !self.accepts(&trace_id, scope_name) {
            return;
        }
        let record = AgentSpanRecord {
            name: span.name.to_string(),
            gen_ai_operation_name: span
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == "gen_ai.operation.name")
                .map(|kv| kv.value.to_string()),
            agent_invocation_role: span
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == "agent.invocation.role")
                .map(|kv| kv.value.to_string()),
            agent_turn_id: span
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == "agent.turn.id")
                .map(|kv| kv.value.to_string()),
            gen_ai_conversation_id: conversation_id.clone(),
        };
        let is_activation = is_agent_activation_span(&record);
        for child in &self.children {
            child.on_end(span.clone());
        }
        if is_activation {
            let mut state = self.state.lock().expect("not poisoned");
            if state.trace_conversations.get(&trace_id) == conversation_id.as_ref() {
                state.completed_trace_ids.insert(trace_id);
            }
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        for child in &self.children {
            child.force_flush()?;
        }
        Ok(())
    }

    fn shutdown_with_timeout(&self, timeout: std::time::Duration) -> OTelSdkResult {
        for child in &self.children {
            child.shutdown_with_timeout(timeout)?;
        }
        Ok(())
    }

    // `set_resource` is not overridden: children are held as `Arc<dyn SpanProcessor>` (shared,
    // since `AgentTraceSpanProcessor` itself is shared behind an `Arc` once installed), and the
    // trait's default no-op is what every other read-only wrapper in this crate relies on too.
    // The `TracerProvider` builder sets the resource once at startup, before any processor is
    // wrapped, so no processor here ever observes a `set_resource` call in practice.
}

#[cfg(test)]
#[path = "agent_trace_span_processor_eve_ports.rs"]
mod eve_ports;
