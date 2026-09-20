//! Marks a context as belonging to eve's own agent trace machinery (`tracing/agent-trace-context.ts`).

use opentelemetry::Context;

#[derive(Clone, Copy)]
struct AgentTraceMarker(bool);

pub fn is_agent_trace_context(context: &Context) -> bool {
    context
        .get::<AgentTraceMarker>()
        .is_some_and(|marker| marker.0)
}

pub fn mark_agent_trace_context(context: Context) -> Context {
    context.with_value(AgentTraceMarker(true))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unmarked_context_is_not_an_agent_trace() {
        assert!(!is_agent_trace_context(&Context::new()));
    }

    #[test]
    fn marking_a_context_is_observable() {
        let cx = mark_agent_trace_context(Context::new());
        assert!(is_agent_trace_context(&cx));
    }
}
