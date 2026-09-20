//! Marks a context so eve's own span processors skip it (`tracing/suppress-tracing.ts`).
//!
//! eve wraps the JS OTel SDK's private `SUPPRESS_TRACING_KEY` symbol behind this function so call
//! sites never construct the raw key. `opentelemetry_sdk`'s Rust crate does not expose an
//! equivalent private key for external code to set, so this module defines eve's own marker
//! instead; [`crate::content_span_processor`] and [`crate::agent_trace_span_processor`] check it
//! explicitly, which is the only place eve's own processors ever needed to honor it.
#[derive(Clone, Copy)]
struct SuppressTracing(bool);

use opentelemetry::Context;

pub fn suppress_tracing(context: Context) -> Context {
    context.with_value(SuppressTracing(true))
}

pub fn is_tracing_suppressed(context: &Context) -> bool {
    context
        .get::<SuppressTracing>()
        .is_some_and(|marker| marker.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsuppressed_by_default() {
        assert!(!is_tracing_suppressed(&Context::new()));
    }

    #[test]
    fn suppress_tracing_marks_the_context() {
        let cx = suppress_tracing(Context::new());
        assert!(is_tracing_suppressed(&cx));
    }
}
