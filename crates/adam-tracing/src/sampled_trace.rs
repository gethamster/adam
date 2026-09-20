//! The W3C sampled trace flag (`tracing/sampled-trace.ts`).

pub use adam_instrumentation::trace_policy::{resolve_trace_policy, resolve_trace_policy_decision};

/// W3C sampled flag; kept as a literal constant so callers never need the full `opentelemetry`
/// crate just to test one bit.
pub const TRACE_FLAGS_SAMPLED: u32 = 0x01;

pub fn is_sampled_trace(trace_flags: u32) -> bool {
    (trace_flags & TRACE_FLAGS_SAMPLED) == TRACE_FLAGS_SAMPLED
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampled_flag_is_detected() {
        assert!(is_sampled_trace(0x01));
        assert!(is_sampled_trace(0x03));
        assert!(!is_sampled_trace(0x00));
        assert!(!is_sampled_trace(0x02));
    }
}
