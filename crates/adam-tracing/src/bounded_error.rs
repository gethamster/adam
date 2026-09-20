//! Telemetry-budgeted error content (`tracing/bounded-error.ts`).

use adam_instrumentation::telemetry_budget::truncate_telemetry_text;

/// One error's fields, bounded to what OTel exception recording accepts as telemetry text
/// (`BoundedTraceError`, eve's `Error`-shaped return value here projected as plain fields since
/// Rust has no single universal error type to construct one of).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundedTraceError {
    pub name: String,
    pub message: String,
    pub stack: Option<String>,
}

pub fn bounded_trace_error(name: &str, message: &str, stack: Option<&str>) -> BoundedTraceError {
    BoundedTraceError {
        name: truncate_telemetry_text(name, 128),
        message: truncate_telemetry_text(message, 4096),
        stack: stack.map(|s| truncate_telemetry_text(s, 8192)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_error_passes_through_unbounded() {
        let error = bounded_trace_error("Error", "boom", Some("at foo"));
        assert_eq!(error.name, "Error");
        assert_eq!(error.message, "boom");
        assert_eq!(error.stack.as_deref(), Some("at foo"));
    }

    #[test]
    fn oversized_message_is_truncated() {
        let message = "x".repeat(5000);
        let error = bounded_trace_error("Error", &message, None);
        assert!(error.message.len() <= 4096);
        assert!(error.stack.is_none());
    }
}
