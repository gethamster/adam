//! Records a policy-projected error on a live span (`tracing/agent-span-error.ts`).

use adam_instrumentation::telemetry_budget::truncate_telemetry_text;
use opentelemetry::KeyValue;
use opentelemetry::trace::{Span, Status};

use crate::bounded_error::bounded_trace_error;

/// One error, as policy has already decided to project it: either eve's own captured error
/// (name/message/stack) or a bare type string with no content, when the trace's decision withheld
/// output content.
pub enum PolicyProjectedError<'a> {
    WithContent {
        name: &'a str,
        message: &'a str,
        stack: Option<&'a str>,
    },
    TypeOnly {
        error_type: &'a str,
    },
}

/// Call with policy-projected errors; `TypeOnly` retains failure status without content
/// (`recordAgentSpanError`).
pub fn record_agent_span_error(span: &mut impl Span, error: PolicyProjectedError) {
    match error {
        PolicyProjectedError::WithContent {
            name,
            message,
            stack,
        } => {
            let bounded_name =
                truncate_telemetry_text(if name.is_empty() { "Error" } else { name }, 128);
            span.set_attribute(KeyValue::new("error.type", bounded_name.clone()));
            let bounded = bounded_trace_error(name, message, stack);
            span.add_event(
                "exception",
                vec![
                    KeyValue::new("exception.type", bounded.name),
                    KeyValue::new("exception.message", bounded.message.clone()),
                    KeyValue::new("exception.stacktrace", bounded.stack.unwrap_or_default()),
                ],
            );
            span.set_status(Status::error(bounded.message));
        }
        PolicyProjectedError::TypeOnly { error_type } => {
            let bounded = truncate_telemetry_text(
                if error_type.is_empty() {
                    "_OTHER"
                } else {
                    error_type
                },
                128,
            );
            span.set_attribute(KeyValue::new("error.type", bounded));
            span.set_status(Status::error(String::new()));
        }
    }
}
