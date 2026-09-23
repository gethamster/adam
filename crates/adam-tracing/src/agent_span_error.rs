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

/// Records a wire-serialized error (`{ name, message, stack? }`, or any other JSON value) the way
/// eve's `recordError(span, error, errorType)` records the `Error` it deserializes to: the status
/// and `exception.message` carry the message, not the serialized object, and `error.type` is the
/// explicit error type (an action's `errorCode`) when one is given, else the error's own name.
pub fn record_serialized_span_error(
    span: &mut impl Span,
    error: Option<&serde_json::Value>,
    error_type: Option<&str>,
) {
    let Some(error) = error else {
        record_agent_span_error(
            span,
            PolicyProjectedError::TypeOnly {
                error_type: error_type.unwrap_or("_OTHER"),
            },
        );
        return;
    };
    let serialized;
    let (name, message, stack) = match error {
        serde_json::Value::Object(object)
            if object
                .get("message")
                .is_some_and(serde_json::Value::is_string) =>
        {
            (
                error_type
                    .or_else(|| object.get("name").and_then(serde_json::Value::as_str))
                    .unwrap_or("Error"),
                object["message"].as_str().unwrap_or_default(),
                object.get("stack").and_then(serde_json::Value::as_str),
            )
        }
        serde_json::Value::String(message) => {
            (error_type.unwrap_or("Error"), message.as_str(), None)
        }
        other => {
            serialized = other.to_string();
            (error_type.unwrap_or("Error"), serialized.as_str(), None)
        }
    };
    record_agent_span_error(
        span,
        PolicyProjectedError::WithContent {
            name,
            message,
            stack,
        },
    );
}
