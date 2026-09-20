//! JSON codec for `opentelemetry::trace::SpanContext`, matching eve's
//! `serializeSpanContext`/`isSpanContext` shape (`{ isRemote, spanId, traceFlags, traceId }`).
//!
//! Not a dedicated eve file: eve inlines this shape directly in `agent-trace-context-codec.ts`
//! (and duck-types `isSpanContext` the same way in a few other tracing modules). Split out here
//! because this port needs the conversion in more than one module.

use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};
use serde_json::{Value, json};

pub fn span_context_to_json(context: &SpanContext) -> Value {
    json!({
        "isRemote": context.is_remote(),
        "spanId": context.span_id().to_string(),
        "traceFlags": context.trace_flags().to_u8(),
        "traceId": context.trace_id().to_string(),
    })
}

pub fn span_context_from_json(value: &Value) -> Option<SpanContext> {
    let object = value.as_object()?;
    let span_id = object.get("spanId")?.as_str()?;
    let trace_id = object.get("traceId")?.as_str()?;
    let trace_flags = object.get("traceFlags")?.as_u64()?;
    if trace_flags > u8::MAX as u64 {
        return None;
    }
    let is_remote = object
        .get("isRemote")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Some(SpanContext::new(
        TraceId::from_hex(trace_id).ok()?,
        SpanId::from_hex(span_id).ok()?,
        TraceFlags::new(trace_flags as u8),
        is_remote,
        TraceState::default(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_a_span_context_through_json() {
        let context = SpanContext::new(
            TraceId::from_hex(&"a".repeat(32)).unwrap(),
            SpanId::from_hex(&"b".repeat(16)).unwrap(),
            TraceFlags::new(1),
            true,
            TraceState::default(),
        );
        let json = span_context_to_json(&context);
        let restored = span_context_from_json(&json).unwrap();
        assert_eq!(restored.trace_id(), context.trace_id());
        assert_eq!(restored.span_id(), context.span_id());
        assert_eq!(restored.trace_flags(), context.trace_flags());
        assert_eq!(restored.is_remote(), context.is_remote());
    }

    #[test]
    fn malformed_json_yields_none() {
        assert!(span_context_from_json(&serde_json::json!({"spanId": "not-hex"})).is_none());
    }
}
