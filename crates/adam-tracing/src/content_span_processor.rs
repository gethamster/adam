//! Puts one destination's content policy in front of it (`tracing/content-span-processor.ts`).
//!
//! eve's version wraps a live `ReadableSpan` in a JS `Proxy` so every processor downstream of a
//! policy sees a private facade whose `attributes`/`events`/`status` omit what that policy
//! redacted, without ever mutating the shared span object other processors in the same pipeline
//! also read.
//!
//! `opentelemetry_sdk::trace::SpanProcessor::on_end` hands each processor an *owned* [`SpanData`]
//! rather than a shared live object, so the facade trick has no purpose here: this port clones and
//! filters the span data directly and passes the filtered clone to the next processor in the
//! chain, which is a strictly simpler equivalent with the same externally observable effect (the
//! original `SpanData` this processor received is never mutated, so a sibling in the same
//! `Vec<Arc<dyn SpanProcessor>>` -- if one existed -- would still see the unfiltered original).
//!
//! `on_start` receives `&mut Span` -- a live span shared by every processor in the pipeline, with
//! no per-processor facade possible in the Rust SDK's API. Content redaction is therefore applied
//! only at `on_end`, which is also the only point eve's own local trace writer
//! ([`crate::local_trace_span_processor`]) or an OTLP exporter ever reads span data, so no content
//! this crate controls reaches an exporter unfiltered.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::trace::{Event, Status};
use opentelemetry::{Array, KeyValue, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};

use crate::channel_audience_context::channel_audience_from_context;
use crate::content_attributes::{ResolvedContentOptions, without_declined_content};
use crate::span_export_policy::{
    SpanAttributeDecision, SpanAttributeInput, SpanExportAttributeValue, SpanExportContext,
    SpanExportDecision, SpanExportPolicy,
};
use adam_protocol::ChannelAudience;

fn otel_value_to_export(value: &Value) -> SpanExportAttributeValue {
    match value {
        Value::Bool(b) => SpanExportAttributeValue::Bool(*b),
        Value::I64(i) => SpanExportAttributeValue::Int(*i),
        Value::F64(f) => SpanExportAttributeValue::Float(*f),
        Value::String(s) => SpanExportAttributeValue::String(s.to_string()),
        Value::Array(Array::Bool(items)) => SpanExportAttributeValue::BoolArray(items.clone()),
        Value::Array(Array::I64(items)) => SpanExportAttributeValue::IntArray(items.clone()),
        Value::Array(Array::F64(items)) => SpanExportAttributeValue::FloatArray(items.clone()),
        Value::Array(Array::String(items)) => {
            SpanExportAttributeValue::StringArray(items.iter().map(|s| s.to_string()).collect())
        }
        _ => SpanExportAttributeValue::String(String::new()),
    }
}

fn export_value_to_json(value: &SpanExportAttributeValue) -> serde_json::Value {
    match value {
        SpanExportAttributeValue::String(s) => serde_json::json!(s),
        SpanExportAttributeValue::StringArray(items) => serde_json::json!(items),
        SpanExportAttributeValue::Int(i) => serde_json::json!(i),
        SpanExportAttributeValue::IntArray(items) => serde_json::json!(items),
        SpanExportAttributeValue::Float(f) => serde_json::json!(f),
        SpanExportAttributeValue::FloatArray(items) => serde_json::json!(items),
        SpanExportAttributeValue::Bool(b) => serde_json::json!(b),
        SpanExportAttributeValue::BoolArray(items) => serde_json::json!(items),
    }
}

fn export_value_to_key_value(key: &str, value: &SpanExportAttributeValue) -> KeyValue {
    match value {
        SpanExportAttributeValue::String(s) => KeyValue::new(key.to_string(), s.clone()),
        SpanExportAttributeValue::StringArray(items) => KeyValue::new(
            key.to_string(),
            Value::Array(Array::String(
                items.iter().map(|s| s.clone().into()).collect(),
            )),
        ),
        SpanExportAttributeValue::Int(i) => KeyValue::new(key.to_string(), *i),
        SpanExportAttributeValue::IntArray(items) => {
            KeyValue::new(key.to_string(), Value::Array(Array::I64(items.clone())))
        }
        SpanExportAttributeValue::Float(f) => KeyValue::new(key.to_string(), *f),
        SpanExportAttributeValue::FloatArray(items) => {
            KeyValue::new(key.to_string(), Value::Array(Array::F64(items.clone())))
        }
        SpanExportAttributeValue::Bool(b) => KeyValue::new(key.to_string(), *b),
        SpanExportAttributeValue::BoolArray(items) => {
            KeyValue::new(key.to_string(), Value::Array(Array::Bool(items.clone())))
        }
    }
}

fn span_export_context(span: &SpanData, inherited_audience: ChannelAudience) -> SpanExportContext {
    let mut attributes = BTreeMap::new();
    for kv in &span.attributes {
        attributes.insert(kv.key.as_str().to_string(), otel_value_to_export(&kv.value));
    }
    let candidates: Vec<ChannelAudience> = [
        "agent.channel.audience",
        "ai.settings.context.eve.channel.audience",
    ]
    .into_iter()
    .filter_map(|key| span.attributes.iter().find(|kv| kv.key.as_str() == key))
    .filter_map(|kv| ChannelAudience::parse(&kv.value.as_str()))
    .collect();
    let audience = if !candidates.is_empty() && candidates.iter().all(|c| *c == candidates[0]) {
        candidates[0]
    } else if !candidates.is_empty() {
        ChannelAudience::Unknown
    } else {
        inherited_audience
    };
    SpanExportContext {
        attributes,
        audience,
        name: span.name.to_string(),
        span_id: span.span_context.span_id().to_string(),
        trace_id: span.span_context.trace_id().to_string(),
    }
}

struct ResolvedSpanExportDecision {
    exported: bool,
    redact_inputs: bool,
    redact_outputs: bool,
}

fn span_export_decision(
    context: &SpanExportContext,
    policy: &SpanExportPolicy,
) -> ResolvedSpanExportDecision {
    let Some(span_hook) = &policy.span else {
        return ResolvedSpanExportDecision {
            exported: true,
            redact_inputs: false,
            redact_outputs: false,
        };
    };
    // eve's `try { policy.span(context) } catch { drop }`: a failing destination policy fails
    // closed instead of taking the export pipeline down with it.
    let decision = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| span_hook(context)));
    let Ok(decision) = decision else {
        return ResolvedSpanExportDecision {
            exported: false,
            redact_inputs: false,
            redact_outputs: false,
        };
    };
    match decision {
        SpanExportDecision::Emit { emit } => ResolvedSpanExportDecision {
            exported: emit,
            redact_inputs: false,
            redact_outputs: false,
        },
        SpanExportDecision::Redact { inputs, outputs } => {
            if !inputs && !outputs {
                ResolvedSpanExportDecision {
                    exported: false,
                    redact_inputs: false,
                    redact_outputs: false,
                }
            } else {
                ResolvedSpanExportDecision {
                    exported: true,
                    redact_inputs: inputs,
                    redact_outputs: outputs,
                }
            }
        }
    }
}

fn attribute_decision(
    policy: &SpanExportPolicy,
    input: SpanAttributeInput,
) -> SpanAttributeDecision {
    let Some(attribute_hook) = &policy.attribute else {
        return SpanAttributeDecision::Emit { emit: true };
    };
    // eve's `try { policy.attribute(input) } catch { return { emit: false } }`.
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| attribute_hook(input)))
        .unwrap_or(SpanAttributeDecision::Emit { emit: false })
}

fn refresh_attributes(
    span: &SpanData,
    content: ResolvedContentOptions,
    context: &SpanExportContext,
    policy: &SpanExportPolicy,
) -> Vec<KeyValue> {
    let source: BTreeMap<String, serde_json::Value> = span
        .attributes
        .iter()
        .map(|kv| {
            (
                kv.key.as_str().to_string(),
                export_value_to_json(&otel_value_to_export(&kv.value)),
            )
        })
        .collect();
    let kept = without_declined_content(&source, content);
    let visible = kept.unwrap_or(source);
    let mut result = Vec::new();
    for (key, value) in &visible {
        let export_value = json_to_export_value(value);
        let decision = attribute_decision(
            policy,
            SpanAttributeInput {
                key,
                span: context,
                value: &export_value,
            },
        );
        match decision {
            SpanAttributeDecision::Replace { value } => {
                result.push(export_value_to_key_value(key, &value));
            }
            SpanAttributeDecision::Emit { emit: true } => {
                result.push(export_value_to_key_value(key, &export_value));
            }
            SpanAttributeDecision::Emit { emit: false } => {}
        }
    }
    result
}

fn json_to_export_value(value: &serde_json::Value) -> SpanExportAttributeValue {
    match value {
        serde_json::Value::String(s) => SpanExportAttributeValue::String(s.clone()),
        serde_json::Value::Bool(b) => SpanExportAttributeValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                SpanExportAttributeValue::Int(i)
            } else {
                SpanExportAttributeValue::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::Array(items) => {
            if items.iter().all(|v| v.is_string()) {
                SpanExportAttributeValue::StringArray(
                    items
                        .iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect(),
                )
            } else if items.iter().all(|v| v.is_boolean()) {
                SpanExportAttributeValue::BoolArray(
                    items.iter().filter_map(|v| v.as_bool()).collect(),
                )
            } else {
                SpanExportAttributeValue::FloatArray(
                    items.iter().filter_map(|v| v.as_f64()).collect(),
                )
            }
        }
        _ => SpanExportAttributeValue::String(String::new()),
    }
}

fn refresh_events(span: &SpanData, content: ResolvedContentOptions) -> Vec<Event> {
    if content.record_outputs {
        return span.events.iter().cloned().collect();
    }
    span.events
        .iter()
        .filter(|event| event.name != "exception")
        .map(|event| {
            Event::new(
                event.name.clone(),
                event.timestamp,
                Vec::new(),
                event.dropped_attributes_count,
            )
        })
        .collect()
}

fn refresh_status(span: &SpanData, content: ResolvedContentOptions) -> Status {
    match &span.status {
        Status::Unset => Status::Unset,
        Status::Ok => Status::Ok,
        Status::Error { description } => Status::Error {
            description: if content.record_outputs {
                description.clone()
            } else {
                String::new().into()
            },
        },
    }
}

/// One policy's filtering wrapper around a downstream processor.
struct PolicyFilteringProcessor {
    downstream: Arc<dyn SpanProcessor>,
    policy: SpanExportPolicy,
}

impl std::fmt::Debug for PolicyFilteringProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PolicyFilteringProcessor")
            .finish_non_exhaustive()
    }
}

impl SpanProcessor for PolicyFilteringProcessor {
    fn on_start(&self, span: &mut Span, cx: &opentelemetry::Context) {
        // See the module docs: content redaction only applies at `on_end`. `on_start` still
        // forwards to preserve span nesting/context propagation for whatever the downstream
        // processor does with a live span (e.g. a sampler-aware processor).
        self.downstream.on_start(span, cx);
    }

    fn on_end(&self, span: SpanData) {
        let inherited_audience = ChannelAudience::Unknown;
        let context = span_export_context(&span, inherited_audience);
        let decision = span_export_decision(&context, &self.policy);
        if !decision.exported {
            return;
        }
        let content = ResolvedContentOptions {
            record_inputs: !decision.redact_inputs,
            record_outputs: !decision.redact_outputs,
        };
        let mut filtered = span.clone();
        filtered.attributes = refresh_attributes(&span, content, &context, &self.policy);
        let mut events = opentelemetry_sdk::trace::SpanEvents::default();
        events.events = refresh_events(&span, content);
        filtered.events = events;
        filtered.status = refresh_status(&span, content);
        self.downstream.on_end(filtered);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.downstream.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.downstream.shutdown_with_timeout(timeout)
    }

    // `register_otel_pipeline` hands the resource to the destination beneath this policy itself.
    fn set_resource(&mut self, _resource: &Resource) {}
}

/// Applies every destination policy in declaration order, each seeing the prior policy's already-
/// redacted view (`contentFilteringProcessor`).
pub fn content_filtering_processor(
    downstream: Arc<dyn SpanProcessor>,
    policies: Vec<SpanExportPolicy>,
) -> Arc<dyn SpanProcessor> {
    if policies.is_empty() {
        return downstream;
    }
    let mut processor = downstream;
    for policy in policies.into_iter().rev() {
        processor = Arc::new(PolicyFilteringProcessor {
            downstream: processor,
            policy,
        });
    }
    processor
}

#[allow(dead_code)]
fn audience_from_start_context(cx: &opentelemetry::Context) -> ChannelAudience {
    channel_audience_from_context(cx)
}

#[cfg(test)]
#[path = "content_span_processor_eve_ports.rs"]
mod eve_ports;

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanContext, SpanId, SpanKind, TraceFlags, TraceId, TraceState};
    use opentelemetry_sdk::trace::SpanEvents;
    use std::sync::Mutex;

    fn sample_span(attributes: Vec<KeyValue>) -> SpanData {
        SpanData {
            span_context: SpanContext::new(
                TraceId::from_hex(&"a".repeat(32)).unwrap(),
                SpanId::from_hex(&"b".repeat(16)).unwrap(),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            ),
            parent_span_id: SpanId::INVALID,
            parent_span_is_remote: false,
            span_kind: SpanKind::Internal,
            name: "agent.step".into(),
            start_time: std::time::UNIX_EPOCH,
            end_time: std::time::UNIX_EPOCH,
            attributes,
            dropped_attributes_count: 0,
            events: SpanEvents::default(),
            links: Default::default(),
            status: Status::Unset,
            instrumentation_scope: opentelemetry::InstrumentationScope::builder("adam").build(),
        }
    }

    #[derive(Debug, Default)]
    struct RecordingProcessor {
        received: Mutex<Vec<SpanData>>,
    }

    impl SpanProcessor for RecordingProcessor {
        fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
        fn on_end(&self, span: SpanData) {
            self.received.lock().unwrap().push(span);
        }
        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
        fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
            Ok(())
        }
    }

    #[test]
    fn no_policies_returns_the_downstream_processor_unchanged() {
        let downstream: Arc<dyn SpanProcessor> = Arc::new(RecordingProcessor::default());
        let wrapped = content_filtering_processor(downstream.clone(), Vec::new());
        assert!(Arc::ptr_eq(&downstream, &wrapped));
    }

    #[test]
    fn a_redact_everything_policy_strips_content_attributes() {
        let recorder = Arc::new(RecordingProcessor::default());
        let policy = SpanExportPolicy {
            span: Some(Arc::new(|_ctx| SpanExportDecision::Redact {
                inputs: true,
                outputs: true,
            })),
            attribute: None,
        };
        let processor = content_filtering_processor(recorder.clone(), vec![policy]);
        let span = sample_span(vec![
            KeyValue::new("ai.prompt", "secret prompt"),
            KeyValue::new("gen_ai.tool.name", "search"),
        ]);
        processor.on_end(span);

        let received = recorder.received.lock().unwrap();
        assert_eq!(received.len(), 1);
        let attrs = &received[0].attributes;
        assert!(!attrs.iter().any(|kv| kv.key.as_str() == "ai.prompt"));
        assert!(attrs.iter().any(|kv| kv.key.as_str() == "gen_ai.tool.name"));
    }

    #[test]
    fn emit_false_drops_the_span_entirely() {
        let recorder = Arc::new(RecordingProcessor::default());
        let policy = SpanExportPolicy {
            span: Some(Arc::new(|_ctx| SpanExportDecision::Emit { emit: false })),
            attribute: None,
        };
        let processor = content_filtering_processor(recorder.clone(), vec![policy]);
        processor.on_end(sample_span(vec![]));
        assert!(recorder.received.lock().unwrap().is_empty());
    }

    #[test]
    fn two_policies_compose_in_declaration_order() {
        let recorder = Arc::new(RecordingProcessor::default());
        // First policy redacts inputs only; second redacts outputs only. Together every content
        // attribute is gone.
        let first = SpanExportPolicy {
            span: Some(Arc::new(|_ctx| SpanExportDecision::Redact {
                inputs: true,
                outputs: false,
            })),
            attribute: None,
        };
        let second = SpanExportPolicy {
            span: Some(Arc::new(|_ctx| SpanExportDecision::Redact {
                inputs: false,
                outputs: true,
            })),
            attribute: None,
        };
        let processor = content_filtering_processor(recorder.clone(), vec![first, second]);
        let span = sample_span(vec![
            KeyValue::new("ai.prompt", "input"),
            KeyValue::new("ai.response.text", "output"),
        ]);
        processor.on_end(span);
        let received = recorder.received.lock().unwrap();
        let attrs = &received[0].attributes;
        assert!(!attrs.iter().any(|kv| kv.key.as_str() == "ai.prompt"));
        assert!(!attrs.iter().any(|kv| kv.key.as_str() == "ai.response.text"));
    }
}
