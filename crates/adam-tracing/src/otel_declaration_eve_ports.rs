//! 1:1 ports of eve's `tracing/otel-declaration.test.ts`.
//!
//! Not ported:
//! - "wraps an exporter in a batching processor, after any declared ones": adam's destinations
//!   take span processors directly (exporters are wrapped once in `exporters.rs`), so there is no
//!   bare `traceExporter` field to batch.
//! - "rejects removed destination content options": eve's removed `recordInputs`/`recordOutputs`
//!   options are a Rust type error here, since `OtelIntegrationOptions` never declared the fields.
//! - "declares the Agent Runs runtime processor": `agentRunsIntegration` is Vercel Agent Runs,
//!   which adam does not have.
//! - "passes declared instrumentations onto the pipeline" and "defaults to undefined
//!   instrumentations when none are declared": Node.js module-patching instrumentations, which the
//!   module docs omit on purpose.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_definitions::Export;
use adam_definitions::instrumentation::InstrumentationExport;
use opentelemetry::KeyValue;
use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState,
};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanEvents, SpanProcessor};

use super::*;
use crate::span_export_policy::{SpanExportAttributeValue, SpanExportDecision, SpanExportPolicy};
use adam_protocol::ChannelAudience;

#[derive(Debug, Default)]
struct NoopProcessor;

impl SpanProcessor for NoopProcessor {
    fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
    fn on_end(&self, _span: SpanData) {}
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

/// Collection only ever moves processors, so a fresh no-op is identity enough.
fn processor() -> Arc<dyn SpanProcessor> {
    Arc::new(NoopProcessor)
}

fn test_span(attributes: &[(&'static str, &'static str)]) -> SpanData {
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
        attributes: attributes
            .iter()
            .map(|(k, v)| KeyValue::new(*k, *v))
            .collect(),
        dropped_attributes_count: 0,
        events: SpanEvents::default(),
        links: Default::default(),
        status: Status::Unset,
        instrumentation_scope: opentelemetry::InstrumentationScope::builder("adam").build(),
    }
}

/// eve's `{ not: "a declaration" }`: an instrumentation export that is neither half.
struct NotADeclaration;

impl InstrumentationExport for NotADeclaration {
    fn name(&self) -> &str {
        "not-a-declaration"
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn integration(export: &Export) -> &OtelIntegration {
    as_otel_integration(export).expect("an otel integration")
}

type Seen = Arc<Mutex<Option<BTreeMap<String, SpanExportAttributeValue>>>>;

fn capturing_policy(seen: &Seen) -> SpanExportPolicy {
    let seen = seen.clone();
    SpanExportPolicy {
        span: Some(Arc::new(move |context| {
            *seen.lock().unwrap() = Some(context.attributes.clone());
            SpanExportDecision::Emit { emit: true }
        })),
        attribute: None,
    }
}

#[test]
fn declares_settings_without_registering_anything() {
    let declaration = otel(OtelOptions {
        sampler: Some(Sampler::AlwaysOn),
        ..Default::default()
    });
    assert!(as_otel_declaration(&declaration).is_some());
    assert!(as_otel_declaration(&Export::Instrumentation(Arc::new(NotADeclaration))).is_none());
}

#[test]
fn passes_declared_processors_through_untouched() {
    let first = processor();
    let export = otel_integration(
        "otel",
        OtelIntegrationOptions {
            span_processors: vec![first.clone()],
            ..Default::default()
        },
    );
    let processors = &integration(&export).options.span_processors;
    assert_eq!(processors.len(), 1);
    assert!(Arc::ptr_eq(&processors[0], &first));
}

#[test]
fn does_not_redact_content_unless_the_export_pipeline_requests_it() {
    let seen: Seen = Arc::default();
    let export = otel_integration(
        "otel",
        OtelIntegrationOptions {
            export_policy: vec![capturing_policy(&seen)],
            span_processors: vec![processor()],
            ..Default::default()
        },
    );
    integration(&export).options.span_processors[0].on_end(test_span(&[
        ("agent.channel.audience", "private"),
        ("gen_ai.input.messages", "private input"),
    ]));
    let visible = seen.lock().unwrap().clone().expect("the policy ran");
    assert_eq!(
        visible.get("gen_ai.input.messages"),
        Some(&SpanExportAttributeValue::String("private input".into()))
    );
}

#[test]
fn runs_export_policy_arrays_in_declaration_order() {
    let seen: Seen = Arc::default();
    let export = otel_integration(
        "otel",
        OtelIntegrationOptions {
            export_policy: vec![
                SpanExportPolicy {
                    span: Some(Arc::new(|context| {
                        if context.audience == ChannelAudience::Public {
                            SpanExportDecision::Emit { emit: true }
                        } else {
                            SpanExportDecision::Redact {
                                inputs: true,
                                outputs: false,
                            }
                        }
                    })),
                    attribute: None,
                },
                capturing_policy(&seen),
            ],
            span_processors: vec![processor()],
            ..Default::default()
        },
    );
    integration(&export).options.span_processors[0].on_end(test_span(&[
        ("agent.channel.audience", "private"),
        ("gen_ai.input.messages", "private input"),
    ]));
    let visible = seen.lock().unwrap().clone().expect("the second policy ran");
    assert_eq!(
        visible,
        BTreeMap::from([(
            "agent.channel.audience".to_string(),
            SpanExportAttributeValue::String("private".into())
        )])
    );
}

#[test]
fn reports_nothing_declared_when_nothing_did() {
    assert!(!collect_otel_pipeline(&[]).unwrap().declared);
    assert!(
        !collect_otel_pipeline(&[Export::Instrumentation(Arc::new(NotADeclaration))])
            .unwrap()
            .declared
    );
}

#[test]
fn concatenates_destinations_in_declaration_order() {
    let (first, second, third) = (processor(), processor(), processor());
    let collected = collect_otel_pipeline(&[
        otel_integration(
            "a",
            OtelIntegrationOptions {
                span_processors: vec![first.clone(), second.clone()],
                ..Default::default()
            },
        ),
        otel_integration(
            "b",
            OtelIntegrationOptions {
                span_processors: vec![third.clone()],
                ..Default::default()
            },
        ),
        otel(OtelOptions::default()),
    ])
    .unwrap();
    assert!(collected.declared);
    let processors = &collected.pipeline.span_processors;
    assert_eq!(processors.len(), 3);
    for (actual, expected) in processors.iter().zip([&first, &second, &third]) {
        assert!(Arc::ptr_eq(actual, expected));
    }
}

#[test]
fn is_declared_by_a_destination_alone_with_no_otel_beside_it() {
    let collected = collect_otel_pipeline(&[otel_integration(
        "otel",
        OtelIntegrationOptions {
            span_processors: vec![processor()],
            ..Default::default()
        },
    )])
    .unwrap();
    assert!(collected.declared);
    let settings = &collected.settings;
    assert_eq!(settings.function_id, None);
    assert!(settings.record_inputs);
    assert!(settings.record_outputs);
    assert!(!settings.trace_channel_requests);
}

#[test]
fn carries_the_singletons_onto_the_pipeline_and_the_rest_onto_the_settings() {
    // eve's `propagators` has no adam counterpart (adam always propagates W3C trace context).
    let collected = collect_otel_pipeline(&[otel(OtelOptions {
        function_id: Some("weather".into()),
        resource: BTreeMap::from([(
            "service.version".to_string(),
            ResourceAttributeValue::String("abc".into()),
        )]),
        sampler: Some(Sampler::AlwaysOn),
        trace_channel_requests: true,
        ..Default::default()
    })])
    .unwrap();
    assert_eq!(
        collected.pipeline.resource,
        BTreeMap::from([(
            "service.version".to_string(),
            ResourceAttributeValue::String("abc".into())
        )])
    );
    assert!(matches!(
        collected.pipeline.sampler,
        Some(Sampler::AlwaysOn)
    ));
    let settings = &collected.settings;
    assert_eq!(settings.function_id.as_deref(), Some("weather"));
    // Nothing declared a destination, so nothing consumes content.
    assert!(!settings.record_inputs);
    assert!(!settings.record_outputs);
    assert!(settings.trace_channel_requests);
}

#[test]
fn captures_complete_spans_whenever_a_destination_is_declared() {
    let collected =
        collect_otel_pipeline(&[otel_integration("otel", OtelIntegrationOptions::default())])
            .unwrap();
    assert!(collected.settings.record_inputs);
    assert!(collected.settings.record_outputs);
}

#[test]
fn refuses_a_second_otel_rather_than_picking_one() {
    let error = collect_otel_pipeline(&[
        otel(OtelOptions {
            sampler: Some(Sampler::AlwaysOn),
            ..Default::default()
        }),
        otel(OtelOptions {
            sampler: Some(Sampler::AlwaysOff),
            ..Default::default()
        }),
    ])
    .err()
    .expect("a boot error");
    assert!(
        error.contains("declares `otel()` more than once"),
        "{error}"
    );
}
