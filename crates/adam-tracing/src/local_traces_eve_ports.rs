//! 1:1 ports of eve's `tracing/local-traces.test.ts` (`createLocalTracesProcessor`,
//! `resolveLocalTracesExportPolicy`). The spool writes nothing here: with no `app_root` the
//! processor still tracks which conversation owns which trace, which is what these cases read.
//! The `localTracePolicy` case is covered beside that policy in `adam-instrumentation-runtime`
//! (`the_local_policy_admits_every_trace`: a private session is recorded with full content).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState, Tracer, TracerProvider,
};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracerProvider, Span, SpanData, SpanEvents, SpanProcessor};

use super::*;
use crate::content_span_processor::content_filtering_processor;
use crate::span_export_policy::{SpanExportAttributeValue, SpanExportDecision, SpanExportPolicy};

/// Hands the provider's callbacks to a processor the test keeps a handle on.
#[derive(Debug)]
struct Shared(Arc<RealLocalTracesProcessor>);

impl SpanProcessor for Shared {
    fn on_start(&self, span: &mut Span, cx: &opentelemetry::Context) {
        self.0.on_start(span, cx);
    }
    fn on_end(&self, span: SpanData) {
        self.0.on_end(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

fn spool() -> Arc<RealLocalTracesProcessor> {
    Arc::new(create_local_traces_processor(None, &HashMap::new()))
}

fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn reports_whether_the_released_session_owned_any_traces() {
    let spool = spool();
    let provider = SdkTracerProvider::builder()
        .with_span_processor(Shared(spool.clone()))
        .build();
    let tracer = provider.tracer("test");
    let _span = tracer
        .span_builder("agent.turn")
        .with_attributes(vec![KeyValue::new("gen_ai.conversation.id", "session-one")])
        .start(&tracer);

    // A subagent child owns none, so releasing it leaves the trace pinned.
    assert!(!spool.release_conversation("child-one"));
    assert!(spool.release_conversation("session-one"));
    // Releasing twice is not an error, it just owns nothing the second time.
    assert!(!spool.release_conversation("session-one"));
}

#[test]
fn is_a_span_processor_so_it_composes_wherever_one_goes() {
    let processor: Arc<dyn SpanProcessor> = spool();
    assert!(processor.force_flush().is_ok());
    let local: &dyn LocalTracesProcessor = &*spool();
    assert!(as_local_traces_processor(local.as_any()).is_some());
}

#[test]
fn is_inert_outside_a_development_worker() {
    let processor = spool();
    processor.on_end(SpanData {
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
        name: "agent.turn".into(),
        start_time: std::time::UNIX_EPOCH,
        end_time: std::time::UNIX_EPOCH,
        attributes: vec![KeyValue::new("gen_ai.conversation.id", "session-one")],
        dropped_attributes_count: 0,
        events: SpanEvents::default(),
        links: Default::default(),
        status: Status::Unset,
        instrumentation_scope: opentelemetry::InstrumentationScope::builder("adam").build(),
    });
    assert!(processor.force_flush().is_ok());
    assert!(
        processor
            .shutdown_with_timeout(Duration::from_secs(1))
            .is_ok()
    );
}

fn authored_policy() -> SpanExportPolicy {
    SpanExportPolicy {
        span: Some(Arc::new(|_| SpanExportDecision::Emit { emit: true })),
        attribute: None,
    }
}

fn same_policies(actual: &[SpanExportPolicy], expected: &SpanExportPolicy) -> bool {
    actual.len() == 1
        && match (&actual[0].span, &expected.span) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
}

#[test]
fn preserves_the_authored_policy_by_default() {
    let policy = authored_policy();
    let resolved = resolve_local_traces_export_policy(vec![policy.clone()], &env(&[]));
    assert!(same_policies(&resolved, &policy));
}

#[test]
fn preserves_the_authored_policy_when_eve_traces_content_on() {
    let policy = authored_policy();
    let resolved = resolve_local_traces_export_policy(
        vec![policy.clone()],
        &env(&[("EVE_TRACES_CONTENT", "on")]),
    );
    assert!(same_policies(&resolved, &policy));
}

#[derive(Debug, Default)]
struct Noop;

impl SpanProcessor for Noop {
    fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
    fn on_end(&self, _span: SpanData) {}
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

#[test]
fn prepends_full_redaction_when_eve_traces_content_off() {
    let visible: Arc<Mutex<Option<BTreeMap<String, SpanExportAttributeValue>>>> = Arc::default();
    let seen = visible.clone();
    let policies = resolve_local_traces_export_policy(
        vec![SpanExportPolicy {
            span: Some(Arc::new(move |context| {
                *seen.lock().unwrap() = Some(context.attributes.clone());
                SpanExportDecision::Emit { emit: true }
            })),
            attribute: None,
        }],
        &env(&[("EVE_TRACES_CONTENT", "off")]),
    );

    content_filtering_processor(Arc::new(Noop), policies).on_end(SpanData {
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
        name: "span".into(),
        start_time: std::time::UNIX_EPOCH,
        end_time: std::time::UNIX_EPOCH,
        attributes: vec![
            KeyValue::new("ai.response.text", "private output"),
            KeyValue::new("gen_ai.input.messages", "private input"),
        ],
        dropped_attributes_count: 0,
        events: SpanEvents::default(),
        links: Default::default(),
        status: Status::Unset,
        instrumentation_scope: opentelemetry::InstrumentationScope::builder("adam").build(),
    });

    assert_eq!(visible.lock().unwrap().clone(), Some(BTreeMap::new()));
}
