//! 1:1 ports of eve's `tracing/agent-trace-span-processor.test.ts`. Spans are real SDK spans
//! started under a remote parent carrying the fixture's trace id, so `on_start` sees the live
//! span exactly as the tracer provider hands it over.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry::trace::{
    Span as _, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
    TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracerProvider, Span, SpanData, SpanEvents, SpanProcessor};

use super::AgentTraceSpanProcessor;

#[derive(Debug, Default)]
struct Child {
    started: AtomicUsize,
    ended: Mutex<Vec<SpanData>>,
}

impl SpanProcessor for Child {
    fn on_start(&self, _span: &mut Span, _cx: &Context) {
        self.started.fetch_add(1, Ordering::SeqCst);
    }
    fn on_end(&self, span: SpanData) {
        self.ended.lock().unwrap().push(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

impl Child {
    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }
    fn ended(&self) -> usize {
        self.ended.lock().unwrap().len()
    }
}

#[derive(Debug)]
struct Shared(Arc<AgentTraceSpanProcessor>);

impl SpanProcessor for Shared {
    fn on_start(&self, span: &mut Span, cx: &Context) {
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

/// Fixture trace ids ("trace-1") as 32-hex ids.
fn trace_id(name: &str) -> TraceId {
    let digit = name.chars().last().unwrap_or('0');
    let digit = if digit.is_ascii_digit() { digit } else { 'f' };
    TraceId::from_hex(&digit.to_string().repeat(32)).unwrap()
}

fn hex(name: &str) -> String {
    format!("{:032x}", trace_id(name))
}

struct Harness {
    processor: Arc<AgentTraceSpanProcessor>,
    provider: SdkTracerProvider,
}

impl Harness {
    fn new(children: Vec<Arc<dyn SpanProcessor>>) -> Self {
        let processor = Arc::new(AgentTraceSpanProcessor::new(children));
        let provider = SdkTracerProvider::builder()
            .with_span_processor(Shared(processor.clone()))
            .build();
        Self {
            processor,
            provider,
        }
    }

    /// eve's `span(traceId, attributes, scope)` handed to `onStart`.
    fn start(
        &self,
        trace: &str,
        attributes: &[(&'static str, &'static str)],
        scope: &'static str,
    ) -> opentelemetry_sdk::trace::Span {
        let tracer = self.provider.tracer(scope);
        let parent = Context::new().with_remote_span_context(SpanContext::new(
            trace_id(trace),
            SpanId::from_hex("00000000000000aa").unwrap(),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        ));
        tracer.build_with_context(
            tracer.span_builder("span").with_attributes(
                attributes
                    .iter()
                    .map(|(k, v)| KeyValue::new(*k, *v))
                    .collect::<Vec<_>>(),
            ),
            &parent,
        )
    }

    fn active(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.processor.active_trace_ids().into_iter().collect();
        ids.sort();
        ids
    }
}

/// eve's `span(...)` handed straight to `onEnd` without a start.
fn ended_span(trace: &str, attributes: &[(&'static str, &'static str)]) -> SpanData {
    SpanData {
        span_context: SpanContext::new(
            trace_id(trace),
            SpanId::from_hex("00000000000000bb").unwrap(),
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
        attributes: attributes
            .iter()
            .map(|(k, v)| KeyValue::new(*k, *v))
            .collect(),
        dropped_attributes_count: 0,
        events: SpanEvents::default(),
        links: Default::default(),
        status: Status::Unset,
        instrumentation_scope: opentelemetry::InstrumentationScope::builder("test").build(),
    }
}

const SESSION_1: (&str, &str) = ("gen_ai.conversation.id", "session-1");

#[test]
fn routes_an_agent_trace_and_releases_it_at_session_terminal() {
    let child = Arc::new(Child::default());
    let harness = Harness::new(vec![child.clone()]);
    let mut unrelated = harness.start("unrelated", &[], "test");
    unrelated.end();
    assert_eq!(child.started(), 0);

    let mut turn = harness.start("trace-1", &[SESSION_1], "test");
    let mut user = harness.start("trace-1", &[], "test");
    user.end();
    turn.end();
    assert_eq!(child.started(), 2);
    assert_eq!(child.ended(), 2);

    harness.processor.release_conversation("session-1");
    harness.processor.on_end(ended_span("trace-1", &[]));
    assert_eq!(child.ended(), 2);
}

#[test]
fn reports_open_sessions_so_retention_never_evicts_a_live_trace() {
    let harness = Harness::new(Vec::new());
    assert!(harness.active().is_empty());

    let _one = harness.start("trace-1", &[SESSION_1], "test");
    let _two = harness.start(
        "trace-2",
        &[("gen_ai.conversation.id", "session-2")],
        "test",
    );
    assert_eq!(harness.active(), [hex("trace-1"), hex("trace-2")]);

    assert!(harness.processor.release_conversation("session-1"));
    assert_eq!(harness.active(), [hex("trace-2")]);
}

#[test]
fn releases_every_trace_a_session_owns() {
    let harness = Harness::new(Vec::new());
    let _one = harness.start("trace-1", &[SESSION_1], "test");
    let _two = harness.start("trace-2", &[SESSION_1], "test");
    assert_eq!(harness.active(), [hex("trace-1"), hex("trace-2")]);

    assert!(harness.processor.release_conversation("session-1"));
    assert!(harness.active().is_empty());
}

#[test]
fn reports_no_release_for_a_session_it_never_owned() {
    let processor = AgentTraceSpanProcessor::new(Vec::new());
    assert!(!processor.release_conversation("session-unknown"));
}

#[test]
fn keeps_a_shared_trace_pinned_when_a_subagent_child_finishes_first() {
    let child = Arc::new(Child::default());
    let harness = Harness::new(vec![child.clone()]);
    let _owned = harness.start("trace-1", &[SESSION_1], "test");
    let _delegated = harness.start("trace-1", &[("gen_ai.conversation.id", "child-1")], "test");

    assert!(!harness.processor.release_conversation("child-1"));
    assert_eq!(harness.active(), [hex("trace-1")]);

    // The parent is still writing to the trace the child recorded into.
    let later = ended_span("trace-1", &[SESSION_1]);
    harness.processor.on_end(later.clone());
    assert_eq!(
        child
            .ended
            .lock()
            .unwrap()
            .last()
            .map(|s| s.span_context.clone()),
        Some(later.span_context)
    );

    assert!(harness.processor.release_conversation("session-1"));
    assert!(harness.active().is_empty());
}

#[test]
fn excludes_workflow_instrumentation_from_an_agent_trace() {
    let child = Arc::new(Child::default());
    let harness = Harness::new(vec![child.clone()]);
    let _owner = harness.start("trace-1", &[SESSION_1], "test");

    let mut workflow = harness.start("trace-1", &[], "workflow");
    workflow.end();

    assert_eq!(child.started(), 1);
    assert_eq!(child.ended(), 0);
}

/// Port of eve's `tracing/agent-trace-retention.test.ts` "unpins completed activation traces
/// only after the writer flushes".
#[test]
fn unpins_completed_activation_traces_only_after_the_writer_flushes() {
    let harness = Harness::new(Vec::new());
    let tracer = harness.provider.tracer("test");
    for index in 0..1000_u128 {
        let trace = TraceId::from(index + 1);
        let parent = Context::new().with_remote_span_context(SpanContext::new(
            trace,
            SpanId::from_hex("00000000000000aa").unwrap(),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        ));
        let mut span = tracer.build_with_context(
            tracer
                .span_builder("invoke_agent test")
                .with_attributes(vec![
                    KeyValue::new("gen_ai.conversation.id", "session"),
                    KeyValue::new("agent.turn.id", format!("turn-{index}")),
                    KeyValue::new("gen_ai.operation.name", "invoke_agent"),
                ]),
            &parent,
        );
        span.end();
        assert!(
            harness
                .processor
                .active_trace_ids()
                .contains(&format!("{trace:032x}"))
        );
        SpanProcessor::force_flush(harness.processor.as_ref()).unwrap();
        harness.processor.release_completed_traces();
        assert!(harness.processor.active_trace_ids().is_empty());
    }
}
