//! 1:1 ports of eve's `tracing/otel-registration.scenario.test.ts`.
//!
//! Registration takes the process-global tracer provider, so the cases share one lock and run one
//! at a time. eve's string samplers read `OTEL_TRACES_SAMPLER_ARG`; adam's samplers are typed, so
//! the ratio case declares its `0` ratio directly.
//!
//! Not portable, by design of `otel_registration.rs` (see its module docs):
//! - "keeps logger-to-span error details behind the active output policy": adam logs through
//!   `tracing`, which has no bridge that records errors on the active OTel span.
//! - "delegates an authored tracer cached before registration": Rust's `global::tracer` hands back
//!   a tracer bound to the provider of the moment, with no proxy that could later delegate.
//! - "fails without replacing another runtime's global propagator" and "leaves an existing tracer
//!   provider untouched when registration fails": adam does not port eve's ownership proof.
//! - "flushes and shuts down the registered meter provider" and "disables declared
//!   instrumentations at shutdown": adam's pipeline declares neither metric readers nor
//!   instrumentations.

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_tracing::agent_span_contract::{AgentSamplingAttributeValue, AgentSamplingOperation};
use adam_tracing::otel_declaration::{OtelPipeline, Sampler};
use adam_tracing::otel_registration::register_otel_pipeline;
use opentelemetry::trace::{
    Link, SamplingDecision, SamplingResult, SpanKind, TraceId, TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, ShouldSample, SimpleSpanProcessor, Span, SpanData, SpanProcessor,
};

static GLOBAL_PROVIDER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn decision(sampled: bool) -> SamplingResult {
    SamplingResult {
        decision: if sampled {
            SamplingDecision::RecordAndSample
        } else {
            SamplingDecision::Drop
        },
        attributes: Vec::new(),
        trace_state: TraceState::default(),
    }
}

fn pipeline(sampler: Option<Sampler>, processors: Vec<Arc<dyn SpanProcessor>>) -> OtelPipeline {
    let mut pipeline = OtelPipeline::default();
    pipeline.sampler = sampler;
    pipeline.span_processors = processors;
    pipeline
}

fn names(exporter: &InMemorySpanExporter) -> Vec<String> {
    exporter
        .get_finished_spans()
        .expect("finished spans")
        .iter()
        .map(|span| span.name.to_string())
        .collect()
}

#[derive(Clone, Debug)]
struct ActivationSampler;

impl ShouldSample for ActivationSampler {
    fn should_sample(
        &self,
        _parent_context: Option<&Context>,
        _trace_id: TraceId,
        name: &str,
        _span_kind: &SpanKind,
        attributes: &[KeyValue],
        _links: &[Link],
    ) -> SamplingResult {
        let conversation = attributes
            .iter()
            .find(|kv| kv.key.as_str() == "gen_ai.conversation.id")
            .map(|kv| kv.value.to_string());
        decision(name == "invoke_agent researcher" && conversation.as_deref() == Some("session-1"))
    }
}

#[tokio::test]
async fn samples_using_the_real_activation_name_and_attributes_without_exporting_probes() {
    let _serial = GLOBAL_PROVIDER.lock().await;
    let exporter = InMemorySpanExporter::default();
    let runtime = register_otel_pipeline(
        &pipeline(
            Some(Sampler::Custom(Arc::new(ActivationSampler))),
            vec![Arc::new(SimpleSpanProcessor::new(exporter.clone()))],
        ),
        "researcher",
    );
    let operation = |conversation: &str| AgentSamplingOperation {
        name: "invoke_agent researcher".into(),
        attributes: BTreeMap::from([(
            "gen_ai.conversation.id".to_string(),
            AgentSamplingAttributeValue::String(conversation.into()),
        )]),
    };
    assert!(runtime.samples_trace(&"a".repeat(32), Some(&operation("session-1"))));
    assert!(!runtime.samples_trace(&"b".repeat(32), Some(&operation("other"))));

    let tracer = runtime.tracer("eve.agent", "test");
    let mut span = tracer
        .span_builder("invoke_agent researcher")
        .with_attributes(vec![KeyValue::new("gen_ai.conversation.id", "session-1")])
        .start_with_context(&tracer, &Context::new());
    opentelemetry::trace::Span::end(&mut span);
    runtime.force_flush().await.expect("flush");
    assert_eq!(names(&exporter), vec!["invoke_agent researcher"]);
    runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn honors_the_configured_root_ratio() {
    let _serial = GLOBAL_PROVIDER.lock().await;
    for sampler in [
        Sampler::TraceIdRatio(0.0),
        Sampler::ParentBased(Box::new(Sampler::TraceIdRatio(0.0))),
    ] {
        let runtime = register_otel_pipeline(&pipeline(Some(sampler), Vec::new()), "test");
        let operation = AgentSamplingOperation {
            name: "invoke_agent test".into(),
            attributes: BTreeMap::new(),
        };
        assert!(!runtime.samples_trace(&"a".repeat(32), Some(&operation)));
        runtime.shutdown().await.expect("shutdown");
    }
}

#[tokio::test]
async fn verifies_tracer_ownership_when_the_sampler_records_nothing() {
    let _serial = GLOBAL_PROVIDER.lock().await;
    let runtime =
        register_otel_pipeline(&pipeline(Some(Sampler::AlwaysOff), Vec::new()), "weather");
    runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn reports_the_installed_samplers_verdict_for_pre_allocated_trace_ids() {
    let _serial = GLOBAL_PROVIDER.lock().await;
    let runtime =
        register_otel_pipeline(&pipeline(Some(Sampler::AlwaysOff), Vec::new()), "weather");
    let trace_id = runtime.id_generator.generate_trace_id();
    assert!(!runtime.samples_trace(&trace_id, None));
    runtime.shutdown().await.expect("shutdown");
}

#[derive(Clone, Debug, Default)]
struct PrefixSampler {
    seen: Arc<Mutex<Vec<String>>>,
}

impl ShouldSample for PrefixSampler {
    fn should_sample(
        &self,
        _parent_context: Option<&Context>,
        trace_id: TraceId,
        _name: &str,
        _span_kind: &SpanKind,
        _attributes: &[KeyValue],
        _links: &[Link],
    ) -> SamplingResult {
        let trace_id = trace_id.to_string();
        let sampled = trace_id.starts_with('a');
        self.seen.lock().unwrap().push(trace_id);
        decision(sampled)
    }
}

#[tokio::test]
async fn passes_the_pre_allocated_trace_id_to_a_custom_sampler_without_exporting_the_probe() {
    let _serial = GLOBAL_PROVIDER.lock().await;
    let sampler = PrefixSampler::default();
    let exporter = InMemorySpanExporter::default();
    let runtime = register_otel_pipeline(
        &pipeline(
            Some(Sampler::Custom(Arc::new(sampler.clone()))),
            vec![Arc::new(SimpleSpanProcessor::new(exporter.clone()))],
        ),
        "weather",
    );

    assert!(runtime.samples_trace(&"a".repeat(32), None));
    assert!(!runtime.samples_trace(&"b".repeat(32), None));
    let seen = sampler.seen.lock().unwrap().clone();
    assert!(seen.contains(&"a".repeat(32)), "{seen:?}");
    assert!(seen.contains(&"b".repeat(32)), "{seen:?}");

    runtime.force_flush().await.expect("flush");
    assert!(names(&exporter).is_empty());
    runtime.shutdown().await.expect("shutdown");
}

/// eve's `vi.spyOn(processor, "shutdown")` over a `SimpleSpanProcessor`.
#[derive(Debug)]
struct CountingShutdown {
    inner: SimpleSpanProcessor<InMemorySpanExporter>,
    shutdowns: Arc<AtomicUsize>,
}

impl SpanProcessor for CountingShutdown {
    fn on_start(&self, span: &mut Span, cx: &Context) {
        self.inner.on_start(span, cx);
    }
    fn on_end(&self, span: SpanData) {
        self.inner.on_end(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }
    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
        self.inner.shutdown_with_timeout(timeout)
    }
}

#[tokio::test]
async fn does_not_export_the_private_registration_span() {
    let _serial = GLOBAL_PROVIDER.lock().await;
    let exporter = InMemorySpanExporter::default();
    let shutdowns = Arc::new(AtomicUsize::new(0));
    let processor = Arc::new(CountingShutdown {
        inner: SimpleSpanProcessor::new(exporter.clone()),
        shutdowns: shutdowns.clone(),
    });
    let runtime = register_otel_pipeline(&pipeline(None, vec![processor.clone()]), "weather");

    let tracer = opentelemetry::global::tracer_provider().tracer("test");
    let mut span = tracer.start("user.work");
    opentelemetry::trace::Span::end(&mut span);
    processor.force_flush().expect("flush");

    assert_eq!(names(&exporter), vec!["user.work"]);
    runtime.shutdown().await.expect("shutdown");
    assert_eq!(shutdowns.load(Ordering::SeqCst), 1);
}
