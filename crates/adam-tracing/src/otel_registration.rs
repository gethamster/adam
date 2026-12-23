//! Builds the process's one OpenTelemetry tracer provider from a merged declaration
//! (`tracing/otel-registration.ts`).
//!
//! eve additionally proves ownership of the global tracer provider and propagator slots after
//! calling `@vercel/otel`'s `registerOTel` (a JS/Node-ecosystem concern: some other npm package
//! sharing the same process might have already registered a competing global). adam is a single
//! self-contained Rust binary with no equivalent third-party-registration hazard, so that
//! ownership-proving/rollback dance
//! (`globalTracerUses`/`RegistrationMarkerPropagator`/`rollbackRegistration`) is intentionally not
//! ported; [`opentelemetry::global::set_tracer_provider`] simply takes the slot, matching every
//! other Rust OTel integration.
//!
//! [`PrivateSpanFilteringProcessor`] *is* ported in full: it keeps eve's ownership check
//! (replay deduplication, parent-before-child ordering) out of every authored destination
//! regardless of which language runtime observes the spans.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry::trace::{Span as _, SpanKind, Tracer};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::resource::TelemetryResourceDetector;
use opentelemetry_sdk::trace::{
    SdkTracerProvider, ShouldSample, Span, SpanData, SpanLimits, SpanProcessor,
};

use crate::agent_span_contract::{
    AgentSamplingAttributeValue, AgentSamplingOperation, agent_invocation_span_name,
};
use crate::agent_span_id_generator::AgentSpanIdGenerator;
use crate::otel_declaration::{OtelPipeline, Sampler};

const REPLAY_DEDUPLICATION_LIMIT: usize = 100_000;
const PENDING_CHILD_SPAN_LIMIT: usize = 10_000;

/// Owns an `Arc<dyn SpanProcessor>` so it can be handed to
/// `SdkTracerProviderBuilder::with_span_processor`, which takes ownership of a concrete type.
#[derive(Debug)]
struct ArcSpanProcessor(Arc<dyn SpanProcessor>);

impl SpanProcessor for ArcSpanProcessor {
    fn on_start(&self, span: &mut Span, cx: &opentelemetry::Context) {
        self.0.on_start(span, cx);
    }
    fn on_end(&self, span: SpanData) {
        self.0.on_end(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }
    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }
}

fn span_identity(span: &SpanData) -> String {
    format!(
        "{}:{}",
        span.span_context.trace_id(),
        span.span_context.span_id()
    )
}

fn parent_identity(span: &SpanData) -> Option<String> {
    if span.parent_span_id == opentelemetry::trace::SpanId::INVALID {
        return None;
    }
    Some(format!(
        "{}:{}",
        span.span_context.trace_id(),
        span.parent_span_id
    ))
}

/// An insertion-ordered, bounded identity set: `order` and `set` are always kept in sync, and
/// tracking both is what lets [`BoundedIdentitySet::add`] evict the oldest entry in O(1) once the
/// bound is reached.
#[derive(Default)]
struct BoundedIdentitySet {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl BoundedIdentitySet {
    fn contains(&self, value: &str) -> bool {
        self.set.contains(value)
    }

    fn add(&mut self, value: String) {
        if self.set.len() >= REPLAY_DEDUPLICATION_LIMIT
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&oldest);
        }
        if self.set.insert(value.clone()) {
            self.order.push_back(value);
        }
    }
}

struct FilterState {
    ended_spans: BoundedIdentitySet,
    started_spans: BoundedIdentitySet,
    forwarded_spans: BoundedIdentitySet,
    pending_by_parent: HashMap<String, Vec<SpanData>>,
    pending_order: VecDeque<String>,
    pending_span_count: usize,
}

/// Keeps eve's ownership check out of every authored destination: buffers a child span until its
/// parent has been forwarded (so destinations that assume parent-before-child ordering never see
/// otherwise), and drops a span this process has already forwarded once (replay deduplication),
/// bounded so neither set grows without bound (`PrivateSpanFilteringProcessor`).
pub struct PrivateSpanFilteringProcessor {
    processors: Vec<Arc<dyn SpanProcessor>>,
    state: Mutex<FilterState>,
}

impl std::fmt::Debug for PrivateSpanFilteringProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrivateSpanFilteringProcessor")
            .finish_non_exhaustive()
    }
}

impl PrivateSpanFilteringProcessor {
    pub fn new(processors: Vec<Arc<dyn SpanProcessor>>) -> Self {
        Self {
            processors,
            state: Mutex::new(FilterState {
                ended_spans: BoundedIdentitySet::default(),
                started_spans: BoundedIdentitySet::default(),
                forwarded_spans: BoundedIdentitySet::default(),
                pending_by_parent: HashMap::new(),
                pending_order: VecDeque::new(),
                pending_span_count: 0,
            }),
        }
    }

    /// Forwards one span to every downstream processor and releases any children buffered on it,
    /// which may themselves release further descendants. `state` is already locked by the caller.
    fn forward_locked(&self, state: &mut FilterState, span: SpanData, identity: String) {
        for processor in &self.processors {
            processor.on_end(span.clone());
        }
        state.forwarded_spans.add(identity.clone());
        self.release_children_locked(state, &identity);
    }

    fn release_children_locked(&self, state: &mut FilterState, parent: &str) {
        let Some(children) = state.pending_by_parent.remove(parent) else {
            return;
        };
        state.pending_span_count -= children.len();
        state.pending_order.retain(|p| p != parent);
        for child in children {
            let identity = span_identity(&child);
            for processor in &self.processors {
                processor.on_end(child.clone());
            }
            state.forwarded_spans.add(identity.clone());
            self.release_children_locked(state, &identity);
        }
    }

    fn release_oldest_pending_parent(&self, state: &mut FilterState) {
        if let Some(parent) = state.pending_order.pop_front() {
            self.release_children_locked(state, &parent);
        }
    }

    fn drain_pending_spans(&self) {
        let mut state = self.state.lock().expect("not poisoned");
        while !state.pending_by_parent.is_empty() {
            self.release_oldest_pending_parent(&mut state);
        }
    }
}

impl SpanProcessor for PrivateSpanFilteringProcessor {
    fn on_start(&self, span: &mut Span, parent_context: &opentelemetry::Context) {
        // eve's `spanIdentity(span)`: the starting span's own trace and span ids. (Reading the
        // trace id from `parent_context` gave a root span the invalid trace id, so its children
        // never waited for it.)
        let identity = format!(
            "{}:{}",
            span.span_context().trace_id(),
            span.span_context().span_id()
        );
        {
            let mut state = self.state.lock().expect("not poisoned");
            state.started_spans.add(identity);
        }
        for processor in &self.processors {
            processor.on_start(span, parent_context);
        }
    }

    fn on_end(&self, span: SpanData) {
        // A sampler probe is not work: it exists only so `samples_trace` can ask the installed
        // sampler about one trace id, and no destination should ever see it.
        if span
            .attributes
            .iter()
            .any(|kv| kv.key.as_str() == SAMPLER_PROBE_ATTRIBUTE)
        {
            return;
        }
        let identity = span_identity(&span);
        let mut state = self.state.lock().expect("not poisoned");
        if state.ended_spans.contains(&identity) {
            return;
        }
        state.ended_spans.add(identity.clone());

        if let Some(parent) = parent_identity(&span) {
            let parent_started = state.started_spans.contains(&parent);
            let parent_forwarded = state.forwarded_spans.contains(&parent);
            if parent_started && !parent_forwarded {
                state
                    .pending_by_parent
                    .entry(parent.clone())
                    .or_default()
                    .push(span);
                if !state.pending_order.contains(&parent) {
                    state.pending_order.push_back(parent);
                }
                state.pending_span_count += 1;
                if state.pending_span_count > PENDING_CHILD_SPAN_LIMIT {
                    self.release_oldest_pending_parent(&mut state);
                }
                return;
            }
        }
        self.forward_locked(&mut state, span, identity);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.drain_pending_spans();
        // Every destination gets its spans, also after another one failed.
        self.processors
            .iter()
            .map(|processor| processor.force_flush())
            .fold(Ok(()), OTelSdkResult::and)
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.drain_pending_spans();
        self.processors
            .iter()
            .map(|processor| processor.shutdown_with_timeout(timeout))
            .fold(Ok(()), OTelSdkResult::and)
    }

    // `register_otel_pipeline` hands the resource to the destinations itself.
    fn set_resource(&mut self, _resource: &Resource) {}
}

/// A declared sampler as the SDK's `ShouldSample`, shared so an authored sampler keeps its
/// identity (and any state it records) inside the provider.
#[derive(Clone, Debug)]
struct SharedSampler(Arc<dyn ShouldSample>);

impl ShouldSample for SharedSampler {
    fn should_sample(
        &self,
        parent_context: Option<&opentelemetry::Context>,
        trace_id: opentelemetry::trace::TraceId,
        name: &str,
        span_kind: &SpanKind,
        attributes: &[opentelemetry::KeyValue],
        links: &[opentelemetry::trace::Link],
    ) -> opentelemetry::trace::SamplingResult {
        self.0
            .should_sample(parent_context, trace_id, name, span_kind, attributes, links)
    }
}

fn to_sdk_sampler(sampler: &Sampler) -> SharedSampler {
    use opentelemetry_sdk::trace::Sampler as Sdk;
    SharedSampler(match sampler {
        Sampler::AlwaysOn => Arc::new(Sdk::AlwaysOn),
        Sampler::AlwaysOff => Arc::new(Sdk::AlwaysOff),
        Sampler::TraceIdRatio(ratio) => Arc::new(Sdk::TraceIdRatioBased(*ratio)),
        Sampler::ParentBased(inner) => Arc::new(Sdk::ParentBased(Box::new(to_sdk_sampler(inner)))),
        Sampler::Custom(custom) => custom.clone(),
    })
}

/// How long an agent step waits for its spans to be sent. Sending continues after it.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Lifecycle retained from the provider that owns every destination (`RegisteredOtelPipeline`).
pub struct RegisteredOtelPipeline {
    provider: SdkTracerProvider,
    pub id_generator: Arc<AgentSpanIdGenerator>,
}

impl RegisteredOtelPipeline {
    pub async fn force_flush(&self) -> OTelSdkResult {
        self.drain(SdkTracerProvider::force_flush).await
    }

    pub async fn shutdown(&self) -> OTelSdkResult {
        self.drain(SdkTracerProvider::shutdown).await
    }

    /// The SDK blocks its thread until the batch task answers. On a runtime worker that can block
    /// the very thread the batch task waits for, so it runs on a blocking thread.
    async fn drain(&self, drain: fn(&SdkTracerProvider) -> OTelSdkResult) -> OTelSdkResult {
        let provider = self.provider.clone();
        let drained = tokio::task::spawn_blocking(move || drain(&provider));
        match tokio::time::timeout(DRAIN_TIMEOUT, drained).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(OTelSdkError::InternalFailure(error.to_string())),
            Err(_) => Err(OTelSdkError::Timeout(DRAIN_TIMEOUT)),
        }
    }

    /// A tracer from this process's own provider (`trace.getTracer("eve.agent", version)`).
    ///
    /// The global tracer provider hands back a `BoxedTracer`; the agent span instrumentation in
    /// this crate needs the concrete [`opentelemetry_sdk::trace::SdkTracer`] (its span builder
    /// takes an explicit span id), so the registered pipeline exposes its own.
    pub fn tracer(&self, name: &'static str, version: &str) -> opentelemetry_sdk::trace::SdkTracer {
        opentelemetry::trace::TracerProvider::tracer_with_scope(
            &self.provider,
            opentelemetry::InstrumentationScope::builder(name)
                .with_version(version.to_string())
                .build(),
        )
    }

    /// Whether the installed sampler would record a trace with this id (`samplesTrace`).
    pub fn samples_trace(
        &self,
        trace_id: &str,
        operation: Option<&AgentSamplingOperation>,
    ) -> bool {
        sampler_admits_trace(&self.provider, &self.id_generator, trace_id, operation)
    }
}

/// Marks the throwaway span `sampler_admits_trace` opens to ask the installed sampler about a
/// trace id. The probe never represents real work, so the outermost processor drops it instead of
/// forwarding it to a destination (eve calls the sampler's `shouldSample` directly; the Rust SDK
/// keeps the sampler private to the provider, so a probe span is the only way to ask).
pub const SAMPLER_PROBE_ATTRIBUTE: &str = "eve.internal.sampler_probe";

fn sampler_admits_trace(
    provider: &SdkTracerProvider,
    id_generator: &AgentSpanIdGenerator,
    trace_id: &str,
    operation: Option<&AgentSamplingOperation>,
) -> bool {
    let default_name;
    let name = match operation {
        Some(operation) => operation.name.as_str(),
        None => {
            default_name = agent_invocation_span_name(None);
            default_name.as_str()
        }
    };
    // The sampler sees the activation's real name and attributes (eve's `shouldSample(ctx,
    // traceId, operation.name, INTERNAL, operation.attributes)`); the probe marker goes last so an
    // attribute-driven sampler reads the operation's own attributes first.
    let mut attributes: Vec<opentelemetry::KeyValue> = operation
        .map(|operation| {
            operation
                .attributes
                .iter()
                .map(|(key, value)| match value {
                    AgentSamplingAttributeValue::String(value) => {
                        opentelemetry::KeyValue::new(key.clone(), value.clone())
                    }
                    AgentSamplingAttributeValue::Int(value) => {
                        opentelemetry::KeyValue::new(key.clone(), *value)
                    }
                    AgentSamplingAttributeValue::Bool(value) => {
                        opentelemetry::KeyValue::new(key.clone(), *value)
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    attributes.push(opentelemetry::KeyValue::new(SAMPLER_PROBE_ATTRIBUTE, true));
    let tracer = opentelemetry::trace::TracerProvider::tracer(provider, "eve.registration");
    let probe = id_generator.with_trace_id(trace_id, || {
        tracer
            .span_builder(name.to_string())
            .with_kind(SpanKind::Internal)
            .with_attributes(attributes)
            .start(&tracer)
    });
    probe.span_context().is_sampled()
}

/// Builds the process's one OpenTelemetry tracer provider from a merged declaration
/// (`registerOtelPipeline`).
///
/// `service.name` is the one in an authored `otel()` resource, then `agent_name`. The sampler, span
/// limits and resource are always set here, because the SDK otherwise takes them from `OTEL_*`
/// variables, and only the app configures its telemetry.
pub fn register_otel_pipeline(pipeline: &OtelPipeline, agent_name: &str) -> RegisteredOtelPipeline {
    let id_generator = Arc::new(AgentSpanIdGenerator::new());

    let default_sampler = Sampler::ParentBased(Box::new(Sampler::AlwaysOn));
    let mut builder = SdkTracerProvider::builder()
        .with_sampler(to_sdk_sampler(
            pipeline.sampler.as_ref().unwrap_or(&default_sampler),
        ))
        .with_span_limits(SpanLimits::default());
    let mut resource_builder = Resource::builder_empty()
        .with_detector(Box::new(TelemetryResourceDetector))
        .with_service_name(agent_name.to_string());
    for (key, value) in &pipeline.resource {
        resource_builder = resource_builder.with_attribute(match value {
            crate::otel_declaration::ResourceAttributeValue::String(s) => {
                opentelemetry::KeyValue::new(key.clone(), s.clone())
            }
            crate::otel_declaration::ResourceAttributeValue::Int(i) => {
                opentelemetry::KeyValue::new(key.clone(), *i)
            }
            crate::otel_declaration::ResourceAttributeValue::Bool(b) => {
                opentelemetry::KeyValue::new(key.clone(), *b)
            }
        });
    }
    let resource = resource_builder.build();
    for target in &pipeline.resource_targets {
        target.apply(&resource);
    }
    builder = builder.with_resource(resource);

    let filtering = Arc::new(PrivateSpanFilteringProcessor::new(
        pipeline.span_processors.clone(),
    ));
    builder = builder.with_span_processor(ArcSpanProcessor(filtering));

    let provider = builder
        .with_id_generator(CloneableIdGenerator(id_generator.clone()))
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());

    RegisteredOtelPipeline {
        provider,
        id_generator,
    }
}

/// `IdGenerator` requires `'static`, so the provider owns a cheap `Arc`-wrapping delegate rather
/// than the `AgentSpanIdGenerator` itself, which the caller also keeps a handle to (for
/// `with_trace_id`/`with_span_id` priming from outside the provider).
#[derive(Debug)]
struct CloneableIdGenerator(Arc<AgentSpanIdGenerator>);

impl opentelemetry_sdk::trace::IdGenerator for CloneableIdGenerator {
    fn new_trace_id(&self) -> opentelemetry::trace::TraceId {
        opentelemetry_sdk::trace::IdGenerator::new_trace_id(self.0.as_ref())
    }
    fn new_span_id(&self) -> opentelemetry::trace::SpanId {
        opentelemetry_sdk::trace::IdGenerator::new_span_id(self.0.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};
    use opentelemetry_sdk::trace::SpanEvents;
    use std::sync::Mutex as StdMutex;

    fn span_with_parent(trace_id: &str, span_id: &str, parent_span_id: &str) -> SpanData {
        SpanData {
            span_context: SpanContext::new(
                TraceId::from_hex(trace_id).unwrap(),
                SpanId::from_hex(span_id).unwrap(),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            ),
            parent_span_id: SpanId::from_hex(parent_span_id).unwrap(),
            parent_span_is_remote: false,
            span_kind: opentelemetry::trace::SpanKind::Internal,
            name: "span".into(),
            start_time: std::time::UNIX_EPOCH,
            end_time: std::time::UNIX_EPOCH,
            attributes: Vec::new(),
            dropped_attributes_count: 0,
            events: SpanEvents::default(),
            links: Default::default(),
            status: opentelemetry::trace::Status::Unset,
            instrumentation_scope: opentelemetry::InstrumentationScope::builder("adam").build(),
        }
    }

    #[derive(Debug, Default)]
    struct RecordingProcessor {
        order: StdMutex<Vec<String>>,
    }

    impl SpanProcessor for RecordingProcessor {
        fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
        fn on_end(&self, span: SpanData) {
            self.order.lock().unwrap().push(span.name.to_string());
        }
        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
        fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
            Ok(())
        }
    }

    #[test]
    fn duplicate_end_of_the_same_span_is_forwarded_once() {
        let recorder = Arc::new(RecordingProcessor::default());
        let processor = PrivateSpanFilteringProcessor::new(vec![recorder.clone()]);
        let trace_id = "a".repeat(32);
        let span = span_with_parent(&trace_id, &"1".repeat(16), &"0".repeat(16));
        processor.on_end(span.clone());
        processor.on_end(span);
        assert_eq!(recorder.order.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_child_whose_started_parent_has_not_ended_is_buffered_until_flush() {
        let recorder = Arc::new(RecordingProcessor::default());
        let processor = PrivateSpanFilteringProcessor::new(vec![recorder.clone()]);
        let trace_id = "b".repeat(32);
        let parent_span_id = "1".repeat(16);

        // Mark the parent as started without ending it, matching eve's own started-set check.
        // (Driving a real `on_start` needs a live `Tracer`-issued `Span`, which this unit test
        // does not construct; the processor's own state is the thing under test here.)
        {
            let mut state = processor.state.lock().unwrap();
            state
                .started_spans
                .add(format!("{trace_id}:{parent_span_id}"));
        }
        let child = span_with_parent(&trace_id, &"2".repeat(16), &parent_span_id);
        processor.on_end(child);
        assert!(recorder.order.lock().unwrap().is_empty());

        processor.force_flush().unwrap();
        assert_eq!(recorder.order.lock().unwrap().len(), 1);
    }
}

/// 1:1 ports of eve's `tracing/otel-registration.test.ts` over real SDK spans: the filtering
/// processor is installed on a tracer provider and spans are started and ended through it.
///
/// Adapted, not ported: "maps eve's option names onto the ones @vercel/otel accepts", "omits
/// the sampler entirely rather than passing undefined" and "passes Vercel's automatic processor
/// through" configure `@vercel/otel`; "filters the private registration span from authored
/// processors" and "throws when the registration never reached a processor" belong to eve's
/// global-slot ownership proof, which this module documents as not ported; "exports only the
/// first terminal across replayed runtime registrations" relies on a process-global
/// deduplication set shared by several registrations, where adam registers one provider per
/// process and deduplicates per registration (`duplicate_end_of_the_same_span_is_forwarded_once`).
#[cfg(test)]
mod eve_ports {
    use super::*;
    use opentelemetry::trace::{SpanContext, TraceContextExt};
    use std::sync::Mutex as StdMutex;

    /// A downstream destination that logs `end:<name>`, `flush` and `shutdown` in call order.
    #[derive(Debug, Default)]
    struct Downstream {
        log: StdMutex<Vec<String>>,
    }

    impl Downstream {
        fn log(&self) -> Vec<String> {
            self.log.lock().unwrap().clone()
        }

        fn ended(&self) -> Vec<String> {
            self.log()
                .into_iter()
                .filter(|entry| entry.starts_with("end:"))
                .collect()
        }
    }

    impl SpanProcessor for Downstream {
        fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
        fn on_end(&self, span: SpanData) {
            self.log.lock().unwrap().push(format!("end:{}", span.name));
        }
        fn force_flush(&self) -> OTelSdkResult {
            self.log.lock().unwrap().push("flush".into());
            Ok(())
        }
        fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
            self.log.lock().unwrap().push("shutdown".into());
            Ok(())
        }
    }

    struct Pipeline {
        processor: Arc<PrivateSpanFilteringProcessor>,
        tracer: opentelemetry_sdk::trace::SdkTracer,
        _provider: SdkTracerProvider,
    }

    fn pipeline(downstream: Vec<Arc<Downstream>>) -> Pipeline {
        let processor = Arc::new(PrivateSpanFilteringProcessor::new(
            downstream
                .into_iter()
                .map(|d| d as Arc<dyn SpanProcessor>)
                .collect(),
        ));
        let provider = SdkTracerProvider::builder()
            .with_span_processor(ArcSpanProcessor(
                Arc::clone(&processor) as Arc<dyn SpanProcessor>
            ))
            .build();
        let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, "eve-ports");
        Pipeline {
            processor,
            tracer,
            _provider: provider,
        }
    }

    impl Pipeline {
        fn start(&self, name: &'static str) -> opentelemetry_sdk::trace::Span {
            self.tracer
                .start_with_context(name, &opentelemetry::Context::new())
        }

        fn start_child(
            &self,
            name: &'static str,
            parent: &SpanContext,
        ) -> opentelemetry_sdk::trace::Span {
            self.tracer.start_with_context(
                name,
                &opentelemetry::Context::new().with_remote_span_context(parent.clone()),
            )
        }
    }

    #[test]
    fn exports_a_unique_span_to_every_concrete_destination() {
        let first = Arc::new(Downstream::default());
        let second = Arc::new(Downstream::default());
        let pipeline = pipeline(vec![Arc::clone(&first), Arc::clone(&second)]);
        pipeline.start("first").end();
        assert_eq!(first.ended(), ["end:first"]);
        assert_eq!(second.ended(), ["end:first"]);
    }

    #[test]
    fn holds_a_physical_child_until_its_started_parent_completes() {
        let downstream = Arc::new(Downstream::default());
        let pipeline = pipeline(vec![Arc::clone(&downstream)]);
        let mut parent = pipeline.start("parent");
        let mut child = pipeline.start_child("child", parent.span_context());
        child.end();
        assert!(downstream.ended().is_empty());

        parent.end();
        assert_eq!(downstream.ended(), ["end:parent", "end:child"]);
    }

    #[test]
    fn drains_held_children_on_flush_when_their_parent_never_ends() {
        let downstream = Arc::new(Downstream::default());
        let pipeline = pipeline(vec![Arc::clone(&downstream)]);
        let parent = pipeline.start("parent");
        let mut child = pipeline.start_child("child", parent.span_context());
        child.end();
        assert!(downstream.ended().is_empty());

        pipeline.processor.force_flush().unwrap();
        assert_eq!(downstream.log(), ["end:child", "flush"]);
        drop(parent);
    }

    #[test]
    fn drains_held_children_at_shutdown() {
        let downstream = Arc::new(Downstream::default());
        let pipeline = pipeline(vec![Arc::clone(&downstream)]);
        let parent = pipeline.start("parent");
        let mut child = pipeline.start_child("child", parent.span_context());
        child.end();

        pipeline.processor.shutdown().unwrap();
        assert_eq!(downstream.log(), ["end:child", "shutdown"]);
        drop(parent);
    }

    #[test]
    fn does_not_re_forward_drained_children_when_the_parent_ends_later() {
        let downstream = Arc::new(Downstream::default());
        let pipeline = pipeline(vec![Arc::clone(&downstream)]);
        let mut parent = pipeline.start("parent");
        let mut child = pipeline.start_child("child", parent.span_context());
        child.end();
        pipeline.processor.force_flush().unwrap();

        parent.end();
        assert_eq!(downstream.ended(), ["end:child", "end:parent"]);
    }

    #[test]
    fn releases_held_children_once_one_stuck_parent_exceeds_the_pending_cap() {
        let downstream = Arc::new(Downstream::default());
        let pipeline = pipeline(vec![Arc::clone(&downstream)]);
        let parent = pipeline.start("parent");
        let overflow = PENDING_CHILD_SPAN_LIMIT + 1;
        for _ in 0..overflow {
            pipeline.start_child("child", parent.span_context()).end();
        }
        assert_eq!(downstream.ended().len(), overflow);
        drop(parent);
    }
}
