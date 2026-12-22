//! The OpenTelemetry authoring surface for `agent/instrumentation/` (`tracing/otel-declaration.ts`).
//!
//! Two halves, because OpenTelemetry has two: [`otel()`] is the settings a process can only hold
//! one of, and an [`OtelIntegration`] is a destination, of which there may be as many as there are
//! files.
//!
//! eve additionally accepts `instrumentations: readonly Instrumentation[]` (Node.js
//! auto-instrumentation patches for HTTP/DNS/fs) and a `metricReaders` list. Node-module patching
//! has no Rust equivalent and is intentionally omitted; `metricReaders` is deferred (see this
//! crate's final report to its orchestrator) -- [`OtelIntegrationOptions::metric_readers_reserved`]
//! is reserved but unused by the tracer-provider registration this crate has not built yet.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::Export;
use adam_definitions::instrumentation::InstrumentationExport;
use opentelemetry::KeyValue;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};
use parking_lot::RwLock;

use crate::span_export_policy::SpanExportPolicy;
use adam_instrumentation::trace_policy::TraceCapturePolicy;

/// Resource attribute values merged into adam's own (`Readonly<Record<string, unknown>>`).
#[derive(Clone, Debug, PartialEq)]
pub enum ResourceAttributeValue {
    String(String),
    Int(i64),
    Bool(bool),
}

/// Head sampling decision names eve accepts as `SamplerOrName` string presets, plus a custom
/// closure. Head sampling is global: it decides whether a span is created at all, so it thins
/// adam's own sinks and the `traceparent` adam propagates along with an integration's exporters.
/// To thin one backend only, drop spans in a processor instead.
#[derive(Clone)]
pub enum Sampler {
    AlwaysOn,
    AlwaysOff,
    TraceIdRatio(f64),
    ParentBased(Box<Sampler>),
    /// An authored sampler object (eve's `{ shouldSample, toString }` form).
    Custom(std::sync::Arc<dyn opentelemetry_sdk::trace::ShouldSample>),
}

/// The process-wide OpenTelemetry settings, declared by [`otel()`].
///
/// Everything here is a singleton, which is why it is one type: a process has one tracer
/// provider, so it has one resource and one sampler. Destinations are the plural half and live in
/// [`OtelIntegration`].
#[derive(Clone, Default)]
pub struct OtelOptions {
    /// The function identifier attached to telemetry spans (`ai.telemetry.functionId`). Defaults
    /// to the agent name.
    pub function_id: Option<String>,
    /// Whether to emit an adam-owned HTTP `SERVER` span around each channel request. Defaults to
    /// `false`.
    pub trace_channel_requests: bool,
    /// Process-wide trace and content decision (see [`adam_instrumentation::trace_policy`]).
    pub trace_policy: Option<TraceCapturePolicy>,
    /// Resource attributes merged into adam's own, which already carry the service name.
    pub resource: BTreeMap<String, ResourceAttributeValue>,
    pub sampler: Option<Sampler>,
}

/// One destination policy, or policies applied in declaration order before export
/// (`ManagedTraceOptions`).
#[derive(Clone, Default)]
pub struct ManagedTraceOptions {
    pub export_policy: Vec<SpanExportPolicy>,
}

/// Input a destination's `runtime_context` callback receives (eve's
/// `InstrumentationStepStartedEventInput`): which agent/session/turn/step the model call belongs
/// to, the active channel, the session's auth, and the model input when content capture allows
/// it. Every value is an owned JSON-isolated snapshot, so a callback cannot reach live state.
#[derive(Clone, Debug, Default)]
pub struct InstrumentationRuntimeContextInput {
    pub agent_name: Option<String>,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    /// `turn.sequence`.
    pub turn_sequence: Option<u64>,
    /// `step.index`.
    pub step_index: Option<u64>,
    /// `channel.kind`, normalized (`unknown` when no channel is active).
    pub channel_kind: Option<String>,
    /// `channel.metadata`.
    pub channel_metadata: serde_json::Map<String, serde_json::Value>,
    /// `session.auth.current`.
    pub current_auth: Option<serde_json::Value>,
    /// `session.auth.initiator`.
    pub initiator_auth: Option<serde_json::Value>,
    /// `modelInput`: `{ instructions, messages }`, with `messages` empty and `instructions` absent
    /// unless the bound trace captures content.
    pub model_input: serde_json::Value,
}

/// A destination's `runtime_context` callback (see [`OtelIntegrationOptions::runtime_context`]).
pub type RuntimeContextContributor = Arc<
    dyn Fn(
            &InstrumentationRuntimeContextInput,
        ) -> Option<serde_json::Map<String, serde_json::Value>>
        + Send
        + Sync,
>;

/// Where one [`otel_integration()`] sends spans (`OtelIntegrationOptions`).
#[derive(Clone, Default)]
pub struct OtelIntegrationOptions {
    pub export_policy: Vec<SpanExportPolicy>,
    /// Merged into the pipeline in declaration order. Hand over the only handle: the SDK sets the
    /// resource (`service.name`) through `&mut`, so a processor the author also keeps exports
    /// without one.
    pub span_processors: Vec<Arc<dyn SpanProcessor>>,
    /// Reserved: adam's meter provider wiring is not implemented yet (see the crate's final
    /// report); a destination may still declare readers here for a future runtime to pick up.
    pub metric_readers_reserved: usize,
    /// Contributes runtime context merged into telemetry spans for each model call. Synchronous:
    /// the harness collects from every destination before the model call.
    pub runtime_context: Option<RuntimeContextContributor>,
}

/// The declared OpenTelemetry pipeline settings. adam collects this before building the tracer
/// provider, so it is a value rather than a side effect (`OtelDeclaration`).
pub struct OtelDeclaration {
    pub options: OtelOptions,
}

impl InstrumentationExport for OtelDeclaration {
    fn name(&self) -> &str {
        "otel"
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// One declared destination. A process may have as many as it has files (`OtelIntegration`).
pub struct OtelIntegration {
    pub name: String,
    pub options: OtelIntegrationOptions,
    resource_targets: Vec<Arc<ResourceTarget>>,
}

/// An author's processor, still reachable for `set_resource` once the pipeline shares it.
///
/// The declaration is built before the resource is known, and outlives registration inside the
/// module cache, so the SDK's own `set_resource(&mut self)` cannot reach through the shared
/// handles. Written once, by registration, before any span exists.
#[derive(Debug)]
pub(crate) struct ResourceTarget {
    processor: RwLock<Arc<dyn SpanProcessor>>,
    /// Replaces the pipeline's `service.name` for this destination.
    service_name: Option<String>,
}

impl ResourceTarget {
    pub(crate) fn apply(&self, resource: &Resource) {
        let mut processor = self.processor.write();
        let Some(processor) = Arc::get_mut(&mut processor) else {
            return;
        };
        match &self.service_name {
            None => processor.set_resource(resource),
            Some(name) => processor.set_resource(
                &Resource::builder_empty()
                    .with_attributes(
                        resource
                            .iter()
                            .map(|(key, value)| KeyValue::new(key.clone(), value.clone())),
                    )
                    .with_service_name(name.clone())
                    .build(),
            ),
        }
    }
}

impl SpanProcessor for ResourceTarget {
    fn on_start(&self, span: &mut Span, cx: &opentelemetry::Context) {
        self.processor.read().on_start(span, cx);
    }
    fn on_end(&self, span: SpanData) {
        self.processor.read().on_end(span);
    }
    fn force_flush(&self) -> OTelSdkResult {
        self.processor.read().force_flush()
    }
    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.processor.read().shutdown_with_timeout(timeout)
    }
}

impl InstrumentationExport for OtelIntegration {
    fn name(&self) -> &str {
        &self.name
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Declares the process-wide OpenTelemetry settings.
///
/// Export it from `agent/instrumentation/otel.rs`. Omitting the file is the common case: adam
/// registers the pipeline for whatever destinations are declared beside it, and this only names
/// what those destinations share.
pub fn otel(options: OtelOptions) -> Export {
    Export::Instrumentation(Arc::new(OtelDeclaration { options }))
}

/// Declares one destination.
///
/// The export policy wraps every processor here, an author's included: they are this
/// destination, and nothing beneath the policy sees what it removes (`otelIntegration`/
/// `managedOtelIntegration`, folded into one constructor since adam has no managed backend of
/// its own to give `managedOtelIntegration` a distinct body -- see [`crate::public_otel`]).
pub fn otel_integration(name: impl Into<String>, options: OtelIntegrationOptions) -> Export {
    named_otel_integration(name.into(), options, None)
}

/// [`otel_integration`] whose spans carry `service_name` instead of the pipeline's.
pub(crate) fn named_otel_integration(
    name: String,
    options: OtelIntegrationOptions,
    service_name: Option<String>,
) -> Export {
    let mut resource_targets = Vec::new();
    let filtered_processors = options
        .span_processors
        .into_iter()
        .map(|mut processor| {
            if Arc::get_mut(&mut processor).is_some() {
                let target = Arc::new(ResourceTarget {
                    processor: RwLock::new(processor),
                    service_name: service_name.clone(),
                });
                resource_targets.push(target.clone());
                processor = target;
            } else if name != "local" {
                // adam's own local trace store shares its processor and records no resource.
                tracing::warn!(
                    destination = %name,
                    "span processor is shared, so its spans are exported without service.name; pass otel_integration the only handle"
                );
            }
            crate::content_span_processor::content_filtering_processor(
                processor,
                options.export_policy.clone(),
            )
        })
        .collect();
    Export::Instrumentation(Arc::new(OtelIntegration {
        name,
        options: OtelIntegrationOptions {
            export_policy: options.export_policy,
            span_processors: filtered_processors,
            metric_readers_reserved: options.metric_readers_reserved,
            runtime_context: options.runtime_context,
        },
        resource_targets,
    }))
}

/// What the harness reads at turn time, as opposed to at registration (`OtelHarnessSettings`).
#[derive(Clone, Default)]
pub struct OtelHarnessSettings {
    pub function_id: Option<String>,
    pub trace_channel_requests: bool,
    pub trace_policy: Option<TraceCapturePolicy>,
    /// Whether spans include model and tool inputs.
    pub record_inputs: bool,
    /// Whether spans include model and tool outputs.
    pub record_outputs: bool,
}

pub type RuntimeContextResolver = RuntimeContextContributor;

struct NoOtelDestination(String);

impl InstrumentationExport for NoOtelDestination {
    fn name(&self) -> &str {
        &self.0
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A slot with nothing to export to. It declares nothing, unlike an [`otel_integration`] with no
/// processors, and leaves the other slots and the local trace store alone, unlike
/// `disable_instrumentation`.
pub(crate) fn no_otel_destination(name: String) -> Export {
    Export::Instrumentation(Arc::new(NoOtelDestination(name)))
}

/// The one pipeline a process can register (`OtelPipeline`).
#[derive(Clone, Default)]
pub struct OtelPipeline {
    pub resource: BTreeMap<String, ResourceAttributeValue>,
    pub sampler: Option<Sampler>,
    pub span_processors: Vec<Arc<dyn SpanProcessor>>,
    pub(crate) resource_targets: Vec<Arc<ResourceTarget>>,
}

/// Folds every declared value into the one pipeline a process can register (`CollectedOtel`).
#[derive(Clone, Default)]
pub struct CollectedOtel {
    /// Whether anything declared OpenTelemetry. `false` means adam should leave the global
    /// tracer provider slot alone rather than register an empty pipeline.
    pub declared: bool,
    pub pipeline: OtelPipeline,
    pub runtime_context_resolvers: Vec<RuntimeContextResolver>,
    pub settings: OtelHarnessSettings,
}

/// Folds the declared values into the one pipeline a process can register
/// (`collectOtelPipeline`).
///
/// Destinations concatenate in declaration order. The singleton (`otel()`) cannot: two `otel()`
/// values is a boot error rather than a silent win for whichever adam happened to visit first.
pub fn collect_otel_pipeline(values: &[Export]) -> Result<CollectedOtel, String> {
    let mut span_processors = Vec::new();
    let mut resource_targets = Vec::new();
    let mut runtime_context_resolvers = Vec::new();
    let mut declaration: Option<&OtelDeclaration> = None;
    let mut declared = false;
    let mut captures_content = false;

    for value in values {
        if let Some(integration) = as_otel_integration(value) {
            declared = true;
            captures_content = true;
            span_processors.extend(integration.options.span_processors.iter().cloned());
            resource_targets.extend(integration.resource_targets.iter().cloned());
            if let Some(runtime_context) = &integration.options.runtime_context {
                runtime_context_resolvers.push(runtime_context.clone());
            }
            continue;
        }
        let Some(otel_declaration) = as_otel_declaration(value) else {
            continue;
        };
        if declaration.is_some() {
            return Err(
                "Instrumentation declares `otel()` more than once. One process has one \
                 OpenTelemetry tracer provider, so it has one resource, one sampler, and one \
                 propagator set -- declare them in a single `otel()`."
                    .to_string(),
            );
        }
        declared = true;
        declaration = Some(otel_declaration);
    }

    let options = declaration.map(|d| &d.options);
    let settings = OtelHarnessSettings {
        function_id: options.and_then(|o| o.function_id.clone()),
        record_inputs: captures_content,
        record_outputs: captures_content,
        trace_channel_requests: options.map(|o| o.trace_channel_requests).unwrap_or(false),
        trace_policy: options.and_then(|o| o.trace_policy.clone()),
    };
    Ok(CollectedOtel {
        declared,
        pipeline: OtelPipeline {
            resource: options.map(|o| o.resource.clone()).unwrap_or_default(),
            sampler: options.and_then(|o| o.sampler.clone()),
            span_processors,
            resource_targets,
        },
        runtime_context_resolvers,
        settings,
    })
}

pub fn as_otel_declaration(export: &Export) -> Option<&OtelDeclaration> {
    match export {
        Export::Instrumentation(provider) => provider.as_any().downcast_ref(),
        _ => None,
    }
}

pub fn as_otel_integration(export: &Export) -> Option<&OtelIntegration> {
    match export {
        Export::Instrumentation(provider) => provider.as_any().downcast_ref(),
        _ => None,
    }
}

#[cfg(test)]
#[path = "otel_declaration_eve_ports.rs"]
mod eve_ports;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn otel_declaration_round_trips_through_export() {
        let export = otel(OtelOptions {
            function_id: Some("weather-agent".to_string()),
            ..Default::default()
        });
        let declaration = as_otel_declaration(&export).expect("downcasts");
        assert_eq!(
            declaration.options.function_id.as_deref(),
            Some("weather-agent")
        );
        assert!(as_otel_integration(&export).is_none());
    }

    #[test]
    fn otel_integration_round_trips_through_export() {
        let export = otel_integration("local", OtelIntegrationOptions::default());
        let integration = as_otel_integration(&export).expect("downcasts");
        assert_eq!(integration.name, "local");
        assert!(as_otel_declaration(&export).is_none());
    }

    #[test]
    fn collecting_nothing_leaves_the_pipeline_undeclared() {
        let collected = collect_otel_pipeline(&[]).unwrap();
        assert!(!collected.declared);
        assert!(!collected.settings.record_inputs);
    }

    #[test]
    fn one_integration_declares_and_captures_content() {
        let export = otel_integration("local", OtelIntegrationOptions::default());
        let collected = collect_otel_pipeline(std::slice::from_ref(&export)).unwrap();
        assert!(collected.declared);
        assert!(collected.settings.record_inputs);
        assert!(collected.settings.record_outputs);
    }

    #[test]
    fn declaring_otel_twice_is_a_boot_error() {
        let first = otel(OtelOptions::default());
        let second = otel(OtelOptions::default());
        let Err(error) = collect_otel_pipeline(&[first, second]) else {
            panic!("expected a boot error");
        };
        assert!(error.contains("more than once"));
    }
}
