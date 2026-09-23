//! Jaeger (`adam add instrumentation/jaeger`): Trace your agent with a local or self-hosted Jaeger
//! OTLP backend.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.
//!
//! Points at a local Jaeger's OTLP HTTP port; change the URL for a self-hosted collector.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn jaeger() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        "http://localhost:4318/v1/traces",
        std::iter::empty::<(String, String)>(),
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "jaeger",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            ..Default::default()
        },
    )
}

adam::export!(jaeger());
