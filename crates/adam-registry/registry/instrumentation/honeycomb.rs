//! Honeycomb (`adam add instrumentation/honeycomb`): Send OpenTelemetry traces to Honeycomb and
//! query every agent turn.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn honeycomb() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        "https://api.honeycomb.io/v1/traces",
        [
            ("x-honeycomb-team".to_string(), std::env::var("HONEYCOMB_API_KEY").unwrap_or_default()),
        ],
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "honeycomb",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            ..Default::default()
        },
    )
}

adam::export!(honeycomb());
