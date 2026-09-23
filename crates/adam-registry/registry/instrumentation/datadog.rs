//! Datadog (`adam add instrumentation/datadog`): Export agent traces to Datadog APM alongside the
//! rest of your stack.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn datadog() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        std::env::var("DATADOG_OTLP_TRACES_ENDPOINT").unwrap_or_default(),
        [
            ("dd-api-key".to_string(), std::env::var("DD_API_KEY").unwrap_or_default()),
        ],
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "datadog",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            ..Default::default()
        },
    )
}

adam::export!(datadog());
