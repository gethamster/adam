//! Sentry (`adam add instrumentation/sentry`): Send agent traces to Sentry's OTLP endpoint for
//! tracing and debugging.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn sentry() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        std::env::var("SENTRY_OTLP_TRACES_ENDPOINT").unwrap_or_default(),
        [
            ("x-sentry-auth".to_string(), format!(
                "sentry sentry_key={}",
                std::env::var("SENTRY_PUBLIC_KEY").unwrap_or_default()
            )),
        ],
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "sentry",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            ..Default::default()
        },
    )
}

adam::export!(sentry());
