//! Raindrop (`adam add instrumentation/raindrop`): Send agent traces to Raindrop to detect and
//! debug AI product issues.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn raindrop() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        "https://api.raindrop.ai/v1/traces",
        [
            ("Authorization".to_string(), format!(
                "Bearer {}",
                std::env::var("RAINDROP_WRITE_KEY").unwrap_or_default()
            )),
        ],
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "raindrop",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            ..Default::default()
        },
    )
}

adam::export!(raindrop());
