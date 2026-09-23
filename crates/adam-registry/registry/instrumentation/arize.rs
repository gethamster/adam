//! Arize (`adam add instrumentation/arize`): Export traces to Arize AX for LLM observability and
//! evaluation.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn arize() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        "https://otlp.arize.com/v1/traces",
        [
            ("space_id".to_string(), std::env::var("ARIZE_SPACE_ID").unwrap_or_default()),
            ("api_key".to_string(), std::env::var("ARIZE_API_KEY").unwrap_or_default()),
        ],
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "arize",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            ..Default::default()
        },
    )
}

adam::export!(arize());
