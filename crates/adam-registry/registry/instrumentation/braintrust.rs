//! Braintrust (`adam add instrumentation/braintrust`): Trace eve agent sessions in Braintrust,
//! including turns, steps, tool calls, and subagent interactions.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.
//!
//! eve wires Braintrust's own SDK (`braintrustEveInstrumentation`); adam sends the same spans to
//! Braintrust's OTLP intake, scoped to a project named after this agent crate (`x-bt-parent`).
//! Replace `project_name:` with your own project.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{OtelIntegrationOptions, otel_integration};

fn braintrust() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        "https://api.braintrust.dev/otel/v1/traces",
        [
            ("Authorization".to_string(), format!(
                "Bearer {}",
                std::env::var("BRAINTRUST_API_KEY").unwrap_or_default()
            )),
            ("x-bt-parent".to_string(), format!("project_name:{}", env!("CARGO_PKG_NAME"))),
        ],
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "braintrust",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            ..Default::default()
        },
    )
}

adam::export!(braintrust());
