//! PostHog (`adam add instrumentation/posthog`): Send agent traces and generations to PostHog AI
//! Observability.
//!
//! An OpenTelemetry destination (eve: `otelIntegration({ traceExporter: new
//! OTLPHttpProtoTraceExporter(..) })`). Every span is exported with its input and output content
//! redacted.
//!
//! eve wraps `@posthog/ai`'s `PostHogTraceExporter`; adam posts the same OTLP spans to PostHog's AI
//! observability intake (`<POSTHOG_HOST>/i/v0/ai/otel`, US cloud by default) and tags each model
//! call with the caller's `posthog.distinct_id`.

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{InstrumentationRuntimeContextInput, OtelIntegrationOptions, otel_integration};

fn posthog() -> adam::Export {
    let processor = otlp_http_proto_span_processor(
        format!(
            "{}/i/v0/ai/otel",
            std::env::var("POSTHOG_HOST")
                .ok()
                .filter(|host| !host.is_empty())
                .unwrap_or_else(|| "https://us.i.posthog.com".to_string())
                .trim_end_matches('/')
        ),
        [
            ("Authorization".to_string(), format!(
                "Bearer {}",
                std::env::var("POSTHOG_PROJECT_TOKEN").unwrap_or_default()
            )),
        ],
    )
    .expect("valid OTLP trace exporter configuration");
    otel_integration(
        "posthog",
        OtelIntegrationOptions {
            export_policy: vec![redact_content_export_policy()],
            span_processors: vec![processor],
            runtime_context: Some(std::sync::Arc::new(|input: &InstrumentationRuntimeContextInput| {
                let principal = |auth: &Option<adam::serde_json::Value>| {
                    auth.as_ref()
                        .and_then(|auth| auth.get("principalId"))
                        .and_then(adam::serde_json::Value::as_str)
                        .map(str::to_string)
                };
                let distinct_id = principal(&input.initiator_auth).or_else(|| principal(&input.current_auth))?;
                let mut context = adam::serde_json::Map::new();
                context.insert("posthog.distinct_id".to_string(), distinct_id.into());
                Some(context)
            })),
            ..Default::default()
        },
    )
}

adam::export!(posthog());
