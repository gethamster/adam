//! OTLP-compatible exporter presets: generic OTLP, Datadog, and Braintrust.
//!
//! eve ships no dedicated Datadog/Braintrust exporter module: an author wires one by pointing
//! `otelIntegration({ traceExporter })` at that vendor's OTLP-compatible collector endpoint, with
//! [`crate::agent_span_naming`]'s `operation.name`/`resource.name` attributes (which every agent
//! span already carries) as the shape Datadog's own OTLP intake expects. This module is that
//! authoring convenience made concrete for adam: one preset per vendor, each producing a real
//! `opentelemetry_otlp::SpanExporter` over HTTP.

use std::collections::HashMap;
use std::time::Duration;

use opentelemetry_otlp::{ExporterBuildError, Protocol, WithExportConfig, WithHttpConfig};

/// A vendor's default OTLP HTTP endpoint and required headers, layered under whatever an author
/// overrides.
pub struct OtlpExporterPreset {
    pub endpoint: String,
    pub headers: HashMap<String, String>,
    pub protocol: Protocol,
}

/// Any OTLP-compatible collector (the default preset; every other preset starts from this one).
pub fn otlp_preset(endpoint: impl Into<String>) -> OtlpExporterPreset {
    OtlpExporterPreset {
        endpoint: endpoint.into(),
        headers: HashMap::new(),
        protocol: Protocol::HttpBinary,
    }
}

/// Datadog Agent OTLP ingest (`http://<agent-host>:4318` by default; the API-key header is for
/// Datadog's hosted OTLP intake instead of a local Agent).
pub fn datadog_preset(endpoint: impl Into<String>, api_key: Option<&str>) -> OtlpExporterPreset {
    let mut headers = HashMap::new();
    if let Some(api_key) = api_key {
        headers.insert("dd-api-key".to_string(), api_key.to_string());
    }
    OtlpExporterPreset {
        endpoint: endpoint.into(),
        headers,
        protocol: Protocol::HttpBinary,
    }
}

/// Braintrust's OTLP ingest (`https://api.braintrust.dev/otel/v1/traces`), authenticated with a
/// project API key and scoped to a project via `x-bt-parent`.
pub fn braintrust_preset(api_key: &str, parent: &str) -> OtlpExporterPreset {
    let mut headers = HashMap::new();
    headers.insert("Authorization".to_string(), format!("Bearer {api_key}"));
    headers.insert("x-bt-parent".to_string(), parent.to_string());
    OtlpExporterPreset {
        endpoint: "https://api.braintrust.dev/otel/v1/traces".to_string(),
        headers,
        protocol: Protocol::HttpBinary,
    }
}

/// Builds the real exporter for a preset, over HTTP.
pub fn build_otlp_span_exporter(
    preset: OtlpExporterPreset,
    timeout: Duration,
) -> Result<opentelemetry_otlp::SpanExporter, ExporterBuildError> {
    opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(preset.endpoint)
        .with_protocol(preset.protocol)
        .with_headers(preset.headers)
        .with_timeout(timeout)
        .build()
}

/// The default request timeout of [`otlp_http_proto_span_processor`] (the OTLP exporter default).
pub const DEFAULT_OTLP_EXPORT_TIMEOUT: Duration = Duration::from_secs(10);

/// An OTLP HTTP/protobuf trace exporter wrapped in a batching span processor, ready for
/// [`crate::otel_declaration::OtelIntegrationOptions::span_processors`] (eve: `traceExporter: new
/// OTLPHttpProtoTraceExporter({ url, headers })`, which eve's `otelIntegration` batches).
///
/// Inside a Tokio runtime (the `serve` process) the batch loop runs as a task on that runtime, so
/// the exporter's async HTTP client has its reactor. Outside one (a compile step evaluating the
/// module), a thread-backed batch processor is returned; it only ever exports if spans are
/// recorded, which such a process does not do.
pub fn otlp_http_proto_span_processor(
    url: impl Into<String>,
    headers: impl IntoIterator<Item = (String, String)>,
) -> Result<std::sync::Arc<dyn opentelemetry_sdk::trace::SpanProcessor>, ExporterBuildError> {
    let mut preset = otlp_preset(url);
    preset.headers.extend(headers);
    let exporter = build_otlp_span_exporter(preset, DEFAULT_OTLP_EXPORT_TIMEOUT)?;
    Ok(if tokio::runtime::Handle::try_current().is_ok() {
        std::sync::Arc::new(
            opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor::builder(
                exporter,
                opentelemetry_sdk::runtime::Tokio,
            )
            .build(),
        )
    } else {
        std::sync::Arc::new(opentelemetry_sdk::trace::BatchSpanProcessor::builder(exporter).build())
    })
}

/// The export policy eve's instrumentation registry items declare (`exportPolicy: { span: () =>
/// ({ redact: true, inputs: true, outputs: true }) }`): every span is exported with its input and
/// output content redacted.
pub fn redact_content_export_policy() -> crate::span_export_policy::SpanExportPolicy {
    crate::span_export_policy::SpanExportPolicy {
        span: Some(std::sync::Arc::new(|_| {
            crate::span_export_policy::SpanExportDecision::Redact {
                inputs: true,
                outputs: true,
            }
        })),
        attribute: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn builds_a_batching_processor_inside_a_runtime() {
        let processor = otlp_http_proto_span_processor(
            "http://localhost:4318/v1/traces",
            [("x-api-key".to_string(), "key".to_string())],
        );
        assert!(processor.is_ok());
    }

    #[test]
    fn builds_a_batching_processor_outside_a_runtime() {
        assert!(otlp_http_proto_span_processor("http://localhost:4318/v1/traces", []).is_ok());
    }

    #[test]
    fn the_registry_export_policy_redacts_both_directions() {
        let policy = redact_content_export_policy();
        let context = crate::span_export_policy::SpanExportContext {
            attributes: Default::default(),
            audience: adam_protocol::ChannelAudience::Unknown,
            name: "span".to_string(),
            span_id: "0".to_string(),
            trace_id: "0".to_string(),
        };
        assert_eq!(
            (policy.span.expect("span hook"))(&context),
            crate::span_export_policy::SpanExportDecision::Redact {
                inputs: true,
                outputs: true
            }
        );
    }

    #[test]
    fn datadog_preset_carries_the_api_key_header() {
        let preset = datadog_preset("https://otlp.datadoghq.com", Some("dd-key"));
        assert_eq!(
            preset.headers.get("dd-api-key"),
            Some(&"dd-key".to_string())
        );
    }

    #[test]
    fn braintrust_preset_targets_the_fixed_endpoint() {
        let preset = braintrust_preset("bt-key", "project-1");
        assert_eq!(preset.endpoint, "https://api.braintrust.dev/otel/v1/traces");
        assert_eq!(
            preset.headers.get("x-bt-parent"),
            Some(&"project-1".to_string())
        );
        assert_eq!(
            preset.headers.get("Authorization"),
            Some(&"Bearer bt-key".to_string())
        );
    }

    #[test]
    fn builds_a_real_exporter_from_a_preset() {
        let preset = otlp_preset("http://localhost:4318/v1/traces");
        let exporter = build_otlp_span_exporter(preset, Duration::from_secs(10));
        assert!(exporter.is_ok());
    }
}
