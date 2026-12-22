//! OTLP-compatible exporter presets: generic OTLP, Datadog, and Braintrust.
//!
//! eve ships no dedicated Datadog/Braintrust exporter module: an author wires one by pointing
//! `otelIntegration({ traceExporter })` at that vendor's OTLP-compatible collector endpoint, with
//! [`crate::agent_span_naming`]'s `operation.name`/`resource.name` attributes (which every agent
//! span already carries) as the shape Datadog's own OTLP intake expects. This module is that
//! authoring convenience made concrete for adam: one preset per vendor, each producing a real
//! `opentelemetry_otlp::SpanExporter` over HTTP.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::Export;
use opentelemetry_otlp::{ExporterBuildError, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::transform::common::tonic::ResourceAttributesWithSchema;
use opentelemetry_proto::transform::trace::tonic::group_spans_by_resource_and_scope;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, SpanData, SpanExporter, SpanProcessor,
    span_processor_with_async_runtime,
};
use prost::Message;
use reqwest::Url;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};

use crate::otel_declaration::{
    OtelIntegrationOptions, named_otel_integration, no_otel_destination,
};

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

/// The request timeout of [`otlp_http_proto_span_processor`] (the OTLP exporter default).
pub const DEFAULT_OTLP_EXPORT_TIMEOUT: Duration = Duration::from_secs(10);

/// Where [`otlp_integration`] sends traces, and under which name.
///
/// No `Debug`: headers carry credentials.
#[derive(Clone, Default)]
pub struct OtlpSettings {
    /// Defaults to the `service.name` of `otel()`, then the agent name.
    pub service_name: Option<String>,
    /// The full traces URL, used as it is (for example `https://host/v1/traces`). Nothing is
    /// exported without one.
    pub endpoint: Option<String>,
    pub headers: Vec<(String, String)>,
}

/// Declares one OTLP HTTP/protobuf destination, with prompts, tool arguments and tool results
/// removed.
///
/// Only `settings` configures it: no `OTEL_*` variable does. Settings it cannot use are logged and
/// leave the destination off, so that telemetry never stops the agent from starting.
pub fn otlp_integration(name: impl Into<String>, settings: OtlpSettings) -> Export {
    let name = name.into();
    let Some(endpoint) = settings.endpoint.filter(|url| !url.trim().is_empty()) else {
        return no_otel_destination(name);
    };
    match otlp_http_proto_span_processor(endpoint, settings.headers) {
        Ok(processor) => named_otel_integration(
            name,
            OtelIntegrationOptions {
                export_policy: vec![redact_content_export_policy()],
                span_processors: vec![processor],
                ..Default::default()
            },
            settings
                .service_name
                .filter(|service_name| !service_name.trim().is_empty()),
        ),
        Err(error) => {
            tracing::error!(destination = %name, %error, "traces are not exported");
            no_otel_destination(name)
        }
    }
}

/// Why an OTLP destination cannot be built. Never carries the URL or a header value.
#[derive(Debug, thiserror::Error)]
pub enum OtlpConfigError {
    #[error("the OTLP endpoint must be an http or https URL without user information")]
    Endpoint,
    #[error("the OTLP header {0:?} has a name or value that HTTP does not allow")]
    Header(String),
    #[error("the OTLP HTTP client could not be built: {0}")]
    Client(reqwest::Error),
}

/// Sends spans as OTLP over HTTP with protobuf.
///
/// The SDK's own exporter adds the headers and compression of `OTEL_EXPORTER_OTLP_*` variables to
/// every destination, and puts the URL in its errors.
struct OtlpSpanExporter {
    client: reqwest::Client,
    /// `None` sends nothing.
    url: Option<Url>,
    headers: HeaderMap,
    resource: ResourceAttributesWithSchema,
}

impl OtlpSpanExporter {
    fn new(
        endpoint: &str,
        headers: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, OtlpConfigError> {
        let endpoint = endpoint.trim();
        let url = if endpoint.is_empty() {
            tracing::error!("the OTLP endpoint is empty, so traces are not exported");
            None
        } else {
            let url = Url::parse(endpoint).map_err(|_| OtlpConfigError::Endpoint)?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(OtlpConfigError::Endpoint);
            }
            Some(url)
        };
        let mut header_map = HeaderMap::new();
        for (name, value) in headers {
            let (Ok(header), Ok(mut value)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(&value),
            ) else {
                return Err(OtlpConfigError::Header(name));
            };
            value.set_sensitive(true);
            header_map.insert(header, value);
        }
        header_map.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        );
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(DEFAULT_OTLP_EXPORT_TIMEOUT)
                // A redirect would carry the credential headers to another host.
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(OtlpConfigError::Client)?,
            url,
            headers: header_map,
            resource: ResourceAttributesWithSchema::default(),
        })
    }
}

impl std::fmt::Debug for OtlpSpanExporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpSpanExporter").finish_non_exhaustive()
    }
}

impl SpanExporter for OtlpSpanExporter {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let Some(url) = &self.url else {
            return Ok(());
        };
        let body = ExportTraceServiceRequest {
            resource_spans: group_spans_by_resource_and_scope(batch, &self.resource),
        }
        .encode_to_vec();
        let failure = match self
            .client
            .post(url.clone())
            .headers(self.headers.clone())
            .body(body)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => format!("HTTP status {}", response.status().as_u16()),
            Err(error) if error.is_timeout() => "timed out".to_string(),
            Err(error) if error.is_connect() => "could not connect".to_string(),
            Err(_) => "request failed".to_string(),
        };
        Err(OTelSdkError::InternalFailure(format!(
            "OTLP trace export: {failure}"
        )))
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.resource = resource.into();
    }
}

/// An OTLP HTTP/protobuf trace exporter wrapped in a batching span processor, ready for
/// [`OtelIntegrationOptions::span_processors`] (eve: `traceExporter: new
/// OTLPHttpProtoTraceExporter({ url, headers })`, which eve's `otelIntegration` batches).
///
/// `url` is the full traces URL. With an empty one, the processor logs an error and sends nothing.
///
/// Inside a Tokio runtime (the `serve` process) the batch loop runs as a task on that runtime, so
/// the exporter's async HTTP client has its reactor. Outside one (a compile step evaluating the
/// module), a thread-backed batch processor is returned; it only ever exports if spans are
/// recorded, which such a process does not do.
pub fn otlp_http_proto_span_processor(
    url: impl Into<String>,
    headers: impl IntoIterator<Item = (String, String)>,
) -> Result<Arc<dyn SpanProcessor>, OtlpConfigError> {
    let exporter = OtlpSpanExporter::new(&url.into(), headers)?;
    // The SDK's defaults, written out because it otherwise takes them from `OTEL_BSP_*` variables.
    let batch = BatchConfigBuilder::default()
        .with_max_queue_size(2_048)
        .with_max_export_batch_size(512)
        .with_scheduled_delay(Duration::from_secs(5))
        .with_max_export_timeout(Duration::from_secs(30))
        .with_max_concurrent_exports(1)
        .build();
    Ok(if tokio::runtime::Handle::try_current().is_ok() {
        Arc::new(
            span_processor_with_async_runtime::BatchSpanProcessor::builder(
                exporter,
                opentelemetry_sdk::runtime::Tokio,
            )
            .with_batch_config(batch)
            .build(),
        )
    } else {
        Arc::new(
            BatchSpanProcessor::builder(exporter)
                .with_batch_config(batch)
                .build(),
        )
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

    #[test]
    fn unusable_settings_are_refused_without_naming_the_secret() {
        let refused = |url: &str, header: (&str, &str)| {
            OtlpSpanExporter::new(url, [(header.0.to_string(), header.1.to_string())])
                .expect_err("refused")
                .to_string()
        };
        let good = ("authorization", "Bearer secret");
        for url in [
            "localhost:4318",
            "grpc://host",
            "/v1/traces?key=secret",
            "https://user:secret@host/v1/traces",
        ] {
            assert_eq!(
                refused(url, good),
                "the OTLP endpoint must be an http or https URL without user information"
            );
        }
        for (header, named) in [
            (("x key", "secret"), "\"x key\""),
            (("x-key", "secret\n"), "\"x-key\""),
        ] {
            let error = refused("https://host/v1/traces", header);
            assert!(error.contains(named), "{error}");
            assert!(!error.contains("secret"), "{error}");
        }
    }

    #[tokio::test]
    async fn a_failed_export_reports_the_status_without_the_url_or_headers() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        std::thread::spawn(move || {
            use std::io::{Read, Write};
            let (mut stream, _) = listener.accept().expect("accept");
            let _ = stream.read(&mut [0; 4096]);
            // A redirect to itself: following it would never finish.
            let _ = stream.write_all(
                b"HTTP/1.1 307 Moved\r\nlocation: /again\r\ncontent-length: 6\r\nconnection: close\r\n\r\nsecret",
            );
        });
        let exporter = OtlpSpanExporter::new(
            &format!("http://{address}/v1/traces?key=secret"),
            [("x-key".to_string(), "secret".to_string())],
        )
        .expect("exporter");
        assert!(!format!("{exporter:?}").contains("secret"));
        for expected in ["HTTP status 307", "could not connect"] {
            let error = exporter.export(Vec::new()).await.expect_err("export fails");
            let error = error.to_string();
            assert!(error.contains(expected), "{error}");
            assert!(!error.contains("secret"), "{error}");
        }
    }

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
