//! OTLP over HTTP with protobuf: the destination an app declares with [`otlp_integration`], and the
//! span processor behind it.

use std::sync::Arc;
use std::time::Duration;

use adam_definitions::Export;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::transform::common::tonic::ResourceAttributesWithSchema;
use opentelemetry_proto::transform::trace::tonic::group_spans_by_resource_and_scope;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, Span, SpanData, SpanExporter, SpanProcessor,
    span_processor_with_async_runtime,
};
use prost::Message;
use reqwest::Url;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};

use crate::otel_declaration::{
    OtelIntegrationOptions, named_otel_integration, no_otel_destination,
};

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
    match batching_span_processor(&endpoint, settings.headers) {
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

/// Why an OTLP destination cannot be built. Never carries the URL or a header.
#[derive(Debug, thiserror::Error)]
pub enum OtlpConfigError {
    #[error("the OTLP endpoint must be an http or https URL without user information")]
    Endpoint,
    /// The position, from 1: a swapped name and value would put the credential in the name.
    #[error("OTLP header number {0} has a name or value that HTTP does not allow")]
    Header(usize),
    #[error("the OTLP HTTP client could not be built: {0}")]
    Client(reqwest::Error),
}

/// Sends spans as OTLP over HTTP with protobuf.
///
/// The SDK's own exporter adds the headers and compression of `OTEL_EXPORTER_OTLP_*` variables to
/// every destination, and puts the URL in its errors.
struct OtlpSpanExporter {
    client: reqwest::Client,
    url: Url,
    headers: HeaderMap,
    resource: ResourceAttributesWithSchema,
}

impl OtlpSpanExporter {
    fn new(
        endpoint: &str,
        headers: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, OtlpConfigError> {
        let url = Url::parse(endpoint.trim()).map_err(|_| OtlpConfigError::Endpoint)?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(OtlpConfigError::Endpoint);
        }
        let mut header_map = HeaderMap::new();
        for (index, (name, value)) in headers.into_iter().enumerate() {
            let (Ok(name), Ok(mut value)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(&value),
            ) else {
                return Err(OtlpConfigError::Header(index + 1));
            };
            value.set_sensitive(true);
            header_map.insert(name, value);
        }
        header_map.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        );
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(DEFAULT_OTLP_EXPORT_TIMEOUT)
                // Only the app configures its telemetry, and a proxy would see the headers.
                .no_proxy()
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
        let body = ExportTraceServiceRequest {
            resource_spans: group_spans_by_resource_and_scope(batch, &self.resource),
        }
        .encode_to_vec();
        let failure = match self
            .client
            .post(self.url.clone())
            .headers(self.headers.clone())
            .body(body)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {
                let rejected = rejected_spans(&response.bytes().await.unwrap_or_default());
                if rejected > 0 {
                    tracing::error!(rejected, "the OTLP backend rejected spans");
                }
                return Ok(());
            }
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

/// How many spans a successful response says the backend did not accept.
fn rejected_spans(response: &[u8]) -> i64 {
    ExportTraceServiceResponse::decode(response)
        .ok()
        .and_then(|response| response.partial_success)
        .map_or(0, |partial| partial.rejected_spans)
}

/// Stands in for a destination whose settings cannot be used.
#[derive(Debug)]
struct SendsNothing;

impl SpanProcessor for SendsNothing {
    fn on_start(&self, _span: &mut Span, _cx: &opentelemetry::Context) {}
    fn on_end(&self, _span: SpanData) {}
    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

/// An OTLP HTTP/protobuf trace exporter wrapped in a batching span processor, ready for
/// [`OtelIntegrationOptions::span_processors`] (eve: `traceExporter: new
/// OTLPHttpProtoTraceExporter({ url, headers })`, which eve's `otelIntegration` batches).
///
/// `url` is the full traces URL. When the URL or a header cannot be used, this logs an error and
/// returns a processor that sends nothing, so that telemetry never stops the agent from starting.
/// The `Result` is always `Ok`; it keeps the callers in existing apps compiling.
///
/// Inside a Tokio runtime (the `serve` process) the batch loop runs as a task on that runtime, so
/// the exporter's async HTTP client has its reactor. Outside one (a compile step evaluating the
/// module), a thread-backed batch processor is returned; it only ever exports if spans are
/// recorded, which such a process does not do.
pub fn otlp_http_proto_span_processor(
    url: impl Into<String>,
    headers: impl IntoIterator<Item = (String, String)>,
) -> Result<Arc<dyn SpanProcessor>, OtlpConfigError> {
    Ok(
        batching_span_processor(&url.into(), headers).unwrap_or_else(|error| {
            tracing::error!(%error, "traces are not exported");
            Arc::new(SendsNothing)
        }),
    )
}

fn batching_span_processor(
    endpoint: &str,
    headers: impl IntoIterator<Item = (String, String)>,
) -> Result<Arc<dyn SpanProcessor>, OtlpConfigError> {
    let exporter = OtlpSpanExporter::new(endpoint, headers)?;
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
    fn unusable_settings_are_refused_without_the_secret_and_the_agent_still_starts() {
        let refused = |url: &str, header: (&str, &str)| {
            let headers = [
                ("x-good".to_string(), "good".to_string()),
                (header.0.to_string(), header.1.to_string()),
            ];
            assert!(otlp_http_proto_span_processor(url, headers.clone()).is_ok());
            OtlpSpanExporter::new(url, headers)
                .expect_err("refused")
                .to_string()
        };
        let good = ("authorization", "Bearer secret");
        for url in [
            "",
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
        for header in [("Bearer secret", "authorization"), ("x-key", "secret\n")] {
            assert_eq!(
                refused("https://host/v1/traces", header),
                "OTLP header number 2 has a name or value that HTTP does not allow"
            );
        }
    }

    #[tokio::test]
    async fn a_failed_export_reports_the_status_without_the_url_or_headers() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let server = std::thread::spawn(move || {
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
        let redirected = exporter.export(Vec::new()).await.expect_err("redirect");
        // The listener is closed once its thread has ended.
        server.join().expect("server");
        let refused = exporter.export(Vec::new()).await.expect_err("refused");
        for (error, expected) in [
            (redirected.to_string(), "HTTP status 307"),
            (refused.to_string(), "could not connect"),
        ] {
            assert!(error.contains(expected), "{error}");
            assert!(!error.contains("secret"), "{error}");
        }
    }

    #[test]
    fn a_partial_success_reports_the_rejected_spans() {
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess;
        let partial = ExportTraceServiceResponse {
            partial_success: Some(ExportTracePartialSuccess {
                rejected_spans: 3,
                error_message: "too old".into(),
            }),
        };
        assert_eq!(rejected_spans(&partial.encode_to_vec()), 3);
        assert_eq!(rejected_spans(b""), 0);
        assert_eq!(rejected_spans(b"{}"), 0);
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
}
