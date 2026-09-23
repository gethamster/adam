//! Per-request OpenTelemetry `SERVER` spans for inbound channel HTTP requests
//! (`internal/nitro/routes/channel-request-instrumentation.ts`).
//!
//! Emitting these spans is opt-in: unless authored instrumentation enables
//! `trace_channel_requests`, [`trace_channel_request`] runs the handler with no span and performs
//! no header extraction. The dispatcher can still correlate a send with an already-active
//! platform span through [`current_request_trace_context`].
//!
//! The span is named `agent.channel.request`, carries only non-sensitive attributes (method,
//! route template, URL scheme, server address, and — once resolved — the channel name and
//! kind), starts from the context extracted off the inbound headers so an upstream `traceparent`
//! becomes its parent, and is the active OTel context while the handler runs so nested spans
//! become its descendants. Request spans never record exception content: a `>= 500` response
//! or a panicking handler only sets an `ERROR` status without a description.

use std::future::Future;

use adam_protocol::SessionTraceContext;
use adam_tracing::{
    agent_span_naming_attributes, mark_agent_trace_context, span_names, with_error_content,
};
use axum::response::Response;
use http::{HeaderMap, Method};
use opentelemetry::propagation::Extractor;
use opentelemetry::trace::{
    FutureExt as _, SpanContext, SpanKind, Status, TraceContextExt, Tracer, TracerProvider as _,
};
use opentelemetry::{Context, KeyValue, global};

use crate::bridge::resolve_request_url;

/// Stable tracer name for every inbound eve channel HTTP request. Kept low-cardinality and
/// independent of the agent so dashboards can group request spans across deployments.
pub const CHANNEL_REQUEST_TRACER_NAME: &str = "eve.channel";

/// Reads OTel context from an inbound request's headers (`headersGetter`).
struct HeaderExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|name| name.as_str()).collect()
    }
}

/// Whether the registered instrumentation runtime opted into request spans
/// (`otelSettings.traceChannelRequests === true`).
pub fn channel_request_tracing_enabled() -> bool {
    adam_instrumentation_runtime::get_instrumentation_runtime()
        .and_then(|runtime| runtime.otel_settings())
        .is_some_and(|settings| settings.trace_channel_requests)
}

/// The live request span handed to the dispatcher so it can attach channel identity once the
/// channel is resolved.
#[derive(Clone)]
pub struct ChannelRequestSpan {
    context: Context,
}

impl ChannelRequestSpan {
    /// Records one string attribute on the request span.
    pub fn set_attribute(&self, key: &'static str, value: String) {
        self.context.span().set_attribute(KeyValue::new(key, value));
    }

    /// The request span's own span context.
    pub fn span_context(&self) -> SpanContext {
        self.context.span().span_context().clone()
    }
}

/// Converts an OTel span context into the durable delivery shape (`{spanId, traceFlags,
/// traceId}`), or `None` when it is not a valid context.
pub fn to_session_trace_context(context: &SpanContext) -> Option<SessionTraceContext> {
    context.is_valid().then(|| SessionTraceContext {
        decision: None,
        forwarded_trace_policy: None,
        span_id: context.span_id().to_string(),
        trace_flags: u32::from(context.trace_flags().to_u8()),
        trace_id: context.trace_id().to_string(),
    })
}

/// The correlation context for a channel send: the eve request span when one exists, else any
/// already-active platform span (`span?.spanContext() ?? trace.getSpan(context.active())`).
pub fn current_request_trace_context(
    span: Option<&ChannelRequestSpan>,
) -> Option<SessionTraceContext> {
    match span {
        Some(span) => to_session_trace_context(&span.span_context()),
        None => to_session_trace_context(Context::current().span().span_context()),
    }
}

/// Ends the span on every exit path; a panic unwinding through the handler marks it failed
/// (eve's `catch { setStatus(ERROR); throw }` + `finally { span.end() }`).
struct EndGuard {
    context: Context,
}

impl Drop for EndGuard {
    fn drop(&mut self) {
        let span = self.context.span();
        if std::thread::panicking() {
            span.set_status(Status::error(""));
        }
        span.end();
    }
}

/// Wraps one inbound channel HTTP request in an OTel `SERVER` span (`traceChannelRequest`).
///
/// `route_key` is the low-cardinality `"METHOD /path/:param"` key; `http.route` carries only its
/// path template. The span ends as soon as the handler returns, without waiting for
/// `wait_until` work or streamed response bodies.
pub async fn trace_channel_request<F, Fut>(
    method: &Method,
    headers: &HeaderMap,
    route_key: &str,
    handler: F,
) -> Response
where
    F: FnOnce(Option<ChannelRequestSpan>) -> Fut,
    Fut: Future<Output = Response>,
{
    if !channel_request_tracing_enabled() {
        return handler(None).await;
    }

    let parent = global::get_text_map_propagator(|propagator| {
        propagator.extract_with_context(&Context::current(), &HeaderExtractor(headers))
    });
    let span_name = span_names::CHANNEL_REQUEST;
    let mut attributes = base_attributes(method, headers, route_key);
    for (key, value) in agent_span_naming_attributes(span_name, None) {
        attributes.push(KeyValue::new(key, value));
    }
    let tracer = global::tracer_provider().tracer(CHANNEL_REQUEST_TRACER_NAME);
    let span = tracer
        .span_builder(span_name)
        .with_kind(SpanKind::Server)
        .with_attributes(attributes)
        .start_with_context(&tracer, &parent);
    let active = mark_agent_trace_context(with_error_content(parent.with_span(span), false));
    let guard = EndGuard {
        context: active.clone(),
    };

    let request_span = ChannelRequestSpan {
        context: active.clone(),
    };
    let response = handler(Some(request_span)).with_context(active).await;
    let span = guard.context.span();
    span.set_attribute(KeyValue::new(
        "http.response.status_code",
        i64::from(response.status().as_u16()),
    ));
    if response.status().is_server_error() {
        span.set_status(Status::error(""));
    }
    drop(guard);
    response
}

/// Standard, non-sensitive request attributes known before the channel is resolved. Never
/// records session ids, tokens, auth or cookie headers, bodies, or query parameters.
fn base_attributes(method: &Method, headers: &HeaderMap, route_key: &str) -> Vec<KeyValue> {
    let url = resolve_request_url(headers, "/");
    let mut attributes = vec![
        KeyValue::new("http.request.method", method.as_str().to_string()),
        KeyValue::new("http.route", route_template(route_key).to_string()),
        KeyValue::new("url.scheme", url.scheme().to_string()),
    ];
    if let Some(host) = url.host_str() {
        attributes.push(KeyValue::new("server.address", host.to_string()));
    }
    attributes
}

/// Extracts the path template from a `"METHOD /path/:param"` route key.
fn route_template(route_key: &str) -> &str {
    route_key
        .split_once(' ')
        .map_or(route_key, |(_, template)| template)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_template_drops_the_method() {
        assert_eq!(
            route_template("POST /eve/v1/session/:sessionId"),
            "/eve/v1/session/:sessionId"
        );
        assert_eq!(route_template("/bare"), "/bare");
    }
}
