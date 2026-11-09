//! Metadata-only client spans through the agent's registered OpenTelemetry provider.
use std::{future::Future, time::Instant};

use futures::StreamExt;
use opentelemetry::{
    Context, KeyValue,
    trace::{
        FutureExt, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
        TraceState, Tracer as _,
    },
};
use rmcp::{
    model::{
        ClientJsonRpcMessage, ClientRequest, JsonRpcMessage, ServerJsonRpcMessage,
        ServerNotification, ServerResult,
    },
    transport::{
        common::client_side_sse::BoxedSseResponse,
        streamable_http_client::StreamableHttpPostResponse,
    },
};
use serde_json::Value;

pub(crate) struct Trace {
    context: Context,
    started: Instant,
    completed: bool,
    failed: bool,
    first_response: bool,
    first_progress: bool,
    terminal: bool,
}

fn identifier(value: &str) -> String {
    if value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:/".contains(&byte))
    {
        value.to_owned()
    } else {
        "unknown".into()
    }
}

pub(crate) fn current_context() -> Context {
    let context = Context::current();
    if context.span().span_context().is_valid() {
        return context;
    }
    let seed = adam_context::get_context(&adam_context::SESSION_TRACE_SEED_KEY)
        .ok()
        .flatten()
        .or_else(|| {
            adam_context::get_context(&adam_context::PARENT_TRACE_CONTEXT_KEY)
                .ok()
                .flatten()
        });
    let Some(seed) = seed else { return context };
    let (Ok(trace), Ok(span)) = (
        TraceId::from_hex(&seed.trace_id),
        SpanId::from_hex(&seed.span_id),
    ) else {
        return context;
    };
    context.with_remote_span_context(SpanContext::new(
        trace,
        span,
        TraceFlags::new(seed.trace_flags as u8),
        true,
        TraceState::default(),
    ))
}

impl Trace {
    pub(crate) fn new(method: &str) -> Self {
        Self::with_parent(method, &current_context())
    }

    pub(crate) fn with_parent(method: &str, parent: &Context) -> Self {
        let tracer = opentelemetry::global::tracer("eve.mcp");
        let mut attributes = vec![
            KeyValue::new("rpc.system", "jsonrpc"),
            KeyValue::new("rpc.method", identifier(method)),
            KeyValue::new("mcp.direction", "outbound"),
        ];
        if let Ok(Some(conversation)) =
            adam_context::get_context(&adam_context::CONVERSATION_ID_KEY)
        {
            attributes.push(KeyValue::new("gen_ai.conversation.id", conversation));
        }
        let span = tracer
            .span_builder(format!("mcp.{}", identifier(method)))
            .with_kind(SpanKind::Client)
            .with_attributes(attributes)
            .start_with_context(&tracer, parent);
        let trace = Self {
            context: parent.with_span(span),
            started: Instant::now(),
            completed: false,
            failed: false,
            first_response: false,
            first_progress: false,
            terminal: false,
        };
        if let Ok(Some(session)) = adam_context::get_context(&adam_context::SESSION_ID_KEY) {
            trace.attribute("agent.session.id", session);
        }
        if let Ok(Some(conversation)) =
            adam_context::get_context(&adam_context::CONVERSATION_ID_KEY)
        {
            trace.attribute("conversation.id", conversation);
        }
        trace
    }

    pub(crate) fn message(message: &ClientJsonRpcMessage, parent: &Context) -> Self {
        let method = match message {
            JsonRpcMessage::Request(request) => request.request.method(),
            JsonRpcMessage::Notification(notification) => match &notification.notification {
                rmcp::model::ClientNotification::CancelledNotification(_) => {
                    "notifications/cancelled"
                }
                rmcp::model::ClientNotification::InitializedNotification(_) => {
                    "notifications/initialized"
                }
                rmcp::model::ClientNotification::ProgressNotification(_) => {
                    "notifications/progress"
                }
                _ => "notification",
            },
            _ => "response",
        };
        let trace = Self::with_parent(method, parent);
        if let JsonRpcMessage::Request(request) = message {
            match &request.request {
                ClientRequest::CallToolRequest(tool) => {
                    trace.attribute("mcp.tool.name", identifier(&tool.params.name))
                }
                ClientRequest::InitializeRequest(initialize) => trace.attribute(
                    "mcp.protocol.version",
                    initialize.params.protocol_version.to_string(),
                ),
                _ => {}
            }
        }
        trace
    }

    pub(crate) fn context(&self) -> Context {
        self.context.clone()
    }

    pub(crate) fn attribute(&self, key: &'static str, value: impl Into<opentelemetry::Value>) {
        self.context
            .span()
            .set_attribute(KeyValue::new(key, value.into()));
    }

    pub(crate) async fn scope<T>(&self, future: impl Future<Output = T>) -> T {
        future.with_context(self.context.clone()).await
    }

    pub(crate) fn failure(&mut self, kind: &'static str, code: &str) {
        self.failed = true;
        self.attribute("error.type", kind);
        self.attribute("error.code", identifier(code));
        self.context
            .span()
            .set_status(Status::error(format!("MCP {kind} failed")));
    }

    pub(crate) fn error(&mut self, error: &(dyn std::error::Error + 'static)) {
        if let Some(status) = crate::mcp_client::read_http_status(error) {
            self.attribute("http.response.status_code", i64::from(status));
            self.failure("http", &status.to_string());
        } else if matches!(
            error.downcast_ref::<crate::client::ConnectionToolError>(),
            Some(crate::client::ConnectionToolError::Authorization(_))
        ) {
            self.failure("authorization", "required");
        } else if let Some(error) = error.downcast_ref::<rmcp::service::ServiceError>() {
            use rmcp::service::ServiceError;
            match error {
                ServiceError::McpError(data) => self.failure("jsonrpc", &data.code.0.to_string()),
                ServiceError::Timeout { .. } => self.failure("timeout", "timeout"),
                ServiceError::Cancelled { .. } => self.failure("cancelled", "cancelled"),
                ServiceError::UnexpectedResponse => self.failure("protocol", "unexpected_response"),
                _ => self.failure("transport", "unavailable"),
            }
        } else {
            self.failure("transport", "unavailable");
        }
    }

    pub(crate) fn result(&mut self, result: &Value) {
        if result["isError"].as_bool() == Some(true) {
            let code = result["structuredContent"]["error"]["code"]
                .as_str()
                .or_else(|| result["structuredContent"]["code"].as_str())
                .unwrap_or("tool_error");
            self.failure("tool", code);
        }
    }

    pub(crate) fn received(&mut self, message: &ServerJsonRpcMessage) {
        if !self.first_response {
            self.first_response = true;
            self.attribute(
                "mcp.first_response_ms",
                self.started.elapsed().as_secs_f64() * 1000.0,
            );
        }
        match message {
            JsonRpcMessage::Error(error) => {
                self.terminal = true;
                self.failure("jsonrpc", &error.error.code.0.to_string())
            }
            JsonRpcMessage::Response(response) => {
                if !self.terminal {
                    self.attribute(
                        "mcp.first_result_ms",
                        self.started.elapsed().as_secs_f64() * 1000.0,
                    );
                }
                self.terminal = true;
                match &response.result {
                    ServerResult::CallToolResult(result) if result.is_error == Some(true) => {
                        self.failure("tool", "tool_error")
                    }
                    ServerResult::InitializeResult(result) => self.attribute(
                        "mcp.protocol.negotiated_version",
                        result.protocol_version.to_string(),
                    ),
                    _ => {}
                }
            }
            JsonRpcMessage::Notification(notification)
                if matches!(
                    &notification.notification,
                    ServerNotification::ProgressNotification(_)
                ) && !self.first_progress =>
            {
                self.first_progress = true;
                self.attribute(
                    "mcp.first_progress_ms",
                    self.started.elapsed().as_secs_f64() * 1000.0,
                );
            }
            _ => {}
        }
    }

    pub(crate) fn finish(&mut self) {
        if self.completed {
            return;
        }
        self.completed = true;
        self.attribute(
            "mcp.duration_ms",
            self.started.elapsed().as_secs_f64() * 1000.0,
        );
        self.attribute("mcp.outcome", if self.failed { "error" } else { "success" });
        if !self.failed {
            self.context.span().set_status(Status::Ok);
        }
        self.context.span().end();
    }

    pub(crate) fn post_response(
        mut self,
        response: StreamableHttpPostResponse,
    ) -> StreamableHttpPostResponse {
        match response {
            StreamableHttpPostResponse::Json(message, session) => {
                self.received(&message);
                self.finish();
                StreamableHttpPostResponse::Json(message, session)
            }
            StreamableHttpPostResponse::Sse(stream, session) => {
                StreamableHttpPostResponse::Sse(self.stream(stream, true), session)
            }
            other => {
                self.finish();
                other
            }
        }
    }

    pub(crate) fn stream(
        self,
        stream: BoxedSseResponse,
        require_terminal: bool,
    ) -> BoxedSseResponse {
        futures::stream::unfold((stream, self), move |(mut stream, mut trace)| async move {
            match stream.next().await {
                Some(Ok(event)) => {
                    if let Some(data) = &event.data {
                        match serde_json::from_str::<ServerJsonRpcMessage>(data) {
                            Ok(message) => trace.received(&message),
                            Err(_) => trace.failure("protocol", "invalid_message"),
                        }
                    }
                    Some((Ok(event), (stream, trace)))
                }
                Some(Err(error)) => {
                    trace.failure("stream", "read_failed");
                    trace.finish();
                    Some((Err(error), (stream, trace)))
                }
                None => {
                    if require_terminal && !trace.terminal {
                        trace.failure("stream", "incomplete");
                    }
                    trace.finish();
                    None
                }
            }
        })
        .boxed()
    }
}

impl Drop for Trace {
    fn drop(&mut self) {
        if !self.completed {
            if !self.terminal {
                self.failure("cancelled", "dropped");
            }
            self.finish();
        }
    }
}
