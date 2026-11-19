//! The legacy HTTP+SSE MCP client transport (MCP `2024-11-05`).
//!
//! `rmcp` ships only the Streamable-HTTP client transport, but the MCP backwards-compatibility
//! rules require a client to fall back to the HTTP+SSE transport when the Streamable-HTTP probe
//! answers `400`, `404` or `405`. This module implements that transport against `rmcp`'s
//! [`Transport`] contract: open the SSE stream, read the server's `endpoint` event to learn the
//! POST URL, then post client messages there while server messages arrive as `message` events.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use rmcp::service::{RoleClient, RxJsonRpcMessage, TxJsonRpcMessage};
use rmcp::transport::Transport;
use tokio::sync::mpsc;

/// Failures of the legacy SSE transport.
#[derive(Debug, thiserror::Error)]
pub enum SseTransportError {
    #[error("MCP SSE transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("MCP SSE transport error: HTTP {0}")]
    Status(u16),
    #[error("MCP SSE transport error: {0}")]
    Protocol(String),
    #[error("MCP SSE transport error: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Authorization(#[from] adam_definitions::connection::ConnectionAuthError),
}

impl SseTransportError {
    /// The HTTP status this failure carries, when it has one.
    pub fn status(&self) -> Option<u16> {
        match self {
            SseTransportError::Status(status) => Some(*status),
            SseTransportError::Http(error) => error.status().map(|status| status.as_u16()),
            _ => None,
        }
    }
}

/// One parsed SSE frame.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SseFrame {
    pub event: Option<String>,
    pub data: String,
}

/// Splits an SSE wire buffer into complete frames, returning the unconsumed tail.
pub fn parse_sse_frames(buffer: &str) -> (Vec<SseFrame>, String) {
    let mut frames = Vec::new();
    let mut rest = buffer;
    while let Some(index) = find_frame_boundary(rest) {
        let (block, tail) = rest.split_at(index.0);
        frames.extend(parse_sse_frame(block));
        rest = &tail[index.1..];
    }
    (frames, rest.to_string())
}

fn find_frame_boundary(buffer: &str) -> Option<(usize, usize)> {
    let lf = buffer.find("\n\n").map(|index| (index, 2));
    let crlf = buffer.find("\r\n\r\n").map(|index| (index, 4));
    match (lf, crlf) {
        (Some(lf), Some(crlf)) => Some(if lf.0 <= crlf.0 { lf } else { crlf }),
        (Some(lf), None) => Some(lf),
        (None, Some(crlf)) => Some(crlf),
        (None, None) => None,
    }
}

fn parse_sse_frame(block: &str) -> Option<SseFrame> {
    let mut frame = SseFrame::default();
    let mut data_lines: Vec<&str> = Vec::new();
    for line in block.split('\n') {
        let line = line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (line, ""),
        };
        match field {
            "event" => frame.event = Some(value.to_string()),
            "data" => data_lines.push(value),
            _ => {}
        }
    }
    if frame.event.is_none() && data_lines.is_empty() {
        return None;
    }
    frame.data = data_lines.join("\n");
    Some(frame)
}

fn resolve_post_endpoint(base: &url::Url, announced: &str) -> Result<url::Url, SseTransportError> {
    let endpoint = base
        .join(announced)
        .map_err(|_| SseTransportError::Protocol("invalid MCP SSE message endpoint".into()))?;
    if endpoint.origin() != base.origin()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(SseTransportError::Protocol("MCP SSE message endpoint must retain the configured origin without credentials or fragments".into()));
    }
    Ok(endpoint)
}

/// Maximum retained raw bytes in one legacy event, including its delimiter.
/// The same 64 MiB policy permits large valid results on the modern JSON path.
const MAX_SSE_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Decode complete frames only, retaining UTF-8 bytes across arbitrary HTTP chunks.
struct FrameDecoder {
    pending: Vec<u8>,
    max: usize,
}
impl FrameDecoder {
    fn new(max: usize) -> Self {
        Self {
            pending: Vec::new(),
            max,
        }
    }
    fn push(&mut self, byte: u8) -> Result<Option<SseFrame>, SseTransportError> {
        if self.pending.len() >= self.max {
            return Err(SseTransportError::Protocol(
                "MCP SSE frame exceeds the byte limit".into(),
            ));
        }
        if self.pending.len() == self.pending.capacity() {
            let capacity = self
                .pending
                .capacity()
                .saturating_mul(2)
                .max(1024)
                .min(self.max);
            self.pending
                .try_reserve_exact(capacity - self.pending.len())
                .map_err(|_| {
                    SseTransportError::Protocol("MCP SSE frame allocation failed".into())
                })?;
        }
        self.pending.push(byte);
        let delimiter = if self.pending.ends_with(b"\r\n\r\n") {
            4
        } else if self.pending.ends_with(b"\n\n") {
            2
        } else {
            return Ok(None);
        };
        let block = std::str::from_utf8(&self.pending[..self.pending.len() - delimiter])
            .map_err(|_| SseTransportError::Protocol("MCP SSE frame is not valid UTF-8".into()))?;
        let frame = parse_sse_frame(block);
        self.pending.clear();
        Ok(frame)
    }
}

/// Owns the reader during both pending startup and the connected transport lifetime.
/// A plain JoinHandle detaches its task on drop, leaving an idle stream alive indefinitely.
struct StreamTask(tokio::task::JoinHandle<()>);

impl StreamTask {
    fn abort(&self) {
        self.0.abort();
    }
}

impl Drop for StreamTask {
    fn drop(&mut self) {
        self.abort();
    }
}

/// A connected legacy HTTP+SSE MCP client transport.
pub struct SseClientTransport {
    client: reqwest::Client,
    endpoint: Arc<str>,
    headers: BTreeMap<String, String>,
    incoming: mpsc::Receiver<RxJsonRpcMessage<RoleClient>>,
    stream_task: StreamTask,
    telemetry_context: Arc<parking_lot::Mutex<opentelemetry::Context>>,
    connection: Option<crate::resolved::ResolvedConnection>,
    context: Option<adam_context::SharedContext>,
}

impl SseClientTransport {
    /// Opens the SSE stream and waits for the server's `endpoint` event.
    pub async fn connect(
        client: reqwest::Client,
        url: &str,
        headers: BTreeMap<String, String>,
    ) -> Result<Self, SseTransportError> {
        Self::connect_with_frame_limit(client, url, headers, MAX_SSE_FRAME_BYTES).await
    }

    /// Native connection setup keeps the ungenerated authored headers for later sends, so
    /// a generated handshake principal can never survive an explicit null/anonymous caller.
    pub(crate) async fn connect_with_connection(
        client: reqwest::Client,
        url: &str,
        headers: BTreeMap<String, String>,
        connection: crate::resolved::ResolvedConnection,
    ) -> Result<Self, SseTransportError> {
        Self::connect_with_reader_started_and_connection(
            client,
            url,
            headers,
            MAX_SSE_FRAME_BYTES,
            || {},
            Some(connection),
        )
        .await
    }

    async fn connect_with_frame_limit(
        client: reqwest::Client,
        url: &str,
        headers: BTreeMap<String, String>,
        max_frame_bytes: usize,
    ) -> Result<Self, SseTransportError> {
        Self::connect_with_reader_started(client, url, headers, max_frame_bytes, || {}).await
    }

    async fn connect_with_reader_started(
        client: reqwest::Client,
        url: &str,
        headers: BTreeMap<String, String>,
        max_frame_bytes: usize,
        reader_started: impl FnOnce() + Send,
    ) -> Result<Self, SseTransportError> {
        Self::connect_with_reader_started_and_connection(
            client,
            url,
            headers,
            max_frame_bytes,
            reader_started,
            None,
        )
        .await
    }

    async fn connect_with_reader_started_and_connection(
        client: reqwest::Client,
        url: &str,
        headers: BTreeMap<String, String>,
        max_frame_bytes: usize,
        reader_started: impl FnOnce() + Send,
        connection: Option<crate::resolved::ResolvedConnection>,
    ) -> Result<Self, SseTransportError> {
        let context = adam_context::current_context();
        let mut request_headers = headers.clone();
        if let Some(connection) = &connection {
            crate::mcp_client::apply_forwarded_principal_header(connection, &mut request_headers)?;
        }
        let mut request = client.get(url).header("accept", "text/event-stream");
        for (name, value) in &request_headers {
            request = request.header(name, value);
        }
        let response = request.send().await?;
        let status = response.status();
        if !status.is_success() {
            return Err(SseTransportError::Status(status.as_u16()));
        }

        let base =
            url::Url::parse(url).map_err(|error| SseTransportError::Protocol(error.to_string()))?;
        let (sender, incoming) = mpsc::channel(64);
        let (endpoint_tx, endpoint_rx) =
            tokio::sync::oneshot::channel::<Result<String, SseTransportError>>();

        let mut stream = response.bytes_stream();
        let parent_trace = crate::mcp_telemetry::current_context();
        let stream_parent = parent_trace.clone();
        let stream_task = StreamTask(tokio::spawn(async move {
            let mut observation =
                crate::mcp_telemetry::Trace::with_parent("sse/receive", &stream_parent);
            let mut decoder = FrameDecoder::new(max_frame_bytes);
            let mut endpoint_tx = Some(endpoint_tx);
            while let Some(chunk) = stream.next().await {
                let chunk = match chunk {
                    Ok(chunk) => chunk,
                    Err(error) => {
                        observation.error(&error);
                        observation.finish();
                        if let Some(tx) = endpoint_tx.take() {
                            let _ = tx.send(Err(error.into()));
                        }
                        return;
                    }
                };
                for byte in chunk {
                    let frame = match decoder.push(byte) {
                        Ok(Some(frame)) => frame,
                        Ok(None) => continue,
                        Err(error) => {
                            observation.failure("protocol", "invalid_frame");
                            observation.finish();
                            tracing::debug!(%error, "closing invalid MCP SSE stream");
                            if let Some(tx) = endpoint_tx.take() {
                                let _ = tx.send(Err(error));
                            }
                            // Dropping sender terminates rmcp pending receives instead of
                            // leaving an RPC waiting on the malicious unfinished event.
                            return;
                        }
                    };
                    match frame.event.as_deref() {
                        Some("endpoint") => {
                            if let Some(tx) = endpoint_tx.take() {
                                let _ = tx.send(Ok(frame.data));
                            }
                        }
                        Some("message") | None => {
                            let parsed = serde_json::from_str::<serde_json::Value>(&frame.data)
                                .and_then(|mut value| {
                                    crate::mcp_tool_response::normalize_tool_response(&mut value);
                                    serde_json::from_value::<RxJsonRpcMessage<RoleClient>>(value)
                                });
                            match parsed {
                                Ok(message) => {
                                    observation.received(&message);
                                    if sender.send(message).await.is_err() {
                                        return;
                                    }
                                }
                                Err(error) => {
                                    observation.failure("protocol", "invalid_message");
                                    tracing::debug!(%error, "dropping an unparseable MCP SSE frame");
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            observation.failure("transport", "stream_closed");
            observation.finish();
        }));

        reader_started();
        let endpoint = match endpoint_rx.await {
            Ok(Ok(endpoint)) => endpoint,
            Ok(Err(error)) => {
                stream_task.abort();
                return Err(error);
            }
            Err(_) => {
                stream_task.abort();
                return Err(SseTransportError::Protocol(
                    "the server closed the SSE stream before announcing its message endpoint"
                        .into(),
                ));
            }
        };
        let endpoint = match resolve_post_endpoint(&base, &endpoint) {
            Ok(endpoint) => endpoint.to_string(),
            Err(error) => {
                stream_task.abort();
                return Err(error);
            }
        };

        Ok(Self {
            client,
            endpoint: endpoint.into(),
            headers,
            incoming,
            stream_task,
            connection,
            context,
            telemetry_context: Arc::new(parking_lot::Mutex::new(parent_trace)),
        })
    }

    pub(crate) fn with_telemetry_context(
        mut self,
        context: Arc<parking_lot::Mutex<opentelemetry::Context>>,
    ) -> Self {
        self.telemetry_context = context;
        self
    }

    /// The resolved POST endpoint announced by the server.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl Transport<RoleClient> for SseClientTransport {
    type Error = SseTransportError;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let client = self.client.clone();
        let connection = self.connection.clone();
        let context = self.context.clone();
        let endpoint = self.endpoint.to_string();
        let headers = self.headers.clone();
        let call_context = crate::mcp_call_context::context(&item).cloned();
        let mut observation =
            crate::mcp_telemetry::Trace::message(&item, &self.telemetry_context.lock().clone());
        observation.attribute("mcp.transport", "sse");
        async move {
            let result = async {
                let headers = if let Some(call) = &call_context {
                    call.ensure_active()?;
                    let connection = connection.as_ref().ok_or_else(|| {
                        SseTransportError::Protocol(
                            "Approved MCP call has no retained connection.".into(),
                        )
                    })?;
                    let resolve = async {
                        let mut headers = crate::mcp_client::resolve_request_headers_with_context(
                            connection,
                            false,
                            call.callback.clone(),
                        )
                        .await?;
                        crate::mcp_client::apply_forwarded_principal_header(
                            connection,
                            &mut headers,
                        )?;
                        Ok::<_, adam_definitions::connection::ConnectionAuthError>(headers)
                    };
                    let headers = match &call.requester {
                        Some(context) => adam_context::scoped(context.clone(), resolve).await?,
                        None => resolve.await?,
                    };
                    call.ensure_active()?;
                    headers
                } else {
                    let forward = async {
                        let mut headers = headers;
                        if let Some(connection) = &connection {
                            crate::mcp_client::apply_forwarded_principal_header(
                                connection,
                                &mut headers,
                            )?;
                        }
                        Ok::<_, adam_definitions::connection::ConnectionAuthError>(headers)
                    };
                    match &context {
                        Some(context) => adam_context::scoped(context.clone(), forward).await?,
                        None => forward.await?,
                    }
                };
                let mut request = client
                    .post(endpoint)
                    .header("content-type", "application/json")
                    .body(serde_json::to_vec(&item)?);
                for (name, value) in &headers {
                    request = request.header(name, value);
                }
                let response = request.send().await?;
                let status = response.status();
                if !status.is_success() {
                    return Err(SseTransportError::Status(status.as_u16()));
                }
                Ok(())
            }
            .await;
            if let Err(error) = &result {
                observation.error(error);
            }
            observation.finish();
            result
        }
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        self.incoming.recv().await
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.stream_task.abort();
        self.incoming.close();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_one_frame_with_an_event_and_data() {
        let (frames, rest) = parse_sse_frames("event: endpoint\ndata: /messages?id=1\n\n");
        assert_eq!(
            frames,
            vec![SseFrame {
                event: Some("endpoint".into()),
                data: "/messages?id=1".into(),
            }]
        );
        assert_eq!(rest, "");
    }

    #[test]
    fn keeps_an_incomplete_frame_in_the_buffer() {
        let (frames, rest) = parse_sse_frames("event: message\ndata: {\"jsonrpc\"");
        assert!(frames.is_empty());
        assert_eq!(rest, "event: message\ndata: {\"jsonrpc\"");
    }

    #[test]
    fn joins_multi_line_data_and_ignores_comments() {
        let (frames, _rest) =
            parse_sse_frames(": keep-alive\nevent: message\ndata: a\ndata: b\n\n");
        assert_eq!(frames[0].data, "a\nb");
    }

    #[test]
    fn accepts_crlf_frame_boundaries() {
        let (frames, rest) = parse_sse_frames("event: message\r\ndata: x\r\n\r\nevent: ping\n\n");
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].data, "x");
        assert_eq!(frames[1].event.as_deref(), Some("ping"));
        assert_eq!(rest, "");
    }

    #[test]
    fn reports_the_status_carried_by_a_failure() {
        assert_eq!(SseTransportError::Status(405).status(), Some(405));
        assert_eq!(SseTransportError::Protocol("nope".into()).status(), None);
    }
}

#[cfg(test)]
#[path = "mcp_sse_security_tests.rs"]
mod security_tests;

#[cfg(test)]
#[path = "mcp_sse_limit_tests.rs"]
mod limit_tests;

#[cfg(test)]
#[path = "mcp_sse_lifecycle_tests.rs"]
mod lifecycle_tests;
