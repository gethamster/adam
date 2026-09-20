//! Serves one stable ACP v1 connection over stdio until the client disconnects
//! (`acp/server.ts`'s `runAcpServer`/`runAcpServerOnStreams`).
//!
//! ACP is JSON-RPC 2.0 framed as newline-delimited JSON. This module owns the wire loop: it reads
//! NDJSON lines from the input (through [`crate::line_limit::LineLimitedRead`]), dispatches agent
//! methods (`initialize`, `session/new`, `session/prompt`, `session/close`) and the
//! `session/cancel` notification to an [`EveAcpAdapter`], and lets the adapter send
//! `session/update` notifications and `session/request_permission` / `elicitation/create`
//! requests back over the same connection.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use adam_client::cancel::CancelSignal;
use adam_client::types::{ClientAuth, HeadersValue};
use serde_json::Value as JsonValue;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::oneshot;

use crate::BoxError;
use crate::adapter::{AdapterClient, EveAcpAdapter, EveAcpAdapterOptions};
use crate::jsonrpc::{
    AgentContext, InitializeRequest, JSONRPC_INTERNAL_ERROR, JSONRPC_INVALID_PARAMS,
    NewSessionRequest, PromptRequest, RequestError, methods,
};
use crate::line_limit::LineLimitedRead;

/// Configuration for one ACP stdio connection backed by an eve server.
pub struct RunAcpServerOptions {
    pub auth: Option<ClientAuth>,
    pub eve_version: String,
    pub headers: Option<HeadersValue>,
    pub server_url: String,
    /// Ends the connection when cancelled, mirroring eve's `signal?: AbortSignal`.
    pub signal: Option<CancelSignal>,
    /// Local workspace root to enforce; `None` when connecting to a remote deployment.
    pub workspace_root: Option<String>,
    /// Test seam for the public eve client boundary.
    pub client: Option<Arc<dyn AdapterClient>>,
}

impl RunAcpServerOptions {
    pub fn new(eve_version: impl Into<String>, server_url: impl Into<String>) -> Self {
        Self {
            auth: None,
            eve_version: eve_version.into(),
            headers: None,
            server_url: server_url.into(),
            signal: None,
            workspace_root: None,
            client: None,
        }
    }
}

/// The stdio-shaped streams for one ACP connection.
pub struct AcpServerStreams {
    pub input: Box<dyn AsyncRead + Unpin + Send>,
    pub output: Box<dyn AsyncWrite + Unpin + Send>,
}

/// Serves one stable ACP v1 connection over process stdio until the client disconnects.
pub async fn run_acp(
    url: impl Into<String>,
    input: impl AsyncRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin + Send + 'static,
) -> Result<(), BoxError> {
    run_acp_on_streams(
        RunAcpServerOptions::new(env!("CARGO_PKG_VERSION"), url),
        AcpServerStreams {
            input: Box::new(input),
            output: Box::new(output),
        },
    )
    .await
}

/// Serves one stable ACP v1 connection over the supplied streams.
pub async fn run_acp_on_streams(
    options: RunAcpServerOptions,
    streams: AcpServerStreams,
) -> Result<(), BoxError> {
    let adapter = Arc::new(EveAcpAdapter::new(EveAcpAdapterOptions {
        eve_version: options.eve_version,
        auth: options.auth,
        headers: options.headers,
        server_url: options.server_url,
        workspace_root: options.workspace_root,
        client: options.client,
    }));
    let connection = Arc::new(Connection::new(streams.output));
    let signal = options.signal.unwrap_or_default();

    let mut reader = BufReader::new(LineLimitedRead::new(streams.input));
    let mut line = String::new();
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        line.clear();
        let read = tokio::select! {
            biased;
            _ = signal.cancelled() => break,
            result = tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut line) => result,
        };
        let bytes_read = match read {
            Ok(n) => n,
            // A line over the transport limit (or any other I/O error) ends the connection
            // instead of erroring the whole server call, matching `runAcpServerOnStreams`'s
            // "terminates the connection" test.
            Err(error) => {
                tracing::debug!(error = %error, "ACP stdio connection ended");
                break;
            }
        };
        if bytes_read == 0 {
            break; // EOF
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let value: JsonValue = match serde_json::from_str(trimmed) {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(error = %error, "ignoring malformed ACP line");
                continue;
            }
        };
        let adapter = adapter.clone();
        let connection = connection.clone();
        let signal = signal.clone();
        tasks.spawn(async move { dispatch_incoming(value, adapter, connection, signal).await });
    }

    while tasks.join_next().await.is_some() {}
    adapter.close().await
}

/// A minimal bidirectional JSON-RPC 2.0 line connection: it can answer inbound requests, receive
/// inbound notifications, and also originate its own outbound requests/notifications (which the
/// agent needs for `session/update`, `session/request_permission`, and `elicitation/create`).
struct Connection {
    writer: AsyncMutex<Box<dyn AsyncWrite + Unpin + Send>>,
    pending: AsyncMutex<HashMap<u64, oneshot::Sender<Result<JsonValue, RequestError>>>>,
    next_id: AtomicU64,
}

impl Connection {
    fn new(output: Box<dyn AsyncWrite + Unpin + Send>) -> Self {
        Self {
            writer: AsyncMutex::new(output),
            pending: AsyncMutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    async fn write_line(&self, value: &JsonValue) -> Result<(), BoxError> {
        let mut text = serde_json::to_string(value)?;
        text.push('\n');
        let mut writer = self.writer.lock().await;
        writer.write_all(text.as_bytes()).await?;
        writer.flush().await?;
        Ok(())
    }

    async fn notify(&self, method: &'static str, params: JsonValue) -> Result<(), BoxError> {
        self.write_line(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .await
    }

    async fn request(
        &self,
        method: &'static str,
        params: JsonValue,
    ) -> Result<JsonValue, RequestError> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        let sent = self
            .write_line(&serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            }))
            .await;
        if let Err(error) = sent {
            self.pending.lock().await.remove(&id);
            return Err(RequestError::new(JSONRPC_INTERNAL_ERROR, error.to_string()));
        }
        match rx.await {
            Ok(result) => result,
            Err(_) => Err(RequestError::new(
                JSONRPC_INTERNAL_ERROR,
                "The ACP connection closed before a response arrived.",
            )),
        }
    }

    async fn respond_ok(&self, id: JsonValue, result: JsonValue) {
        let _ = self
            .write_line(&serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": result }))
            .await;
    }

    async fn respond_err(&self, id: JsonValue, error: RequestError) {
        let _ = self
            .write_line(&serde_json::json!({ "jsonrpc": "2.0", "id": id, "error": error }))
            .await;
    }

    async fn resolve_response(&self, id: u64, result: Result<JsonValue, RequestError>) {
        if let Some(tx) = self.pending.lock().await.remove(&id) {
            let _ = tx.send(result);
        }
    }

    fn agent_context(self: &Arc<Self>) -> AgentContext {
        let notify_conn = self.clone();
        let request_conn = self.clone();
        AgentContext::new(
            Arc::new(move |method, params| {
                let connection = notify_conn.clone();
                Box::pin(async move { connection.notify(method, params).await })
            }),
            Arc::new(move |method, params| {
                let connection = request_conn.clone();
                Box::pin(async move { connection.request(method, params).await })
            }),
        )
    }
}

async fn dispatch_incoming(
    value: JsonValue,
    adapter: Arc<EveAcpAdapter>,
    connection: Arc<Connection>,
    signal: CancelSignal,
) {
    let Some(object) = value.as_object() else {
        return;
    };
    let id = object.get("id").cloned();
    let method = object.get("method").and_then(JsonValue::as_str);

    // A response to one of our own outbound requests: no `method`, just `id` + `result`/`error`.
    if method.is_none() {
        let Some(id_value) = id.as_ref().and_then(JsonValue::as_u64) else {
            return;
        };
        let result = if let Some(error) = object.get("error") {
            match serde_json::from_value::<RequestError>(error.clone()) {
                Ok(error) => Err(error),
                Err(_) => Err(RequestError::new(
                    JSONRPC_INTERNAL_ERROR,
                    "Malformed ACP error response.",
                )),
            }
        } else {
            Ok(object.get("result").cloned().unwrap_or(JsonValue::Null))
        };
        connection.resolve_response(id_value, result).await;
        return;
    }
    let method = method.unwrap();
    let params = object.get("params").cloned().unwrap_or(JsonValue::Null);

    match (method, id) {
        (methods::agent::INITIALIZE, Some(id)) => {
            match serde_json::from_value::<InitializeRequest>(params) {
                Ok(request) => {
                    let response = adapter.initialize(request);
                    let result = serde_json::to_value(response).unwrap_or(JsonValue::Null);
                    connection.respond_ok(id, result).await;
                }
                Err(error) => {
                    connection
                        .respond_err(id, bad_params(&error.to_string()))
                        .await;
                }
            }
        }
        (methods::agent::session::NEW, Some(id)) => {
            match serde_json::from_value::<NewSessionRequest>(params) {
                Ok(request) => match adapter.new_session(request).await {
                    Ok(response) => {
                        let result = serde_json::to_value(response).unwrap_or(JsonValue::Null);
                        connection.respond_ok(id, result).await;
                    }
                    Err(error) => connection.respond_err(id, error).await,
                },
                Err(error) => {
                    connection
                        .respond_err(id, bad_params(&error.to_string()))
                        .await;
                }
            }
        }
        (methods::agent::session::PROMPT, Some(id)) => {
            match serde_json::from_value::<PromptRequest>(params) {
                Ok(request) => {
                    let client = connection.agent_context();
                    match adapter.prompt(request, client, signal).await {
                        Ok(response) => {
                            let result = serde_json::to_value(response).unwrap_or(JsonValue::Null);
                            connection.respond_ok(id, result).await;
                        }
                        Err(error) => connection.respond_err(id, error).await,
                    }
                }
                Err(error) => {
                    connection
                        .respond_err(id, bad_params(&error.to_string()))
                        .await;
                }
            }
        }
        (methods::agent::session::CLOSE, Some(id)) => {
            let session_id = params
                .get("sessionId")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            match session_id {
                Some(session_id) => match adapter.close_session(&session_id).await {
                    Ok(()) => connection.respond_ok(id, JsonValue::Null).await,
                    Err(error) => {
                        connection
                            .respond_err(
                                id,
                                RequestError::new(JSONRPC_INTERNAL_ERROR, error.to_string()),
                            )
                            .await;
                    }
                },
                None => {
                    connection
                        .respond_err(id, bad_params("session/close requires sessionId"))
                        .await;
                }
            }
        }
        (methods::agent::session::CANCEL, None) => {
            if let Some(session_id) = params.get("sessionId").and_then(JsonValue::as_str) {
                adapter.cancel(session_id).await;
            }
        }
        (_, Some(id)) => {
            connection
                .respond_err(id, RequestError::method_not_found(method))
                .await;
        }
        (_, None) => {
            tracing::debug!(method, "ignoring unknown ACP notification");
        }
    }
}

fn bad_params(message: &str) -> RequestError {
    RequestError::new(JSONRPC_INVALID_PARAMS, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::{AcpEventStream, AdapterClientSession, CreatedAcpSession};
    use adam_protocol::input::InputResponse;
    use adam_protocol::user_content::UserContent;
    use futures::future::BoxFuture;
    use tokio::io::{AsyncWriteExt, duplex};

    struct EmptySession;
    impl AdapterClientSession for EmptySession {
        fn send(&self, _message: UserContent) -> BoxFuture<'_, Result<AcpEventStream, BoxError>> {
            Box::pin(async { Ok(Box::pin(futures::stream::empty()) as AcpEventStream) })
        }
        fn respond(
            &self,
            _input_responses: Vec<InputResponse>,
        ) -> BoxFuture<'_, Result<AcpEventStream, BoxError>> {
            Box::pin(async { Ok(Box::pin(futures::stream::empty()) as AcpEventStream) })
        }
        fn cancel(&self, _turn_id: Option<String>) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn reset(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct EmptyClient;
    impl AdapterClient for EmptyClient {
        fn create_session(
            &self,
            _message: UserContent,
        ) -> BoxFuture<'_, Result<CreatedAcpSession, BoxError>> {
            Box::pin(async {
                Ok((
                    Box::pin(futures::stream::empty()) as AcpEventStream,
                    Arc::new(EmptySession) as Arc<dyn AdapterClientSession>,
                ))
            })
        }
    }

    #[tokio::test]
    async fn terminates_the_connection_when_a_line_exceeds_the_transport_limit() {
        let (mut client_write, server_read) = duplex(64 * 1024);
        let (server_write, client_read) = duplex(64 * 1024);
        let server = tokio::spawn(run_acp_on_streams(
            RunAcpServerOptions::new("1.2.3", "http://127.0.0.1:2000"),
            AcpServerStreams {
                input: Box::new(server_read),
                output: Box::new(server_write),
            },
        ));
        let huge = "x".repeat(crate::line_limit::ACP_MAX_LINE_BYTES + 1);
        client_write.write_all(huge.as_bytes()).await.unwrap();
        client_write.shutdown().await.unwrap();
        drop(client_read);

        let result = server.await.unwrap();
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn answers_initialize_and_session_new_over_the_wire() {
        let (mut client_write, server_read) = duplex(64 * 1024);
        let (server_write, client_read) = duplex(64 * 1024);
        let signal = CancelSignal::new();
        let server_signal = signal.clone();
        let server = tokio::spawn(async move {
            let mut options = RunAcpServerOptions::new("1.2.3", "http://127.0.0.1:2000");
            options.client = Some(Arc::new(EmptyClient));
            options.signal = Some(server_signal);
            run_acp_on_streams(
                options,
                AcpServerStreams {
                    input: Box::new(server_read),
                    output: Box::new(server_write),
                },
            )
            .await
        });

        client_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":1}}\n")
            .await
            .unwrap();
        client_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"session/new\",\"params\":{\"cwd\":\"/\",\"mcpServers\":[]}}\n")
            .await
            .unwrap();

        let mut reader = BufReader::new(client_read);
        let mut first = String::new();
        tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut first)
            .await
            .unwrap();
        let mut second = String::new();
        tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut second)
            .await
            .unwrap();
        let first: JsonValue = serde_json::from_str(&first).unwrap();
        let second: JsonValue = serde_json::from_str(&second).unwrap();
        assert_eq!(first["id"], 1);
        assert_eq!(first["result"]["protocolVersion"], 1);
        assert_eq!(second["id"], 2);
        assert!(second["result"]["sessionId"].is_string());

        signal.cancel();
        drop(client_write);
        let result = server.await.unwrap();
        assert!(result.is_ok());
    }
}
