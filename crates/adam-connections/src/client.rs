//! The protocol-agnostic connection client contract (`shared/connection-types.ts`).

use adam_definitions::connection::ConnectionToolMetadata;
use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;

pub use adam_tools::connections::ConnectionToolError;

use adam_definitions::BoxFuture;

/// Per-call options forwarded to a connection tool execution.
#[derive(Clone, Debug, Default)]
pub struct ConnectionToolExecuteOptions {
    pub abort: CancelToken,
    /// Replay-stable id of the current connection tool call.
    pub call_id: String,
}

/// One live connection: an MCP session or a parsed OpenAPI document.
pub trait ConnectionClient: Send + Sync {
    /// Tool metadata for every tool the connection exposes, after the configured filter.
    fn get_tool_metadata(
        &self,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>>;
    /// Executes one tool by its bare remote name.
    fn execute_tool(
        &self,
        tool_name: &str,
        args: JsonValue,
        options: ConnectionToolExecuteOptions,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>>;
    /// Closes the underlying transport and drops cached tool metadata.
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// Keeps native callback authorization errors typed; arbitrary callback failures retain sources.
pub(crate) fn callback_error(error: adam_definitions::BoxError) -> ConnectionToolError {
    match error.downcast::<adam_definitions::connection::ConnectionAuthError>() {
        Ok(error) => ConnectionToolError::Authorization(*error),
        Err(error) => ConnectionToolError::Other(error),
    }
}
