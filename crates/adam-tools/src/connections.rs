//! Runtime connection registry access for `connection_search` and `load_skill`.
//!
//! The registry itself lives in the connections tier; tools reach it through this trait object
//! bound under [`CONNECTION_REGISTRY_KEY`] for the current step.

use std::sync::Arc;

use adam_context::context_key;
use adam_definitions::approval::Approval;
use adam_definitions::authorization::AuthorizationChallenge;
use adam_definitions::connection::{ConnectionAuthError, ConnectionToolMetadata};
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolModelOutput, ToolModelOutputPart};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::JsonValue;

/// One resolved connection as tools see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionSummary {
    pub connection_name: String,
    pub description: String,
    /// Opaque resolved connection identity.
    pub instance_id: Option<String>,
    pub url: Option<String>,
}

/// Failure to list or execute a connection's tools.
#[derive(Debug, thiserror::Error)]
pub enum ConnectionToolError {
    #[error(transparent)]
    Authorization(ConnectionAuthError),
    #[error(transparent)]
    Other(BoxError),
}

/// The outcome of starting interactive authorization for a connection.
#[derive(Clone, Debug)]
pub struct StartedAuthorization {
    pub challenges: Vec<AuthorizationChallenge>,
}

/// Call metadata forwarded to connection tool execution.
#[derive(Clone, Debug)]
pub struct ConnectionToolCall {
    pub abort: CancelToken,
    pub call_id: String,
}

/// What `connection_search` needs from the connection registry.
pub trait ConnectionRegistryAccess: Send + Sync {
    fn connection_names(&self) -> Vec<String>;
    fn connections(&self) -> Vec<ConnectionSummary>;
    /// Lists the tools a connection exposes, authorizing lazily.
    fn tool_metadata(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>>;
    /// Executes one connection tool.
    fn execute_tool(
        &self,
        connection_name: &str,
        tool_name: &str,
        input: JsonValue,
        call: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>>;
    /// Whether this protocol projects raw results for the model (OpenAPI keeps its JSON).
    fn projects_model_output(&self, _connection_name: &str) -> bool {
        false
    }
    /// Protocol-specific projection; absent connections and older history fall back to JSON.
    fn to_model_output(
        &self,
        _connection_name: &str,
        _tool_name: &str,
        _output: &JsonValue,
    ) -> Option<ToolModelOutput> {
        None
    }
    /// Top-level arguments supplied by the application, hidden from model input validation.
    fn provided_argument_names(&self, _connection_name: &str) -> Vec<String> {
        Vec::new()
    }
    /// The approval policy configured for the connection.
    fn connection_approval(&self, connection_name: &str) -> Option<Approval>;
    /// Resolves interactive capability without starting a sign-in attempt.
    fn can_start_authorization(
        &self,
        _connection_name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        Box::pin(async { Ok(false) })
    }
    /// Starts interactive authorization after an authorization-required failure; `None` when
    /// the connection has no interactive strategy.
    fn start_authorization(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>>;
    /// Completes pending authorization callbacks for the connection before it is used again.
    /// Returns whether a callback was completed and a fresh token minted this call, so callers
    /// can treat an immediate re-`Required` as a terminal rejection instead of re-challenging.
    fn complete_pending_authorization(
        &self,
        connection_name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>>;
}

context_key!(
    transient
    /// The connection registry bound by the runtime for the current step.
    pub static CONNECTION_REGISTRY_KEY: Arc<dyn ConnectionRegistryAccess> = "eve.internal.connectionRegistry"
);

/// Pure MCP projection used by live clients and durable replay without a live registry.
pub fn mcp_result_model_output(output: &JsonValue) -> ToolModelOutput {
    let Some(content) = output.get("content").and_then(JsonValue::as_array) else {
        return ToolModelOutput::json(output.clone());
    };
    let mut parts = Vec::new();
    if output.get("isError").and_then(JsonValue::as_bool) == Some(true) {
        parts.push(ToolModelOutputPart::text("Tool call failed:"));
    }
    for part in content {
        let projected = match part.get("type").and_then(JsonValue::as_str) {
            Some("text") if part.get("text").is_some_and(JsonValue::is_string) => {
                ToolModelOutputPart::text(part["text"].as_str().unwrap())
            }
            Some("image")
                if part.get("data").is_some_and(JsonValue::is_string)
                    && part
                        .get("mimeType")
                        .and_then(JsonValue::as_str)
                        .is_some_and(|mime| !mime.is_empty()) =>
            {
                ToolModelOutputPart::file(
                    part["data"].as_str().unwrap(),
                    part["mimeType"].as_str().unwrap(),
                    None,
                )
            }
            _ => ToolModelOutputPart::text(part.to_string()),
        };
        parts.push(projected);
    }
    if parts.is_empty() {
        return ToolModelOutput::text("");
    }
    ToolModelOutput::content(parts)
}
