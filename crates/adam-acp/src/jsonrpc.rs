//! JSON-RPC 2.0 wire types and the ACP v1 domain vocabulary eve's `acp/adapter.ts` uses
//! (`@agentclientprotocol/sdk`). The real SDK's TypeScript declarations are not vendored in the
//! eve checkout this port was built from (`scripts/vendor-compiled/@agentclientprotocol/sdk.mjs`
//! only copies them from `node_modules` at vendor time), so these types are reconstructed from
//! eve's own usage in `acp/adapter.ts`/`acp/adapter.test.ts`/`acp/server.test.ts`: the exact
//! fields eve reads and writes are preserved; anything eve never touches (workspace/terminal/fs
//! client capabilities, `session/load`) is modeled loosely as [`serde_json::Value`].

use std::sync::Arc;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::BoxError;

/// Stable ACP protocol version eve negotiates. eve always answers with this value regardless of
/// what the client proposes (`acp/adapter.test.ts`: proposing `2` still gets back `1`).
pub const PROTOCOL_VERSION: u32 = 1;

/// Method name constants, grouped the way eve's `methods.agent.*` / `methods.client.*` are.
pub mod methods {
    /// Methods eve (the agent) handles: called by the ACP client.
    pub mod agent {
        pub const INITIALIZE: &str = "initialize";
        pub mod session {
            pub const NEW: &str = "session/new";
            pub const PROMPT: &str = "session/prompt";
            pub const CLOSE: &str = "session/close";
            /// Notification (no response expected).
            pub const CANCEL: &str = "session/cancel";
        }
    }
    /// Methods eve calls on the ACP client.
    pub mod client {
        pub mod session {
            /// Notification (no response expected).
            pub const UPDATE: &str = "session/update";
            pub const REQUEST_PERMISSION: &str = "session/request_permission";
        }
        pub mod elicitation {
            pub const CREATE: &str = "elicitation/create";
        }
    }
}

/// A JSON-RPC 2.0 error, also used as eve ACP's failure type
/// (`RequestError` from `@agentclientprotocol/sdk`).
#[derive(Clone, Debug, thiserror::Error, Serialize, Deserialize)]
#[error("{message}")]
pub struct RequestError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<JsonValue>,
}

/// Standard JSON-RPC 2.0 reserved codes plus the ACP request-cancelled code (`-32800`, the same
/// value LSP and later JSON-RPC-based protocols use for "the request was cancelled").
pub const JSONRPC_INVALID_PARAMS: i64 = -32602;
pub const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;
pub const JSONRPC_INTERNAL_ERROR: i64 = -32603;
pub const ACP_REQUEST_CANCELLED: i64 = -32800;

impl RequestError {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn with_data(code: i64, message: impl Into<String>, data: JsonValue) -> Self {
        Self {
            code,
            message: message.into(),
            data: Some(data),
        }
    }

    /// `RequestError.invalidParams(data, message)`.
    pub fn invalid_params(data: impl Serialize, message: impl Into<String>) -> Self {
        Self::with_data(
            JSONRPC_INVALID_PARAMS,
            message,
            serde_json::to_value(data).unwrap_or(JsonValue::Null),
        )
    }

    /// `RequestError.requestCancelled(data)`.
    pub fn request_cancelled(data: impl Serialize) -> Self {
        Self::with_data(
            ACP_REQUEST_CANCELLED,
            "Request cancelled",
            serde_json::to_value(data).unwrap_or(JsonValue::Null),
        )
    }

    pub fn method_not_found(method: &str) -> Self {
        Self::new(
            JSONRPC_METHOD_NOT_FOUND,
            format!("Unknown ACP method {method:?}."),
        )
    }
}

// ---- initialize -----------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ElicitationCapability {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub form: Option<JsonValue>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ClientCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elicitation: Option<ElicitationCapability>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeRequest {
    pub protocol_version: u32,
    #[serde(default)]
    pub client_capabilities: Option<ClientCapabilities>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PromptCapabilities {}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionCloseCapability {}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCapabilities {
    pub close: SessionCloseCapability,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilities {
    pub load_session: bool,
    pub prompt_capabilities: PromptCapabilities,
    pub session_capabilities: SessionCapabilities,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInfo {
    pub name: String,
    pub title: String,
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResponse {
    pub protocol_version: u32,
    pub agent_capabilities: AgentCapabilities,
    pub agent_info: AgentInfo,
    pub auth_methods: Vec<JsonValue>,
}

// ---- session/new ------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewSessionRequest {
    pub cwd: String,
    #[serde(default)]
    pub mcp_servers: Vec<JsonValue>,
    #[serde(default)]
    pub additional_directories: Option<Vec<JsonValue>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewSessionResponse {
    pub session_id: String,
}

// ---- session/prompt ---------------------------------------------------------------------------

/// One block of ACP prompt content. eve only supports `text`; anything else is rejected with
/// `unsupported(...)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PromptContentBlock {
    Text {
        text: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptRequest {
    pub session_id: String,
    pub prompt: Vec<PromptContentBlock>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptResponse {
    pub stop_reason: StopReason,
}

// ---- content / tool calls -----------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Text { text: String },
}

/// `session/update`'s `tool_call` shape, also reused as the return value of `toolCallForAction`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    pub tool_call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_input: Option<JsonValue>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolCallResultContent {
    Content { content: ContentBlock },
}

/// `session/update`'s `tool_call_update` shape.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallUpdate {
    pub tool_call_id: String,
    pub status: String,
    pub content: Vec<ToolCallResultContent>,
    pub raw_output: JsonValue,
}

/// `notifyUpdate(client, sessionId, update)`'s payload.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "sessionUpdate", rename_all = "snake_case")]
pub enum SessionUpdate {
    AgentMessageChunk {
        content: ContentBlock,
        #[serde(rename = "messageId")]
        message_id: String,
    },
    AgentThoughtChunk {
        content: ContentBlock,
        #[serde(rename = "messageId")]
        message_id: String,
    },
    ToolCall {
        #[serde(flatten)]
        call: ToolCall,
    },
    ToolCallUpdate {
        #[serde(flatten)]
        update: ToolCallUpdate,
    },
}

// ---- session/request_permission --------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub kind: String,
    pub name: String,
    pub option_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPermissionParams {
    pub session_id: String,
    pub tool_call: ToolCall,
    pub options: Vec<PermissionOption>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PermissionOutcome {
    Cancelled,
    Selected {
        #[serde(rename = "optionId")]
        option_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPermissionResponse {
    pub outcome: PermissionOutcome,
}

// ---- elicitation/create -------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ElicitationCreateParams {
    pub mode: String,
    pub session_id: String,
    pub message: String,
    pub requested_schema: JsonValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ElicitationCreateResponse {
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<JsonValue>,
}

// ---- outbound call context -----------------------------------------------------------------

/// Sends one outbound `notify` call over the ACP connection.
pub type NotifyFn =
    Arc<dyn Fn(&'static str, JsonValue) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;
/// Sends one outbound `request` call over the ACP connection and awaits its response.
pub type RequestFn = Arc<
    dyn Fn(&'static str, JsonValue) -> BoxFuture<'static, Result<JsonValue, RequestError>>
        + Send
        + Sync,
>;

/// Sends notifications and requests to the connected ACP client; the second argument to eve's
/// `onRequest` handlers (`AgentContext`).
#[derive(Clone)]
pub struct AgentContext {
    notify_fn: NotifyFn,
    request_fn: RequestFn,
}

impl AgentContext {
    pub fn new(notify_fn: NotifyFn, request_fn: RequestFn) -> Self {
        Self {
            notify_fn,
            request_fn,
        }
    }

    pub async fn notify(
        &self,
        method: &'static str,
        params: impl Serialize,
    ) -> Result<(), BoxError> {
        let value = serde_json::to_value(params)?;
        (self.notify_fn)(method, value).await
    }

    pub async fn request<P: Serialize, R: for<'de> Deserialize<'de>>(
        &self,
        method: &'static str,
        params: P,
    ) -> Result<R, RequestError> {
        let value = serde_json::to_value(params)
            .map_err(|error| RequestError::new(JSONRPC_INTERNAL_ERROR, error.to_string()))?;
        let response = (self.request_fn)(method, value).await?;
        serde_json::from_value(response).map_err(|error| {
            RequestError::new(
                JSONRPC_INTERNAL_ERROR,
                format!("Malformed response to {method}: {error}"),
            )
        })
    }
}

/// `notifyUpdate(client, sessionId, update)`.
pub async fn notify_update(
    client: &AgentContext,
    session_id: &str,
    update: SessionUpdate,
) -> Result<(), BoxError> {
    client
        .notify(
            methods::client::session::UPDATE,
            serde_json::json!({ "sessionId": session_id, "update": update }),
        )
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_update_flattens_tool_call_fields_at_the_top_level() {
        let update = SessionUpdate::ToolCall {
            call: ToolCall {
                tool_call_id: "call-1".into(),
                title: Some("bash".into()),
                kind: Some("other".into()),
                status: Some("pending".into()),
                raw_input: Some(serde_json::json!({"cmd": "ls"})),
            },
        };
        let value = serde_json::to_value(&update).unwrap();
        assert_eq!(value["sessionUpdate"], "tool_call");
        assert_eq!(value["toolCallId"], "call-1");
        assert_eq!(value["title"], "bash");
    }

    #[test]
    fn prompt_content_block_rejects_unknown_types_via_the_other_variant() {
        let value = serde_json::json!({"type": "image", "url": "https://example.com/x.png"});
        let block: PromptContentBlock = serde_json::from_value(value).unwrap();
        assert_eq!(block, PromptContentBlock::Other);
    }

    #[test]
    fn request_error_helpers_set_the_expected_codes() {
        let invalid = RequestError::invalid_params(serde_json::json!({"a": 1}), "bad");
        assert_eq!(invalid.code, JSONRPC_INVALID_PARAMS);
        let cancelled = RequestError::request_cancelled(serde_json::json!({}));
        assert_eq!(cancelled.code, ACP_REQUEST_CANCELLED);
    }
}
