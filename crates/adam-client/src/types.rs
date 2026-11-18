//! Client-facing configuration and result types (`client/types.ts`).

use std::sync::Arc;

use adam_protocol::command_results::{
    CancelTurnResult, ResetSessionResult, SessionMaintenanceResult,
};
use adam_protocol::input::InputRequest;
use adam_protocol::json::JsonObject;
use adam_protocol::message::StreamEvent;
use adam_protocol::user_content::UserContent;
use futures::future::BoxFuture;

use crate::cancel::CancelSignal;
use crate::open_stream::{CaughtUpCallback, ReconnectPolicyResolver, StreamReconnectPolicy};
use crate::transport::RedirectPolicy;

/// Static credential value or per-request credential resolver.
#[derive(Clone)]
pub enum TokenValue {
    Static(String),
    Resolver(Arc<dyn Fn() -> BoxFuture<'static, String> + Send + Sync>),
}

impl TokenValue {
    pub fn static_value(value: impl Into<String>) -> Self {
        TokenValue::Static(value.into())
    }

    pub async fn resolve(&self) -> String {
        match self {
            TokenValue::Static(value) => value.clone(),
            TokenValue::Resolver(resolver) => resolver().await,
        }
    }
}

impl From<&str> for TokenValue {
    fn from(value: &str) -> Self {
        TokenValue::Static(value.to_string())
    }
}
impl From<String> for TokenValue {
    fn from(value: String) -> Self {
        TokenValue::Static(value)
    }
}

/// Static custom-headers map or per-request resolver.
#[derive(Clone)]
pub enum HeadersValue {
    Static(Vec<(String, String)>),
    Resolver(Arc<dyn Fn() -> BoxFuture<'static, Vec<(String, String)>> + Send + Sync>),
}

impl HeadersValue {
    pub async fn resolve(&self) -> Vec<(String, String)> {
        match self {
            HeadersValue::Static(headers) => headers.clone(),
            HeadersValue::Resolver(resolver) => resolver().await,
        }
    }
}

/// Vercel header that presents a trusted OIDC token as proof the caller is authorized for a
/// protected deployment.
pub const VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER: &str = "x-vercel-trusted-oidc-idp-token";

/// Authentication configuration for the client.
#[derive(Clone)]
pub enum ClientAuth {
    Basic {
        username: String,
        password: TokenValue,
    },
    Bearer(TokenValue),
    VercelOidc {
        token: TokenValue,
    },
}

/// Configuration for creating a new [`crate::client::Client`].
#[derive(Clone)]
pub struct ClientOptions {
    pub host: String,
    pub auth: Option<ClientAuth>,
    pub headers: Option<HeadersValue>,
    /// Defaults to refusing redirects; opt in explicitly to manual handling or following.
    pub redirect: Option<RedirectPolicy>,
}

impl ClientOptions {
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            auth: None,
            headers: None,
            redirect: None,
        }
    }
}

/// Request options for creating a conversation session before its first turn.
#[derive(Clone, Default)]
pub struct CreateSessionOptions {
    pub signal: Option<CancelSignal>,
    pub headers: Option<Vec<(String, String)>>,
}

/// Turn-scoped client/page context accepted on the message route.
pub type ClientContext = adam_protocol::message::ClientContext;

/// Options shared by message sends and HITL responses on a client session.
#[derive(Clone, Default)]
pub struct SendTurnOptions {
    pub turn_policy: Option<TurnPolicy>,
    /// Updates the session's background task delivery policy; sent only with a message.
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
    pub client_context: Option<ClientContext>,
    pub output_schema: Option<JsonObject>,
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
    pub signal: Option<CancelSignal>,
    pub headers: Option<Vec<(String, String)>>,
}

/// Policy for a message sent while the fixed session has an active turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnPolicy {
    Steer,
    Queue,
}

impl TurnPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            TurnPolicy::Steer => "steer",
            TurnPolicy::Queue => "queue",
        }
    }
}

/// Options for answering pending HITL input requests on a client session.
pub type RespondTurnOptions = SendTurnOptions;

/// Internal transport envelope used by stores and command adapters.
#[derive(Clone)]
pub enum SendTurnPayload {
    Message {
        message: UserContent,
        options: SendTurnOptions,
    },
    InputResponses {
        input_responses: Vec<adam_protocol::input::InputResponse>,
        options: RespondTurnOptions,
    },
}

impl SendTurnPayload {
    pub fn options(&self) -> &SendTurnOptions {
        match self {
            SendTurnPayload::Message { options, .. } => options,
            SendTurnPayload::InputResponses { options, .. } => options,
        }
    }
}

/// Result of requesting cancellation for a client session's active turn.
pub type CancelSessionResult = CancelTurnResult;
/// Result of requesting a context clear for a client session.
pub type ClearResult = SessionMaintenanceResult;
/// Result of requesting context compaction for a client session.
pub type CompactResult = SessionMaintenanceResult;
/// Result of terminally resetting a client session.
pub type ResetResult = ResetSessionResult;

/// Aggregated result of one message turn, returned by `MessageResponse::result`.
#[derive(Clone, Debug)]
pub struct MessageResult<TOutput = serde_json::Value> {
    pub data: Option<TOutput>,
    pub message: Option<String>,
    pub events: Vec<StreamEvent>,
    pub input_requests: Vec<InputRequest>,
    pub session_id: String,
    pub status: crate::session_utils::TurnStatus,
}

/// Serializable cursor for one fixed, ID-addressed client session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientSessionState {
    pub session_id: String,
    pub stream_index: i64,
}

/// Finite, cursor-consistent prefix of one durable session stream.
#[derive(Clone, Debug)]
pub struct SessionSnapshot {
    pub events: Vec<StreamEvent>,
    pub session: ClientSessionState,
}

/// Options for `ClientSession::stream`.
#[derive(Clone, Default)]
pub struct StreamOptions {
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
    pub start_index: Option<i64>,
    pub follow: Option<bool>,
    pub signal: Option<CancelSignal>,
}

/// Internal options for following a session while a frontend store owns the connection.
#[derive(Clone, Default)]
pub struct FollowSessionOptions {
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
    pub start_index: Option<i64>,
    pub follow: Option<bool>,
    pub signal: Option<CancelSignal>,
    pub headers: Option<Vec<(String, String)>>,
    pub on_caught_up: Option<CaughtUpCallback>,
    pub resolve_reconnect_policy: Option<ReconnectPolicyResolver>,
    /// eve's `resolveHeaders`: read on every (re)connection, falling back to `headers` when it
    /// returns `None`, so a long-lived follow picks up the latest turn's headers.
    pub resolve_headers: Option<PerRequestHeadersResolver>,
}

/// Per-connection header override read by a long-lived follow.
pub type PerRequestHeadersResolver = Arc<dyn Fn() -> Option<Vec<(String, String)>> + Send + Sync>;
