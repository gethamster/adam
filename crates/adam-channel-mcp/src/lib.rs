//! `adam-channel-mcp`: publishes the agent as a stateless MCP Streamable-HTTP server
//! (`public/channels/mcp.ts`, `internal/mcp/*`).
//!
//! [`channel::mcp_channel`] mounts three (or six, with OAuth resource metadata) routes: the MCP
//! RPC endpoint itself (GET/POST/DELETE) and, when the configured auth declares
//! [`adam_channel_auth::OAuthResourceOptions`], the RFC 9728
//! `/.well-known/oauth-protected-resource` metadata route (GET/HEAD/OPTIONS) plus
//! `WWW-Authenticate` challenge augmentation on 401/403 responses.
//!
//! Every MCP tool call maps to one of four durable-invocation operations
//! (`agent_start`/`agent_get`/`agent_update`/`agent_cancel`, [`tools`]) backed by
//! [`adam_channel::invocation::WorkflowAgentInvocationExecution`] (eve's
//! `internal/invocation/*`), built per request from the route's session creator, `from`, and the
//! host-installed [`adam_channel::route_context::RouteInvocationRuns`].

pub mod channel;
pub mod http_security;
pub mod protected_resource;
pub mod streamable_http_server;
pub mod tools;
pub mod ui_resource;
pub use ui_resource::McpUiResource;

pub use channel::*;
pub use streamable_http_server::*;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
