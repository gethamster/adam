//! `adam-channel-mcp`: publishes the agent as a stateless MCP Streamable-HTTP server
//! (`public/channels/mcp.ts`, `internal/mcp/*`).
//!
//! [`channel::mcp_channel`] mounts three (or six, with OAuth resource metadata) routes: the MCP
//! RPC endpoint itself (GET/POST/DELETE) and, when the configured auth declares
//! [`adam_channel_auth::OAuthResourceOptions`], the RFC 9728
//! `/.well-known/oauth-protected-resource` metadata route (GET/HEAD/OPTIONS) plus
//! `WWW-Authenticate` challenge augmentation on 401/403 responses.
//!
//! The default channel maps MCP tool calls to four durable-invocation operations
//! (`agent_start`/`agent_get`/`agent_update`/`agent_cancel`, [`tools`]) backed by
//! [`adam_channel::invocation::WorkflowAgentInvocationExecution`] (eve's
//! `internal/invocation/*`), built per request from the route's session creator, `from`, and the
//! host-installed [`adam_channel::route_context::RouteInvocationRuns`].
//! The `tools` option publishes eligible static authored tools through the host's native
//! standalone invocation capability. Opt-in forwarded identities apply only to those tools.
//! [`mcp_channel_with_tools`] can add owner-service capabilities under the same verified route auth.

pub mod channel;
mod forwarded_principal;
pub mod http_security;
pub mod protected_resource;
mod published_tools;
pub mod streamable_http_server;
pub mod tools;
pub mod ui_resource;
pub use ui_resource::McpUiResource;

pub use channel::*;
pub use streamable_http_server::*;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
