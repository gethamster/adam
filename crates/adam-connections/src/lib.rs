//! `adam-connections`: eve's connections tier (`public/definitions/connections/*`,
//! `runtime/connections/*`, `connections/*`, `tools/auth.ts`, `internal/mcp/*`).
//!
//! A connection is a remote toolset (an MCP server or an OpenAPI document) that the agent
//! reaches through a per-session [`registry::ConnectionRegistry`]. The registry lazily builds
//! one client per connection, resolves the caller's principal and bearer token through the
//! shared [`scoped_authorization`] flow, and — when a connection needs interactive sign-in —
//! parks the turn on a framework-owned callback URL that [`callback_route`] resumes.
//!
//! Module names mirror eve's file names one-to-one so the two trees can be reviewed side by
//! side.

// The connections tier is an I/O crate: it drives real HTTP, reads wall-clock expiry through an
// injected clock and owns its own transports. The workflow-body determinism rules in
// `clippy.toml` apply to the session workflow bodies that call it, not to this crate.
#![allow(clippy::disallowed_methods, clippy::type_complexity)]

pub mod authorization_complete_page;
pub mod authorization_context;
pub mod authorization_tokens;
pub mod callback_route;
pub mod client;
pub mod clock;
pub mod definitions;
pub mod dynamic_connections;
pub mod errors;
pub mod instance_identity;
pub mod mcp;
mod mcp_call_context;
pub mod mcp_client;
pub mod mcp_events;
mod mcp_http_client;
pub mod mcp_model_output;
pub mod mcp_sse_transport;
mod mcp_telemetry;
mod mcp_tool_response;
pub mod openapi_client;
pub mod openapi_operations;
pub mod openapi_schema;
pub mod openapi_security;
pub mod openapi_spec;
pub mod principal;
pub mod provided_arguments;
pub mod registry;
pub mod registry_access;
pub mod resolve_authorization;
pub mod resolved;
pub mod scoped_authorization;
pub mod session_context;
pub mod tool_auth;
pub mod validate_authorization;

pub use client::{ConnectionClient, ConnectionToolExecuteOptions};
pub use definitions::{
    define_dynamic_connections, define_interactive_authorization, define_mcp_client_connection,
    define_openapi_connection,
};
pub use errors::{
    ConnectionAuthError, connection_authorization_failed, connection_authorization_required,
};
pub use registry::ConnectionRegistry;
pub use resolved::ResolvedConnection;
pub use scoped_authorization::{AuthorizationExecution, ScopedAuthorization};
pub use tool_auth::{ToolAuthProvider, install_tool_authorization_factory};
pub use validate_authorization::{
    AuthorizationSpec, CredentialOwnerSpec, normalize_authorization_spec,
    validate_authorization_spec,
};
