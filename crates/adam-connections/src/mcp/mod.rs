//! MCP HTTP security helpers shared by the client and the publish-as-MCP surface
//! (`internal/mcp/*`).
//!
//! `internal/mcp/streamable-http-server.ts` publishes the *agent* as an MCP server; the plan
//! assigns that file to `adam-channel-mcp`, so only the transport guards and the RFC 9728
//! protected-resource metadata live here — the connections tier needs both to talk to a
//! protected MCP server.

pub mod http_security;
pub mod protected_resource;
