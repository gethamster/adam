//! Experimental MCP webhook events. These helpers do not expose an HTTP route or run agents.
mod signature;

pub use signature::{create_mcp_event_secret, decode_mcp_event_secret, verify_mcp_event_signature};

/// An invalid event signing configuration. Messages never include the configured secret.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum McpEventError {
    #[error("invalid MCP event signing secret: expected 24–64 random bytes")]
    InvalidSigningSecret,
}
