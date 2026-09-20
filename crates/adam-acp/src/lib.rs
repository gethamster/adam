//! `adam-acp`: Agent Client Protocol (ACP) v1 over stdio (`packages/eve/src/acp/*`).
//!
//! ACP is JSON-RPC 2.0 framed as newline-delimited JSON on stdin/stdout. eve's `acp/server.ts`
//! wires a small set of agent-side methods (`initialize`, `session/new`, `session/prompt`,
//! `session/close`, `session/cancel`) to [`EveAcpAdapter`](adapter::EveAcpAdapter), which
//! translates them onto the public `adam-client` session API and projects the NDJSON event
//! stream back as `session/update` notifications (and `session/request_permission` /
//! `elicitation/create` requests for eve's own human-in-the-loop input).
//!
//! [`run_acp`] is the entry point `adam-cli`'s `acp [url]` subcommand calls; it owns exactly one
//! stdio connection for its lifetime, mirroring `runAcpServer`/`runAcpServerOnStreams`.

pub mod adapter;
pub mod jsonrpc;
pub mod line_limit;
pub mod server;

pub use adapter::{
    ERROR_CODE_BUSY, ERROR_CODE_EVE, ERROR_CODE_UNSUPPORTED, EveAcpAdapter, EveAcpAdapterOptions,
};
pub use jsonrpc::{AgentContext, PROTOCOL_VERSION, RequestError, methods};
pub use line_limit::{ACP_MAX_LINE_BYTES, LineLimitedRead};
pub use server::{AcpServerStreams, RunAcpServerOptions, run_acp, run_acp_on_streams};

/// Error type used across the ACP surface.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
