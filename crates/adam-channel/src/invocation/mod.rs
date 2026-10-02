//! Protocol-neutral durable agent invocations (eve `internal/invocation/*`).
//!
//! An invocation is one task-mode session started on behalf of an external caller (today the
//! MCP channel's `agent_start`/`agent_get`/`agent_update`/`agent_cancel` tools). It is bound to
//! its initiating principal through reserved workflow attributes and read back by folding a
//! bounded window of the run's persisted event stream into a compact, poll-friendly status.
//!
//! - [`agent_invocation`]: the public invocation shape (`agent-invocation.ts`).
//! - [`metadata`]: reserved attribute names, owner fingerprints and batch-scoped request ids
//!   (`attributes.ts`, `metadata.ts`).
//! - [`workflow_execution`]: [`WorkflowAgentInvocationExecution`] (`workflow-execution.ts`).
//!
//! eve's execution reads the workflow world directly (`getWorld().runs.get`, `getRun(id)`).
//! Channel crates may not depend on the session tier, so adam reaches the durable run store
//! through the [`InvocationRuns`] seam instead: the host implements it over its workflow engine
//! and hands it to routes as the [`RouteInvocationRuns`](crate::route_context::RouteInvocationRuns)
//! extension, next to the [`RouteSessionCreator`](crate::route_context::RouteSessionCreator)
//! that starts the invocation's session.

pub mod agent_invocation;
pub mod idempotency;
pub mod metadata;
pub mod workflow_execution;

#[cfg(test)]
mod workflow_execution_tests;

pub use agent_invocation::*;
pub use idempotency::*;
pub use metadata::*;
pub use workflow_execution::*;
