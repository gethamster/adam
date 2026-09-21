//! Error codes carried by delegated agent (`subagent-result`) failures
//! (`subagents/agent-handle-errors.ts`).
//!
//! The codes live in `adam-session`, which mints some of them from the background-task parent
//! layer and sits below this crate; this module keeps eve's import path for callers.

pub use adam_session::agent_handle_errors::*;
