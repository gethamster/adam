//! Callable agent metadata for one workflow tool run (`execution/tools/subagent/metadata.ts`).
//!
//! The implementation lives in `adam-session` (which owns the workflow-tool run that consumes it
//! and sits below this crate); this module keeps eve's import path for callers.

pub use adam_session::tools::workflow::agent_metadata::resolve_workflow_agent_metadata;
