//! `adam`: the facade crate an agent depends on.
//!
//! An agent crate authors its slots under `agent/` with the macros re-exported here
//! (`adam::agent!`, `#[adam::tool]`, ...), links them with `adam_build::agent()` in `build.rs`,
//! and starts with `adam::main!()`. This crate re-exports the definition types, the framework
//! tools, model helpers and the binary entry point.
#![allow(clippy::disallowed_methods)]
// `CompileAgentFailure` is the compiler's own error type; callers see it once per process.
#![allow(clippy::result_large_err)]

#[doc(hidden)]
pub mod __private;
pub mod approval;
pub mod channels;
pub mod compile;
pub mod connections;
pub mod entry;
pub mod instrumentation;
pub mod link;
pub mod models;
pub mod self_modification;
pub mod serve;
pub mod subagents;
pub mod workspace_serve;

pub use adam_channel as channel;
pub use adam_context as context;
pub use adam_definitions::*;
#[cfg(feature = "git")]
pub use adam_git as git;
pub use adam_host as host;
pub use adam_instrumentation::InstrumentationProviderDefinition;
pub use adam_macros::*;
pub use adam_memory as memory;
pub use adam_model as model;
pub use adam_protocol::{
    False, InvalidSessionHistoryError, JsonObject, JsonValue, Limit, ModelMessage,
    SessionHistoryMessage, SessionHistoryRole, UserContent,
};
pub use adam_runtime as runtime;
pub use adam_session as session;
pub use adam_tools as tools;
pub use adam_tools::web_search;
pub use adam_workflow as workflow;

/// Everything an agent crate typically needs in scope.
pub mod prelude {
    pub use crate::{
        AgentDefinition, AgentModel, Approval, Export, InstructionsDefinition, JsonObject,
        JsonValue, Reasoning, ScheduleDefinition, SkillDefinition, ToolContext, ToolDefinition,
        ToolError, ToolInputResponseStatus, WorkflowAskOptions, WorkflowToolContext,
    };
    pub use adam_macros::*;
    pub use schemars::JsonSchema;
    pub use serde::{Deserialize, Serialize};
}

pub use schemars;
pub use serde;
pub use serde_json;
