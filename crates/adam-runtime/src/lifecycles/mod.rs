//! Resolver-driven session lifecycles (eve `context/*-lifecycle.ts`, `context/run-step.ts`, and
//! the dispatch half of `execution/session/event-sink.ts`).
//!
//! The container plumbing these dispatchers write through lives in `adam_context::lifecycles`;
//! the dispatchers themselves live here because they need the runtime's resolved resolvers,
//! model scope and registries. [`SessionLifecycles`] bundles them into the one type the `adam`
//! facade installs on a session.

pub mod compaction;
pub mod connection_tool_lifecycle;
pub mod dynamic_connection_lifecycle;
pub mod dynamic_instruction_lifecycle;
pub mod dynamic_model_lifecycle;
pub mod dynamic_skill_lifecycle;
pub mod dynamic_subagent_config;
pub mod dynamic_subagent_lifecycle;
pub mod dynamic_tool_lifecycle;
pub mod hook_lifecycle;
pub mod memory_event_lifecycle;
pub mod memory_tool_lifecycle;
pub mod resolve_context;
pub mod run_step;
pub mod session_lifecycles;
#[cfg(test)]
pub(crate) mod test_support;

pub use compaction::*;
pub use connection_tool_lifecycle::*;
pub use dynamic_connection_lifecycle::*;
pub use dynamic_instruction_lifecycle::*;
pub use dynamic_model_lifecycle::*;
pub use dynamic_subagent_config::*;
pub use dynamic_subagent_lifecycle::*;
pub use hook_lifecycle::*;
pub use memory_event_lifecycle::*;
pub use memory_tool_lifecycle::*;
pub use resolve_context::*;
pub use run_step::*;
pub use session_lifecycles::*;

// `dynamic_skill_lifecycle` and `dynamic_tool_lifecycle` both declare `SINGLE_ENTRY_KEY`, and
// both declare a `DispatchDynamic*EventInput`; they stay behind their module paths.
pub use dynamic_skill_lifecycle::{
    DispatchDynamicSkillEventInput, dispatch_dynamic_skill_event, format_dynamic_skill_announcement,
};
pub use dynamic_tool_lifecycle::{
    DispatchDynamicToolEventInput, RefreshDynamicSessionToolsInput, ResolvedStepDynamicTools,
    StepDynamicToolsInput, dispatch_dynamic_tool_event,
    prepare_persisted_step_dynamic_tool_metadata, rebind_missing_compiled_dynamic_tool_callbacks,
    refresh_dynamic_session_tools_for_runtime_revision, replay_dynamic_session_tools,
    resolve_step_dynamic_tools, validate_durable_dynamic_tool_callbacks,
};
