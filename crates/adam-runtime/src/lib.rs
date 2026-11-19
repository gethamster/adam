//! `adam-runtime`: the runtime tier of adam (eve `runtime/*`).
//!
//! Hydrates compiled artifacts plus the linked module map into a runtime-owned recursive agent
//! graph: per-node registries (tools, hooks, subagents, sandbox, channels), the composed base
//! prompt and turn agent, model resolution, schedule registrations, and the compiled bundle
//! cache that survives durable step boundaries through the `eve.bundle` context key.

// Wall-clock reads (metadata cache TTLs, artifact mtimes) and process env reads are runtime
// configuration concerns; workflow bodies never call into these paths directly.
#![allow(
    clippy::disallowed_methods,
    clippy::result_large_err,
    clippy::large_enum_variant,
    clippy::type_complexity
)]

pub mod artifacts_source;
pub mod attributes;
pub mod bootstrap;
pub mod compiled_agent_cache;
pub mod development_lazy_prewarm;
pub mod dynamic_remote_credentials;
pub mod error;
pub mod extension_config;
pub mod graph;
pub mod hook_registry;
pub mod lifecycles;
pub mod loaders;
pub mod local_dev_capability;
pub mod model;
pub mod prompt;
pub mod registry;
pub mod resolve_agent;
pub mod resolve_agent_graph;
pub mod resolve_dynamic;
pub mod resolve_helpers;
pub mod resolve_hook;
pub mod resolve_memory;
pub mod resolve_sandbox;
pub mod resolve_tool;
pub mod runtime_context_keys;
pub mod runtime_session;
pub mod sandbox_keys;
pub mod sandbox_prewarm;
pub mod sandbox_registry;
pub mod schedules;
pub mod skills;
pub mod subagent_registry;
pub mod tool_registry;
pub mod turn;
pub mod types;
pub mod vercel_project;
pub mod workflow_reference;
pub mod workspace;

pub use artifacts_source::*;
pub use attributes::*;
pub use bootstrap::*;
pub use compiled_agent_cache::*;
pub use development_lazy_prewarm::*;
pub use error::*;
pub use extension_config::*;
pub use graph::*;
pub use hook_registry::*;
pub use loaders::*;
pub use local_dev_capability::*;
pub use model::*;
pub use prompt::*;
pub use registry::*;
pub use resolve_agent::*;
pub use resolve_agent_graph::*;
pub use resolve_dynamic::*;
pub use resolve_helpers::*;
pub use resolve_hook::*;
pub use resolve_memory::*;
pub use resolve_sandbox::*;
pub use resolve_tool::*;
pub use runtime_context_keys::*;
pub use runtime_session::*;
pub use sandbox_keys::*;
pub use sandbox_registry::*;
pub use schedules::*;
pub use skills::*;
pub use subagent_registry::*;
pub use tool_registry::*;
pub use turn::*;
pub use types::*;
pub use workflow_reference::*;
pub use workspace::*;

pub type BoxError = adam_definitions::BoxError;

/// Compiled static tool eligibility for native direct routes.
pub mod authored_tools;
