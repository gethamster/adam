//! The adam agent compiler: composes discovered sources with framework defaults and extension
//! contributions into the versioned compiled agent manifest, mirroring eve's `compiler/*`.
//!
//! The compiler never executes agent behavior. It calls each slot module's side-effect-free
//! export constructor (through an [`loader::AuthoredModuleLoader`]) to freeze descriptions,
//! schemas, routes and flags into the manifest, then validates the artifact.

#![forbid(unsafe_code)]
#![allow(
    clippy::too_many_arguments,
    clippy::result_large_err,
    clippy::large_enum_variant
)]

#[macro_use]
pub mod error;

pub mod artifacts;
pub mod channel_route_plan;
pub mod compile_agent;
pub mod compile_from_memory;
pub mod default_tool_policy;
pub mod diagnostics;
pub mod framework_sources;
pub mod host_inventory;
pub mod loader;
pub mod manifest;
pub mod map_concurrent;
pub mod model_catalog;
pub mod module_lifecycle;
pub mod module_map;
pub mod namespace;
pub mod node_source_state;
pub mod normalize_agent_config;
pub mod normalize_channel;
pub mod normalize_connection;
pub mod normalize_helpers;
pub mod normalize_hook;
pub mod normalize_instructions;
pub mod normalize_manifest;
pub mod normalize_manifest_helpers;
pub mod normalize_memory;
pub mod normalize_sandbox;
pub mod normalize_schedule;
pub mod normalize_skill;
pub mod normalize_subagent;
pub mod normalize_tool;
pub mod project_sources;
pub mod resolve_workspace_subagent;
pub mod source_graph;
pub mod testing;
pub mod validate_artifact;
pub mod workspace_resources;

pub use compile_agent::{
    CompileAgentError, CompileAgentFailure, CompileAgentResult, compile_agent,
    compile_agent_in_workspace,
};
pub use compile_from_memory::{
    CompileFromMemoryInput, CompileFromMemoryResult, compile_from_memory,
};
pub use diagnostics::{CompilerDiagnostic, CompilerDiagnosticSource};
pub use error::{CompileError, CompileResult};
pub use loader::{AuthoredModuleLoadOptions, AuthoredModuleLoader, MapAuthoredModuleLoader};
pub use manifest::{
    COMPILED_AGENT_MANIFEST_KIND, COMPILED_AGENT_MANIFEST_VERSION, CompiledAgentManifest,
    ROOT_COMPILED_AGENT_NODE_ID,
};
pub use model_catalog::{BuiltInModelCatalog, EmptyModelCatalog, ModelCatalog};
pub use namespace::{ModuleNamespace, ModuleValue};
pub use normalize_helpers::CompileEnvironment;
pub use normalize_manifest::compile_agent_manifest;
pub use source_graph::{
    AgentSourceRegistry, ProgrammaticAgentModule, ProgrammaticAgentSource, SourceApplyTo,
    create_agent_source_registry,
};
