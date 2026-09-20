//! Filesystem discovery for adam agents: a side-effect-free scan of an authored agent directory
//! into the versioned discovery manifest, mirroring eve's `discover/*` module for module.
//!
//! The grammar is parameterized by [`ModuleGrammar`]: [`ModuleGrammar::rust`] discovers `.rs`
//! modules in cargo packages, [`ModuleGrammar::eve`] discovers `.ts`/`.js` modules in npm packages
//! so eve fixture trees produce byte-identical manifests.

#![forbid(unsafe_code)]

pub mod collate;
pub mod connections;
pub mod context;
pub mod diagnostics;
pub mod discover_agent;
pub mod discover_subagent;
pub mod error;
pub mod extension_compatibility;
pub mod extension_specifier;
pub mod extensions;
pub mod filesystem;
pub mod frontmatter;
pub mod grammar;
pub mod lib_sources;
pub mod lowering;
pub mod manifest;
pub mod markdown;
pub mod memory;
pub mod module_grammar;
pub mod named_source_directory;
pub mod package_manifest;
pub mod path;
pub mod project;
pub mod project_context;
pub mod project_source;
pub mod sandbox;
pub mod schedules;
pub mod skills;
pub mod slots;
pub mod testing;

pub use context::DiscoverContext;
pub use diagnostics::{DiscoverDiagnostic, DiscoverDiagnosticSeverity, DiscoverDiagnosticsSummary};
pub use discover_agent::{
    DiscoverAgentInput, DiscoverAgentResult, DiscoverRole, discover_agent, discover_agent_with,
};
pub use error::{DiscoverError, DiscoverResult};
pub use manifest::{
    AGENT_SOURCE_MANIFEST_KIND, AGENT_SOURCE_MANIFEST_VERSION, AgentSourceManifest,
};
pub use module_grammar::{ModuleGrammar, PackageLayout};
pub use project::{DiscoveryProjectLayout, ResolvedDiscoveryProject, resolve_discovery_project};
pub use project_source::{
    DiskProjectSource, MemoryProjectSource, MemoryProjectSourceInput, ProjectSource,
    ProjectSourceEntry,
};
