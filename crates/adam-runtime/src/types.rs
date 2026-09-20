//! Runtime-owned definitions resolved from compiled artifacts (`runtime/types.ts`).

use std::sync::Arc;

use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentExperimentalDefinition,
    CompiledAgentLimitsDefinition, CompiledDynamicModelDefinition, CompiledRuntimeModelReference,
    CompiledSkillSourceKind, CompiledToolDefinition, CompiledWorkspaceResourceRoot,
};
use adam_compiler::source_graph::AgentSourceOwner;
use adam_definitions::agent::Reasoning;
use adam_definitions::connection::{ConnectionDefinition, DynamicConnectionResult};
use adam_definitions::dynamic::DynamicDefinition;
use adam_definitions::hook::HookDefinition;
use adam_definitions::instructions::{DynamicInstructionsResult, InstructionsRole};
use adam_definitions::memory::{MemoryDefinition, MemoryVisibility};
use adam_definitions::sandbox::{SandboxBackendSource, SandboxBootstrapFn, SandboxOnSessionFn};
use adam_definitions::skill::DynamicSkillResult;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::subagent::{DynamicSubagentResult, HeadersValue, OutboundAuthFn};
use adam_definitions::tool::{DynamicToolResult, ToolDefinition};
use adam_discover::diagnostics::DiscoverDiagnosticsSummary;
use adam_protocol::JsonObject;
use indexmap::IndexMap;

pub use adam_channel::resolved::ResolvedChannelDefinition;

/// Runtime-owned source ref describing one module-backed definition.
pub type ResolvedModuleSourceRef = ModuleSourceRef;

/// Authored instructions prompt resolved from `instructions.md` or `instructions.rs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedInstructionsDefinition {
    pub content: String,
    pub name: String,
    pub owner: AgentSourceOwner,
    pub role: InstructionsRole,
    pub logical_path: String,
    pub source_id: String,
    pub is_module: bool,
}

/// Runtime-owned skill metadata resolved from markdown, Rust, or a skill package.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSkillDefinition {
    pub name: String,
    pub description: String,
    pub markdown: String,
    pub license: Option<String>,
    pub metadata: Option<IndexMap<String, String>>,
    pub owner: AgentSourceOwner,
    pub logical_path: String,
    pub source_id: String,
    pub source_kind: CompiledSkillSourceKind,
    pub skill_id: Option<String>,
    pub skill_file_path: Option<String>,
    pub root_path: Option<String>,
}

/// Runtime-owned authored schedule: exactly one of `markdown` or `has_run`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedScheduleDefinition {
    pub cron: String,
    pub name: String,
    pub markdown: Option<String>,
    pub has_run: bool,
    pub is_module: bool,
    pub logical_path: String,
    pub source_id: String,
}

/// Runtime-owned authored connection definition.
#[derive(Clone)]
pub struct ResolvedConnectionDefinition {
    pub connection_name: String,
    pub description: String,
    pub definition: Arc<ConnectionDefinition>,
    /// Opaque identity used to pin authorization and credential state to this resolved instance.
    pub instance_id: Option<String>,
    pub source: ModuleSourceRef,
}

impl std::fmt::Debug for ResolvedConnectionDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedConnectionDefinition")
            .field("connection_name", &self.connection_name)
            .field("source", &self.source)
            .finish()
    }
}

/// Runtime-owned sandbox definition with lifecycle handlers attached.
#[derive(Clone)]
pub struct ResolvedSandboxDefinition {
    /// `None` means the runtime substitutes the default backend at session start.
    pub backend: Option<SandboxBackendSource>,
    pub bootstrap: Option<SandboxBootstrapFn>,
    pub on_session: Option<SandboxOnSessionFn>,
    pub description: Option<String>,
    pub inherits_parent: bool,
    pub revalidation_key: Option<String>,
    pub source_hash: Option<String>,
    pub source: ModuleSourceRef,
}

impl std::fmt::Debug for ResolvedSandboxDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedSandboxDefinition")
            .field("has_backend", &self.backend.is_some())
            .field("inherits_parent", &self.inherits_parent)
            .field("source", &self.source)
            .finish()
    }
}

/// Runtime-owned tool definition: a live [`ToolDefinition`] (absent for tools without an
/// executor, which are surfaced to the client and never executed by adam) plus the compiled
/// facts the harness needs.
#[derive(Clone)]
pub struct ResolvedToolDefinition {
    pub name: String,
    pub description: String,
    pub definition: Option<Arc<ToolDefinition>>,
    pub compiled: Arc<CompiledToolDefinition>,
    pub owner: AgentSourceOwner,
    pub source: ModuleSourceRef,
}

impl std::fmt::Debug for ResolvedToolDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedToolDefinition")
            .field("name", &self.name)
            .field("has_execute", &self.definition.is_some())
            .field("source", &self.source)
            .finish()
    }
}

impl ResolvedToolDefinition {
    pub fn input_schema(&self) -> Option<&JsonObject> {
        self.compiled.input_schema.as_ref()
    }
    pub fn output_schema(&self) -> Option<&JsonObject> {
        self.compiled.output_schema.as_ref()
    }
}

/// Runtime-owned hook definition with live stream-event handlers.
#[derive(Clone)]
pub struct ResolvedHookDefinition {
    pub slug: String,
    pub definition: Arc<HookDefinition>,
    pub source: ModuleSourceRef,
}

impl std::fmt::Debug for ResolvedHookDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedHookDefinition")
            .field("slug", &self.slug)
            .field("events", &self.definition.event_names())
            .finish()
    }
}

/// Dynamic subagent resolver with live handlers.
#[derive(Clone)]
pub struct ResolvedDynamicSubagentDefinition {
    pub event_names: Vec<String>,
    pub definition: Arc<DynamicDefinition<DynamicSubagentResult>>,
    pub source: ModuleSourceRef,
}

impl std::fmt::Debug for ResolvedDynamicSubagentDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedDynamicSubagentDefinition")
            .field("event_names", &self.event_names)
            .finish()
    }
}

/// Local subagent node resolved from one compiled local subagent package.
#[derive(Clone, Debug)]
pub struct ResolvedRuntimeSubagentNode {
    pub name: String,
    pub node_id: String,
    pub description: Option<String>,
    pub dynamic: Option<ResolvedDynamicSubagentDefinition>,
    pub tool: Option<bool>,
    pub source: ModuleSourceRef,
}

/// Remote subagent entry resolved from one module-backed remote definition.
#[derive(Clone)]
pub struct ResolvedRuntimeRemoteAgentNode {
    pub name: String,
    pub node_id: String,
    pub description: String,
    pub auth: Option<OutboundAuthFn>,
    pub forward_principal: bool,
    pub headers: Option<HeadersValue>,
    pub output_schema: Option<JsonObject>,
    pub path: String,
    pub tool: Option<bool>,
    pub url: String,
    pub source: ModuleSourceRef,
}

impl std::fmt::Debug for ResolvedRuntimeRemoteAgentNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedRuntimeRemoteAgentNode")
            .field("name", &self.name)
            .field("url", &self.url)
            .finish()
    }
}

/// Delegation entry exposed to the model as a subagent-shaped tool.
#[derive(Clone, Debug)]
pub enum ResolvedRuntimeDelegationNode {
    Subagent(ResolvedRuntimeSubagentNode),
    Remote(ResolvedRuntimeRemoteAgentNode),
}

impl ResolvedRuntimeDelegationNode {
    pub fn name(&self) -> &str {
        match self {
            Self::Subagent(node) => &node.name,
            Self::Remote(node) => &node.name,
        }
    }
    pub fn node_id(&self) -> &str {
        match self {
            Self::Subagent(node) => &node.node_id,
            Self::Remote(node) => &node.node_id,
        }
    }
    pub fn description(&self) -> Option<&str> {
        match self {
            Self::Subagent(node) => node.description.as_deref(),
            Self::Remote(node) => Some(&node.description),
        }
    }
    pub fn tool(&self) -> Option<bool> {
        match self {
            Self::Subagent(node) => node.tool,
            Self::Remote(node) => node.tool,
        }
    }
    pub fn source(&self) -> &ModuleSourceRef {
        match self {
            Self::Subagent(node) => &node.source,
            Self::Remote(node) => &node.source,
        }
    }
    pub fn is_remote(&self) -> bool {
        matches!(self, Self::Remote(_))
    }
}

/// Runtime-owned reference to a dynamic model resolver authored in `agent.rs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeDynamicModelReference {
    pub event_names: Vec<String>,
    pub source: ModuleSourceRef,
}

impl From<&CompiledDynamicModelDefinition> for RuntimeDynamicModelReference {
    fn from(value: &CompiledDynamicModelDefinition) -> Self {
        Self {
            event_names: value.event_names.clone(),
            source: ModuleSourceRef {
                source_kind: value.source_kind,
                logical_path: value.logical_path.clone(),
                source_id: value.source_id.clone(),
                export_name: value.export_name.clone(),
            },
        }
    }
}

/// Model configuration of a resolved agent: static or dynamic.
#[derive(Clone, Debug, PartialEq)]
pub enum ResolvedAgentModel {
    Static(CompiledRuntimeModelReference),
    Dynamic(RuntimeDynamicModelReference),
}

/// Runtime-owned additive agent configuration resolved from `agent.rs`.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedAgentDefinition {
    pub name: String,
    pub description: Option<String>,
    pub default_tools: Option<bool>,
    pub compaction: Option<CompiledAgentCompactionDefinition>,
    pub experimental: Option<CompiledAgentExperimentalDefinition>,
    pub output_schema: Option<JsonObject>,
    pub reasoning: Option<Reasoning>,
    pub source: Option<ModuleSourceRef>,
    pub tool: Option<bool>,
    pub limits: Option<CompiledAgentLimitsDefinition>,
    pub model: ResolvedAgentModel,
}

/// Stable runtime metadata preserved alongside the resolved authored agent.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedAgentMetadata {
    pub agent_root: String,
    pub app_root: String,
    pub diagnostics_summary: DiscoverDiagnosticsSummary,
}

/// Runtime resolver for dynamic tools declared via `dynamic!({ events })`.
#[derive(Clone)]
pub struct ResolvedDynamicToolResolver {
    pub slug: String,
    pub event_names: Vec<String>,
    pub definition: Arc<DynamicDefinition<DynamicToolResult>>,
    pub rebind_missing_callbacks: bool,
    pub extension_namespace: Option<String>,
    pub source: ModuleSourceRef,
}

/// Runtime resolver for dynamic connections.
#[derive(Clone)]
pub struct ResolvedDynamicConnectionResolver {
    pub slug: String,
    pub event_names: Vec<String>,
    pub definition: Arc<DynamicDefinition<DynamicConnectionResult>>,
    pub extension_namespace: Option<String>,
    pub source: ModuleSourceRef,
}

/// Runtime resolver for dynamic skills.
#[derive(Clone)]
pub struct ResolvedDynamicSkillResolver {
    pub slug: String,
    pub event_names: Vec<String>,
    pub definition: Arc<DynamicDefinition<DynamicSkillResult>>,
    pub extension_namespace: Option<String>,
    pub source: ModuleSourceRef,
}

/// Runtime resolver for dynamic instructions.
#[derive(Clone)]
pub struct ResolvedDynamicInstructionsResolver {
    pub slug: String,
    pub event_names: Vec<String>,
    pub definition: Arc<DynamicDefinition<DynamicInstructionsResult>>,
    pub source: ModuleSourceRef,
}

macro_rules! debug_resolver {
    ($($ty:ident),*) => {$(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($ty))
                    .field("slug", &self.slug)
                    .field("event_names", &self.event_names)
                    .finish()
            }
        }
    )*};
}
debug_resolver!(
    ResolvedDynamicToolResolver,
    ResolvedDynamicConnectionResolver,
    ResolvedDynamicSkillResolver,
    ResolvedDynamicInstructionsResolver
);

/// Runtime-owned memory definition.
#[derive(Clone)]
pub struct ResolvedMemoryDefinition {
    pub definition: Arc<MemoryDefinition>,
    pub description: Option<String>,
    pub slot: String,
    pub visibility: MemoryVisibility,
    pub source: ModuleSourceRef,
}

impl std::fmt::Debug for ResolvedMemoryDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedMemoryDefinition")
            .field("slot", &self.slot)
            .field("visibility", &self.visibility)
            .finish()
    }
}

/// Runtime-owned authored agent model resolved from compiler artifacts.
#[derive(Clone, Debug)]
pub struct ResolvedAgent {
    pub channels: Vec<ResolvedChannelDefinition>,
    pub config: Option<ResolvedAgentDefinition>,
    pub connections: Vec<ResolvedConnectionDefinition>,
    pub dynamic_connection_resolvers: Vec<ResolvedDynamicConnectionResolver>,
    pub dynamic_instructions_resolvers: Vec<ResolvedDynamicInstructionsResolver>,
    pub dynamic_skill_resolvers: Vec<ResolvedDynamicSkillResolver>,
    pub dynamic_tool_resolvers: Vec<ResolvedDynamicToolResolver>,
    pub metadata: ResolvedAgentMetadata,
    pub instructions: Vec<ResolvedInstructionsDefinition>,
    pub sandbox: ResolvedSandboxDefinition,
    /// Byte-free descriptor for the compiled workspace resource tree owned by this node.
    pub workspace_resource_root: CompiledWorkspaceResourceRoot,
    pub hooks: Vec<ResolvedHookDefinition>,
    pub memories: Vec<ResolvedMemoryDefinition>,
    pub skills: Vec<ResolvedSkillDefinition>,
    pub tools: Vec<ResolvedToolDefinition>,
    pub workspace_spec: crate::workspace::WorkspaceRuntimeSpec,
}
