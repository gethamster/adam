//! The versioned discovery manifest (`discover/manifest.ts`), schema version 15.
//!
//! Field order in every struct is the JSON key order eve emits; the manifest is serialized with
//! `preserve_order` so goldens compare byte-for-byte.

use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::schedule::MarkdownScheduleDefinition;
use adam_definitions::skill::SkillDefinition;
use adam_definitions::source_ref::{MarkdownSourceRef, ModuleSourceRef, SkillPackageSourceKind};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::diagnostics::{
    DiscoverDiagnostic, DiscoverDiagnosticsSummary, summarize_discover_diagnostics,
};
use crate::filesystem::normalize_logical_path;
use crate::path;

/// Stable manifest kind emitted by discovery.
pub const AGENT_SOURCE_MANIFEST_KIND: &str = "eve-agent-discovery-manifest";

/// Current manifest schema version.
pub const AGENT_SOURCE_MANIFEST_VERSION: u32 = 15;

adam_protocol::literal_marker!(AgentSourceManifestKind = "eve-agent-discovery-manifest");

/// Channel source reference preserved by the discovery manifest.
pub type ChannelSourceRef = ModuleSourceRef;

/// Connection source reference preserved by the discovery manifest. Carries the explicit
/// `connectionName` so the compiler does not have to re-derive it from the logical path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionSourceRef {
    #[serde(flatten)]
    pub module: ModuleSourceRef,
    /// Authored connection name (`connections/linear.ts` → `"linear"`,
    /// `connections/linear/connection.ts` → `"linear"`).
    pub connection_name: String,
}

/// Hook source reference preserved by the discovery manifest.
pub type HookSourceRef = ModuleSourceRef;

/// Instrumentation provider source reference preserved by the discovery manifest
/// (`instrumentation/<n>.*` → one provider module per file, flat directory only).
pub type InstrumentationSourceRef = ModuleSourceRef;

/// A source that is either a lowered markdown document or an authored module.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MarkdownOrModuleSourceRef<T> {
    Markdown(MarkdownSourceRef<T>),
    Module(ModuleSourceRef),
}

impl<T> MarkdownOrModuleSourceRef<T> {
    pub fn logical_path(&self) -> &str {
        match self {
            Self::Markdown(markdown) => &markdown.logical_path,
            Self::Module(module) => &module.logical_path,
        }
    }

    pub fn source_id(&self) -> &str {
        match self {
            Self::Markdown(markdown) => &markdown.source_id,
            Self::Module(module) => &module.source_id,
        }
    }

    pub fn is_markdown(&self) -> bool {
        matches!(self, Self::Markdown(_))
    }

    pub fn as_module(&self) -> Option<&ModuleSourceRef> {
        match self {
            Self::Module(module) => Some(module),
            Self::Markdown(_) => None,
        }
    }

    pub fn as_markdown(&self) -> Option<&MarkdownSourceRef<T>> {
        match self {
            Self::Markdown(markdown) => Some(markdown),
            Self::Module(_) => None,
        }
    }
}

/// Instructions source reference preserved by discovery for compiler normalization.
pub type InstructionsSourceRef = MarkdownOrModuleSourceRef<InstructionsDefinition>;

/// Skill source reference preserved by the discovery manifest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SkillSourceRef {
    Markdown(MarkdownSourceRef<SkillDefinition>),
    Module(ModuleSourceRef),
    Package(SkillPackageSourceEntry),
}

impl SkillSourceRef {
    pub fn logical_path(&self) -> &str {
        match self {
            Self::Markdown(markdown) => &markdown.logical_path,
            Self::Module(module) => &module.logical_path,
            Self::Package(package) => &package.logical_path,
        }
    }

    pub fn source_id(&self) -> &str {
        match self {
            Self::Markdown(markdown) => &markdown.source_id,
            Self::Module(module) => &module.source_id,
            Self::Package(package) => &package.source_id,
        }
    }
}

/// An Agent Skills package (`skills/<name>/SKILL.md`) as the discovery manifest records it:
/// eve's `NamedSkillDefinition & SkillPackageSourceRef` with keys in emission order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillPackageSourceEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assets_path: Option<String>,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    pub logical_path: String,
    pub markdown: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<IndexMap<String, String>>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references_path: Option<String>,
    pub root_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scripts_path: Option<String>,
    pub skill_file_path: String,
    pub skill_id: String,
    pub source_id: String,
    pub source_kind: SkillPackageSourceKind,
}

/// Tool source reference preserved by the discovery manifest.
pub type ToolSourceRef = ModuleSourceRef;

/// Memory source reference: a module ref tagged with its slot name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemorySourceRef {
    #[serde(flatten)]
    pub module: ModuleSourceRef,
    pub slot: String,
}

/// Recursive manifest entry for a local subagent package.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalSubagentSourceRef {
    pub entry_path: String,
    pub logical_path: String,
    pub manifest: AgentSourceManifest,
    pub root_path: String,
    pub source_id: String,
    pub subagent_id: String,
}

/// Schedule source reference: a module (`schedules/<name>.ts`) or markdown with frontmatter.
pub type ScheduleSourceRef = MarkdownOrModuleSourceRef<MarkdownScheduleDefinition>;

/// Sandbox source reference: the authored `sandbox.<ext>` (or `sandbox/sandbox.<ext>`) module.
pub type SandboxSourceRef = ModuleSourceRef;

/// Sandbox workspace folder reference emitted when `agent/sandbox/workspace/` is found.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxWorkspaceFolderSourceRef {
    /// Logical path of the workspace folder relative to the agent root (`"sandbox/workspace"`).
    pub logical_path: String,
    /// Top-level entries inside the workspace folder; directories carry a trailing `/`.
    pub root_entries: Vec<String>,
    /// Stable id derived from the logical path.
    pub source_id: String,
    /// Absolute on-disk path to the workspace folder.
    pub source_path: String,
}

/// Package-local helper module preserved by the discovery manifest.
pub type LibSourceRef = ModuleSourceRef;

/// Extension mount source reference; the file basename is the mount namespace.
pub type ExtensionSourceRef = ModuleSourceRef;

/// A mounted extension resolved to its package and discovered agent-shaped source tree.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedExtensionMount {
    /// Mount namespace derived from the mount filename (e.g. `crm`).
    pub namespace: String,
    /// Package specifier the mount imports (e.g. `@acme/crm`).
    pub specifier: String,
    /// Package name from the resolved package manifest, used to scope state.
    pub package_name: String,
    /// Absolute path to the resolved package root.
    pub package_root: String,
    /// Absolute path to the extension's agent-shaped source root.
    pub source_root: String,
    /// Discovered agent-shaped source manifest for the extension.
    pub manifest: AgentSourceManifest,
    /// Runtime packages this extension requires the consuming application to externalize.
    pub external_dependencies: Vec<String>,
    /// Consumer-authored overrides discovered in the mount directory form.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overrides: Option<AgentSourceManifest>,
}

/// Subagent source reference preserved by the discovery manifest.
pub type SubagentSourceRef = LocalSubagentSourceRef;

/// Versioned source manifest emitted by discovery.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSourceManifest {
    pub agent_id: String,
    pub agent_root: String,
    pub app_root: String,
    pub channels: Vec<ChannelSourceRef>,
    pub connections: Vec<ConnectionSourceRef>,
    pub diagnostics_summary: DiscoverDiagnosticsSummary,
    pub extensions: Vec<ExtensionSourceRef>,
    pub resolved_extensions: Vec<ResolvedExtensionMount>,
    pub hooks: Vec<ModuleSourceRef>,
    /// Authored instrumentation provider modules discovered under `instrumentation/`
    /// (`internal/instrumentation-layout.ts`'s `modulePathsBySlot`; adam models these as
    /// first-class discovered/compiled sources rather than eve's ad hoc fs rescan).
    pub instrumentation: Vec<InstrumentationSourceRef>,
    pub memories: Vec<MemorySourceRef>,
    pub instructions: Vec<InstructionsSourceRef>,
    pub lib: Vec<LibSourceRef>,
    pub kind: AgentSourceManifestKind,
    pub sandbox: Option<SandboxSourceRef>,
    pub sandbox_workspaces: Vec<SandboxWorkspaceFolderSourceRef>,
    pub schedules: Vec<ScheduleSourceRef>,
    pub skills: Vec<SkillSourceRef>,
    pub tools: Vec<ModuleSourceRef>,
    pub version: u32,
    pub subagents: Vec<SubagentSourceRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_module: Option<ModuleSourceRef>,
}

/// Input used to build a discovery manifest with stable defaults.
#[derive(Clone, Debug, Default)]
pub struct CreateAgentSourceManifestInput {
    pub agent_id: Option<String>,
    pub agent_root: String,
    pub app_root: String,
    pub channels: Vec<ChannelSourceRef>,
    pub connections: Vec<ConnectionSourceRef>,
    pub config_module: Option<ModuleSourceRef>,
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub extensions: Vec<ExtensionSourceRef>,
    pub resolved_extensions: Vec<ResolvedExtensionMount>,
    pub hooks: Vec<ModuleSourceRef>,
    pub instrumentation: Vec<InstrumentationSourceRef>,
    pub memories: Vec<MemorySourceRef>,
    pub lib: Vec<LibSourceRef>,
    /// Optional package name read from the app root's package manifest; preferred over
    /// `basename(appRoot)` for agent id derivation.
    pub package_name: Option<String>,
    pub instructions: Vec<InstructionsSourceRef>,
    pub sandbox: Option<SandboxSourceRef>,
    pub sandbox_workspaces: Vec<SandboxWorkspaceFolderSourceRef>,
    pub schedules: Vec<ScheduleSourceRef>,
    pub skills: Vec<SkillSourceRef>,
    pub tools: Vec<ModuleSourceRef>,
    pub subagents: Vec<SubagentSourceRef>,
}

/// Creates a versioned discovery manifest with stable empty-array defaults.
pub fn create_agent_source_manifest(input: CreateAgentSourceManifestInput) -> AgentSourceManifest {
    let app_root = path::resolve(&input.app_root);
    let agent_root = path::resolve(&input.agent_root);
    AgentSourceManifest {
        agent_id: input.agent_id.unwrap_or_else(|| {
            derive_agent_id_from_roots(&app_root, &agent_root, input.package_name.as_deref())
        }),
        agent_root,
        app_root,
        channels: input.channels,
        connections: input.connections,
        diagnostics_summary: summarize_discover_diagnostics(&input.diagnostics),
        extensions: input.extensions,
        resolved_extensions: input.resolved_extensions,
        hooks: input.hooks,
        instrumentation: input.instrumentation,
        memories: input.memories,
        instructions: input.instructions,
        lib: input.lib,
        kind: AgentSourceManifestKind,
        sandbox: input.sandbox,
        sandbox_workspaces: input.sandbox_workspaces,
        schedules: input.schedules,
        skills: input.skills,
        tools: input.tools,
        version: AGENT_SOURCE_MANIFEST_VERSION,
        subagents: input.subagents,
        config_module: input.config_module,
    }
}

/// Derives a stable agent id from the resolved app and agent roots.
pub fn derive_agent_id_from_roots(
    app_root: &str,
    agent_root: &str,
    package_name: Option<&str>,
) -> String {
    let relative_agent_root = normalize_logical_path(&path::relative(app_root, agent_root));
    if relative_agent_root.is_empty()
        || relative_agent_root == "."
        || relative_agent_root == "agent"
    {
        return package_name
            .map(str::to_string)
            .unwrap_or_else(|| path::basename(app_root));
    }
    path::basename(agent_root)
}

/// Creates a stable path-derived source id for manifest entries.
pub fn create_path_derived_source_id(logical_path: &str) -> String {
    normalize_logical_path(logical_path)
}

/// Creates a module source ref while omitting optional undefined fields.
pub fn create_module_source_ref(logical_path: &str) -> ModuleSourceRef {
    let logical_path = normalize_logical_path(logical_path);
    ModuleSourceRef {
        source_kind: Default::default(),
        source_id: create_path_derived_source_id(&logical_path),
        logical_path,
        export_name: None,
    }
}

/// Creates a module source ref with an explicit source id and/or export name.
pub fn create_module_source_ref_with(
    logical_path: &str,
    source_id: Option<&str>,
    export_name: Option<&str>,
) -> ModuleSourceRef {
    let mut module = create_module_source_ref(logical_path);
    if let Some(source_id) = source_id {
        module.source_id = source_id.to_string();
    }
    module.export_name = export_name.map(str::to_string);
    module
}

/// Creates a connection source ref tagged with its authored name.
pub fn create_connection_source_ref(
    connection_name: &str,
    logical_path: &str,
) -> ConnectionSourceRef {
    ConnectionSourceRef {
        module: create_module_source_ref(logical_path),
        connection_name: connection_name.to_string(),
    }
}

/// Input used to build a manifest-ready local subagent source ref.
pub struct CreateLocalSubagentSourceRefInput {
    pub entry_path: String,
    pub logical_path: String,
    pub manifest: AgentSourceManifest,
    pub root_path: String,
    pub source_id: Option<String>,
    pub subagent_id: String,
}

/// Creates a local subagent source ref while omitting optional undefined fields.
pub fn create_local_subagent_source_ref(
    input: CreateLocalSubagentSourceRefInput,
) -> LocalSubagentSourceRef {
    let logical_path = normalize_logical_path(&input.logical_path);
    LocalSubagentSourceRef {
        entry_path: input.entry_path,
        source_id: input
            .source_id
            .unwrap_or_else(|| create_path_derived_source_id(&logical_path)),
        logical_path,
        manifest: input.manifest,
        root_path: input.root_path,
        subagent_id: input.subagent_id,
    }
}

/// Input used to build a manifest-ready skill package source ref.
#[derive(Clone, Debug, Default)]
pub struct CreateSkillPackageSourceRefInput {
    pub assets_path: Option<String>,
    pub description: String,
    pub license: Option<String>,
    pub logical_path: String,
    pub markdown: String,
    pub metadata: Option<IndexMap<String, String>>,
    pub name: String,
    pub references_path: Option<String>,
    pub root_path: String,
    pub scripts_path: Option<String>,
    pub skill_file_path: String,
    pub skill_id: String,
    pub source_id: String,
}

/// Creates a skill package source ref while omitting optional undefined fields.
pub fn create_skill_package_source_ref(
    input: CreateSkillPackageSourceRefInput,
) -> SkillPackageSourceEntry {
    SkillPackageSourceEntry {
        assets_path: input.assets_path,
        description: input.description,
        license: input.license,
        logical_path: normalize_logical_path(&input.logical_path),
        markdown: input.markdown,
        metadata: input.metadata,
        name: input.name,
        references_path: input.references_path,
        root_path: input.root_path,
        scripts_path: input.scripts_path,
        skill_file_path: input.skill_file_path,
        skill_id: input.skill_id,
        source_id: input.source_id,
        source_kind: SkillPackageSourceKind,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_agent_ids() {
        assert_eq!(
            derive_agent_id_from_roots("/app", "/app/agent", Some("pkg")),
            "pkg"
        );
        assert_eq!(
            derive_agent_id_from_roots("/app", "/app/agent", None),
            "app"
        );
        assert_eq!(derive_agent_id_from_roots("/app", "/app", None), "app");
        assert_eq!(
            derive_agent_id_from_roots("/app", "/app/agents/x", Some("pkg")),
            "x"
        );
    }

    #[test]
    fn manifest_serializes_in_eve_key_order() {
        let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
            agent_root: "/memory/app/agent".into(),
            app_root: "/memory/app".into(),
            package_name: Some("memory-agent".into()),
            config_module: Some(create_module_source_ref("agent.ts")),
            ..Default::default()
        });
        let json = serde_json::to_string(&manifest).unwrap();
        let keys: Vec<&str> =
            serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(&json)
                .unwrap()
                .keys()
                .map(|k| k.as_str())
                .collect::<Vec<_>>()
                .into_iter()
                .map(|k| Box::leak(k.to_string().into_boxed_str()) as &str)
                .collect();
        assert_eq!(
            keys,
            [
                "agentId",
                "agentRoot",
                "appRoot",
                "channels",
                "connections",
                "diagnosticsSummary",
                "extensions",
                "resolvedExtensions",
                "hooks",
                "instrumentation",
                "memories",
                "instructions",
                "lib",
                "kind",
                "sandbox",
                "sandboxWorkspaces",
                "schedules",
                "skills",
                "tools",
                "version",
                "subagents",
                "configModule"
            ]
        );
        assert!(json.contains(
            "\"sourceKind\":\"module\",\"logicalPath\":\"agent.ts\",\"sourceId\":\"agent.ts\""
        ));
    }
}
