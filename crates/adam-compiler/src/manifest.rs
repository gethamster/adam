//! The versioned compiled manifest (`compiler/manifest.ts`), schema version 50.
//!
//! Field order in every struct is the key order eve's compiler emits so serialized artifacts
//! compare byte-for-byte; `deny_unknown_fields` reproduces the strict zod object schemas.

use adam_definitions::agent::{ModelRouting, PromptCacheTtl, Reasoning, WorkflowRetention};
use adam_definitions::channel::{ChannelRouteMethod, NormalizedChannelCorsOptions};
use adam_definitions::connection::ConnectionProtocol;
use adam_definitions::instructions::InstructionsRole;
use adam_definitions::memory::MemoryVisibility;
use adam_definitions::schedule_collection::{ScheduleOperation, ScheduleToolExposure};
use adam_definitions::skill::SkillFileContent;
use adam_definitions::source_ref::{ModuleSourceKind, ModuleSourceRef};
use adam_definitions::tool::{CompiledToolBehavior, WorkflowProgramOptions};
use adam_discover::diagnostics::DiscoverDiagnosticsSummary;
use adam_protocol::{JsonObject, Limit};
use indexmap::IndexMap;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};

use crate::error::CompileResult;
use crate::source_graph::{
    AgentSourceComposition, AgentSourceDescriptor, AgentSourceOwner, CompiledModuleBinding,
};
use crate::validate_artifact::{
    ResourceValidationOptions, validate_compiled_agent_manifest, validate_compiled_agent_resources,
};

/// Stable manifest kind emitted by the compiler for runtime loading.
pub const COMPILED_AGENT_MANIFEST_KIND: &str = "eve-agent-compiled-manifest";
/// Stable node id used by compiled artifacts for the root authored agent.
pub const ROOT_COMPILED_AGENT_NODE_ID: &str = "__root__";
/// Current compiled manifest schema version.
pub const COMPILED_AGENT_MANIFEST_VERSION: u32 = 50;

adam_protocol::literal_marker!(CompiledAgentManifestKind = "eve-agent-compiled-manifest");
adam_protocol::literal_marker!(ChannelEntryKind = "channel");
adam_protocol::literal_marker!(OptionsMethod = "OPTIONS");
adam_protocol::literal_marker!(ResourceBackingKind = "resource");
adam_protocol::literal_marker!(BackgroundExecution = "background");

/// Active compiled channel entry backed by an authored channel module.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledChannelDefinition {
    pub kind: ChannelEntryKind,
    pub name: String,
    pub logical_path: String,
    pub method: ChannelRouteMethod,
    pub url_path: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cors: Option<NormalizedChannelCorsOptions>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledChannelPreflightDefinition {
    pub cors: NormalizedChannelCorsOptions,
    pub method: OptionsMethod,
    pub source_ids: Vec<String>,
    pub url_path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledShadowedChannelRoute {
    pub method: ChannelRouteMethod,
    pub source: AgentSourceDescriptor,
    pub url_path: String,
    pub winner_source_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompiledChannelRoutePlan {
    pub effective: Vec<CompiledChannelDefinition>,
    pub preflight: Vec<CompiledChannelPreflightDefinition>,
    pub shadowed: Vec<CompiledShadowedChannelRoute>,
}

/// Serializable runtime model reference with compile-time routing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledRuntimeModelReference {
    pub id: String,
    pub routing: ModelRouting,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_options: Option<IndexMap<String, JsonObject>>,
    /// Authored `model_options.prompt_cache_ttl`; unset keeps the provider default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_ttl: Option<PromptCacheTtl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<CompiledModelSourceRef>,
}

/// The config module a source-backed model instance came from (`exportName` first).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledModelSourceRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub source_kind: ModuleSourceKind,
    pub logical_path: String,
    pub source_id: String,
}

/// Dynamic model resolver source preserved in the compiled manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledDynamicModelDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub source_kind: ModuleSourceKind,
    pub logical_path: String,
    pub source_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledAgentBuildDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_dependencies: Option<Vec<String>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledAgentCompactionDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<CompiledRuntimeModelReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_percent: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledAgentWorkflowDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_calls_per_step: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<WorkflowRetention>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub world: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledAgentExperimentalDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<CompiledAgentWorkflowDefinition>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CompiledAgentLimitsDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_timeout_ms: Option<Limit<u64>>,
    /// `true` requires the live authored callback; `false` explicitly disables the guard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_usage: Option<bool>,
}

impl<'de> Deserialize<'de> for CompiledAgentLimitsDefinition {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct WireLimits {
            #[serde(default)]
            session_timeout_ms: Option<Limit<u64>>,
            #[serde(default, deserialize_with = "deserialize_session_usage_marker")]
            session_usage: Option<bool>,
        }
        let limits = WireLimits::deserialize(deserializer).map_err(|error| {
            serde::de::Error::custom(format!(
                "{error}. Rebuild the compiled agent with the current session_usage policy configuration"
            ))
        })?;
        Ok(Self {
            session_timeout_ms: limits.session_timeout_ms,
            session_usage: limits.session_usage,
        })
    }
}

fn deserialize_session_usage_marker<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<bool>, D::Error> {
    // An absent field is the default policy; a present null is not an absent callback marker.
    bool::deserialize(deserializer).map(Some)
}

/// Compiled agent configuration: static or dynamic model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledAgentDefinition {
    /// Whether the authored config must be loaded for its live approval policy.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_approval: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<CompiledAgentBuildDefinition>,
    pub compaction: CompiledAgentCompactionDefinition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experimental: Option<CompiledAgentExperimentalDefinition>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<Reasoning>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<CompiledAgentLimitsDefinition>,
    pub source: ModuleSourceRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<CompiledRuntimeModelReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamic_model: Option<CompiledDynamicModelDefinition>,
}

impl CompiledAgentDefinition {
    pub fn external_dependencies(&self) -> Option<&Vec<String>> {
        self.build.as_ref()?.external_dependencies.as_ref()
    }
}

/// Normalized instructions prompt preserved in the compiled manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompiledInstructionsDefinition {
    Markdown {
        name: String,
        logical_path: String,
        owner: AgentSourceOwner,
        content: String,
        role: InstructionsRole,
        source_id: String,
    },
    Module {
        name: String,
        logical_path: String,
        content: String,
        role: InstructionsRole,
        source_id: String,
    },
}

impl CompiledInstructionsDefinition {
    pub fn name(&self) -> &str {
        match self {
            Self::Markdown { name, .. } | Self::Module { name, .. } => name,
        }
    }
    pub fn source_id(&self) -> &str {
        match self {
            Self::Markdown { source_id, .. } | Self::Module { source_id, .. } => source_id,
        }
    }
    pub fn logical_path(&self) -> &str {
        match self {
            Self::Markdown { logical_path, .. } | Self::Module { logical_path, .. } => logical_path,
        }
    }
    pub fn content(&self) -> &str {
        match self {
            Self::Markdown { content, .. } | Self::Module { content, .. } => content,
        }
    }
    pub fn role(&self) -> InstructionsRole {
        match self {
            Self::Markdown { role, .. } | Self::Module { role, .. } => *role,
        }
    }
    pub fn is_module(&self) -> bool {
        matches!(self, Self::Module { .. })
    }
}

impl Serialize for CompiledInstructionsDefinition {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        match self {
            Self::Markdown {
                name,
                logical_path,
                owner,
                content,
                role,
                source_id,
            } => {
                map.serialize_entry("name", name)?;
                map.serialize_entry("logicalPath", logical_path)?;
                map.serialize_entry("owner", owner)?;
                map.serialize_entry("content", content)?;
                map.serialize_entry("role", role)?;
                map.serialize_entry("sourceId", source_id)?;
                map.serialize_entry("sourceKind", "markdown")?;
            }
            Self::Module {
                name,
                logical_path,
                content,
                role,
                source_id,
            } => {
                map.serialize_entry("name", name)?;
                map.serialize_entry("logicalPath", logical_path)?;
                map.serialize_entry("content", content)?;
                map.serialize_entry("role", role)?;
                map.serialize_entry("sourceId", source_id)?;
                map.serialize_entry("sourceKind", "module")?;
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for CompiledInstructionsDefinition {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Raw {
            name: String,
            logical_path: String,
            #[serde(default)]
            owner: Option<AgentSourceOwner>,
            content: String,
            role: InstructionsRole,
            source_id: String,
            source_kind: String,
        }
        let raw = Raw::deserialize(deserializer)?;
        match raw.source_kind.as_str() {
            "markdown" => Ok(Self::Markdown {
                name: raw.name,
                logical_path: raw.logical_path,
                owner: raw.owner.ok_or_else(|| {
                    serde::de::Error::custom("markdown instructions require an owner")
                })?,
                content: raw.content,
                role: raw.role,
                source_id: raw.source_id,
            }),
            "module" => Ok(Self::Module {
                name: raw.name,
                logical_path: raw.logical_path,
                content: raw.content,
                role: raw.role,
                source_id: raw.source_id,
            }),
            other => Err(serde::de::Error::custom(format!(
                "unknown instructions sourceKind \"{other}\""
            ))),
        }
    }
}

/// Normalized skill preserved in the compiled manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompiledSkillDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assets_path: Option<String>,
    pub description: String,
    /// Extra package files from module-backed skills; stripped when workspace resources are
    /// materialized. Never present in serialized artifacts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<std::collections::BTreeMap<String, SkillFileContent>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    pub logical_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<AgentSourceOwner>,
    pub markdown: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<IndexMap<String, String>>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scripts_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_file_path: Option<String>,
    pub source_id: String,
    pub source_kind: CompiledSkillSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CompiledSkillSourceKind {
    Markdown,
    Module,
    SkillPackage,
}

impl CompiledSkillDefinition {
    pub fn is_module(&self) -> bool {
        self.source_kind == CompiledSkillSourceKind::Module
    }
}

/// Selects one declared scope of an actual source-bound schedule definition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledScheduleNamedScope {
    pub definition: String,
    pub name: String,
}

/// A source-bound dynamic collection, distinct from an authored cron registration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledScheduleCollectionDefinition {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub input_schema: JsonObject,
    pub provider_kind: String,
    pub source_id: String,
    pub logical_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub tool: ScheduleToolExposure,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub named_scope: Option<CompiledScheduleNamedScope>,
}

impl CompiledScheduleCollectionDefinition {
    /// The shared root tool family, independent of a child's persisted collection ID.
    pub fn tool_slot(&self) -> String {
        let root = self
            .named_scope
            .as_ref()
            .map_or(self.name.as_str(), |scope| scope.definition.as_str());
        format!("schedule__{}", root.replace('/', "-"))
    }

    /// The ordinary model-visible management tools declared by this collection.
    pub fn generated_tool_names(&self) -> Vec<String> {
        if self.tool != ScheduleToolExposure::Direct {
            return Vec::new();
        }
        let slot = self.tool_slot();
        ScheduleOperation::ALL
            .into_iter()
            .map(|operation| format!("{slot}__{}", operation.as_str()))
            .collect()
    }
}

/// Normalized schedule preserved in the compiled manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledScheduleDefinition {
    pub cron: String,
    pub has_run: bool,
    pub logical_path: String,
    pub name: String,
    pub source_id: String,
    pub source_kind: CompiledScheduleSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub markdown: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<AgentSourceOwner>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompiledScheduleSourceKind {
    Markdown,
    Module,
}

impl CompiledScheduleDefinition {
    pub fn is_module(&self) -> bool {
        self.source_kind == CompiledScheduleSourceKind::Module
    }
}

/// Normalized sandbox metadata preserved in the compiled manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledSandboxDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherits_parent: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revalidation_key: Option<String>,
    pub source_hash: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledSandboxWorkspace {
    pub logical_path: String,
    pub root_entries: Vec<String>,
    pub source_id: String,
    pub source_path: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledWorkspaceResourceRoot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<String>,
    pub logical_path: String,
    pub root_entries: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompiledVercelConnectMarker {
    pub connector: String,
}

/// Normalized connection metadata preserved in the compiled manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledConnectionDefinition {
    pub connection_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
    pub description: String,
    pub protocol: ConnectionProtocol,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vercel_connect: Option<CompiledVercelConnectMarker>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledDynamicConnectionDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub slug: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension_namespace: Option<String>,
}

/// Normalized tool metadata preserved in the compiled manifest.
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledToolDefinition {
    pub available_in_subagents: Option<bool>,
    pub behavior: Option<CompiledToolBehavior>,
    pub description: String,
    pub execution: Option<BackgroundExecution>,
    pub export_name: Option<String>,
    pub has_execute: bool,
    pub has_model_output_projection: bool,
    /// `None` serializes as JSON `null`.
    pub input_schema: Option<JsonObject>,
    pub logical_path: String,
    pub name: String,
    pub output_schema: Option<JsonObject>,
    pub requires_approval: bool,
    pub source_id: String,
    pub workflow_program: Option<WorkflowProgramOptions>,
    /// Provider-managed web search entries serialize `requiresApproval` after `sourceKind`.
    pub web_search_layout: bool,
}

impl Serialize for CompiledToolDefinition {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        if let Some(value) = &self.available_in_subagents {
            map.serialize_entry("availableInSubagents", value)?;
        }
        if let Some(value) = &self.behavior {
            map.serialize_entry("behavior", value)?;
        }
        map.serialize_entry("description", &self.description)?;
        if let Some(value) = &self.execution {
            map.serialize_entry("execution", value)?;
        }
        if let Some(value) = &self.export_name {
            map.serialize_entry("exportName", value)?;
        }
        map.serialize_entry("hasExecute", &self.has_execute)?;
        map.serialize_entry(
            "hasModelOutputProjection",
            &self.has_model_output_projection,
        )?;
        map.serialize_entry("inputSchema", &self.input_schema)?;
        map.serialize_entry("logicalPath", &self.logical_path)?;
        map.serialize_entry("name", &self.name)?;
        if !self.web_search_layout {
            if let Some(value) = &self.output_schema {
                map.serialize_entry("outputSchema", value)?;
            }
            map.serialize_entry("requiresApproval", &self.requires_approval)?;
        }
        map.serialize_entry("sourceId", &self.source_id)?;
        map.serialize_entry("sourceKind", "module")?;
        if self.web_search_layout {
            map.serialize_entry("requiresApproval", &self.requires_approval)?;
        }
        if let Some(value) = &self.workflow_program {
            map.serialize_entry("workflowProgram", value)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for CompiledToolDefinition {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Raw {
            #[serde(default)]
            available_in_subagents: Option<bool>,
            #[serde(default)]
            behavior: Option<CompiledToolBehavior>,
            description: String,
            #[serde(default)]
            execution: Option<BackgroundExecution>,
            #[serde(default)]
            export_name: Option<String>,
            has_execute: bool,
            has_model_output_projection: bool,
            input_schema: Option<JsonObject>,
            logical_path: String,
            name: String,
            #[serde(default)]
            output_schema: Option<JsonObject>,
            requires_approval: bool,
            source_id: String,
            #[allow(dead_code)]
            source_kind: ModuleSourceKind,
            #[serde(default)]
            workflow_program: Option<WorkflowProgramOptions>,
        }
        let raw = Raw::deserialize(deserializer)?;
        let web_search_layout = matches!(
            raw.behavior.as_ref().and_then(|b| b.handling.as_ref()),
            Some(adam_definitions::tool::CompiledToolHandling::ProviderTool { .. })
        );
        Ok(Self {
            available_in_subagents: raw.available_in_subagents,
            behavior: raw.behavior,
            description: raw.description,
            execution: raw.execution,
            export_name: raw.export_name,
            has_execute: raw.has_execute,
            has_model_output_projection: raw.has_model_output_projection,
            input_schema: raw.input_schema,
            logical_path: raw.logical_path,
            name: raw.name,
            output_schema: raw.output_schema,
            requires_approval: raw.requires_approval,
            source_id: raw.source_id,
            workflow_program: raw.workflow_program,
            web_search_layout,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledDynamicToolDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebind_missing_callbacks: Option<bool>,
    pub slug: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension_namespace: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledMemoryDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub slot: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
    pub visibility: MemoryVisibility,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledDynamicSkillDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub slug: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension_namespace: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledDynamicInstructionsDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub slug: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledHookDefinition {
    pub event_names: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub slug: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
}

/// One mounted extension recorded on a compiled agent manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledExtensionMount {
    pub external_dependencies: Vec<String>,
    pub mount_logical_path: String,
    pub mount_source_id: String,
    pub namespace: String,
    pub package_name: String,
    pub package_namespace: String,
    pub source_root: String,
}

/// Resource backing of a subagent or remote agent node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResourceBacking {
    pub kind: ResourceBackingKind,
    pub source_path: String,
}

/// Remote subagent entry owned by one compiled agent node manifest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledRemoteAgentNode {
    pub backing: ResourceBacking,
    pub binding: CompiledModuleBinding,
    pub description: String,
    pub entry_path: String,
    pub logical_path: String,
    pub name: String,
    pub node_id: String,
    pub owner: AgentSourceOwner,
    pub parent_node_id: String,
    #[serde(
        default,
        skip_serializing_if = "adam_definitions::subagent::RemoteAgentProtocol::is_native_unversioned"
    )]
    pub remote_protocol: adam_definitions::subagent::RemoteAgentProtocol,
    pub path: String,
    pub root_path: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<bool>,
    /// Absent when the definition's `url` is resolved at runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledDynamicSubagentDefinition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<CompiledAgentBuildDefinition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub source_id: String,
    pub source_kind: ModuleSourceKind,
}

/// Filesystem-owned resources shared by every compiled node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledAgentResources {
    pub agent_root: String,
    pub app_root: String,
    pub bindings: IndexMap<String, CompiledModuleBinding>,
    pub channel_routes: CompiledChannelRoutePlan,
    pub connections: Vec<CompiledConnectionDefinition>,
    #[serde(default)]
    pub dynamic_connections: Vec<CompiledDynamicConnectionDefinition>,
    pub diagnostics_summary: DiscoverDiagnosticsSummary,
    pub source_composition: AgentSourceComposition,
    #[serde(default)]
    pub dynamic_instructions: Vec<CompiledDynamicInstructionsDefinition>,
    #[serde(default)]
    pub dynamic_skills: Vec<CompiledDynamicSkillDefinition>,
    #[serde(default)]
    pub dynamic_tools: Vec<CompiledDynamicToolDefinition>,
    #[serde(default)]
    pub extension_mounts: Vec<CompiledExtensionMount>,
    pub hooks: Vec<CompiledHookDefinition>,
    #[serde(default)]
    pub memories: Vec<CompiledMemoryDefinition>,
    #[serde(default)]
    pub instructions: Vec<CompiledInstructionsDefinition>,
    pub remote_agents: Vec<CompiledRemoteAgentNode>,
    pub sandbox: CompiledSandboxDefinition,
    pub sandbox_workspaces: Vec<CompiledSandboxWorkspace>,
    pub schedules: Vec<CompiledScheduleDefinition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schedule_collections: Vec<CompiledScheduleCollectionDefinition>,
    pub skills: Vec<CompiledSkillDefinition>,
    pub tools: Vec<CompiledToolDefinition>,
    pub workspace_resource_root: CompiledWorkspaceResourceRoot,
}

impl CompiledAgentResources {
    /// A real selected root tool or disabled source replaces the whole generated family.
    pub fn schedule_tool_family_overridden(
        &self,
        collection: &CompiledScheduleCollectionDefinition,
    ) -> bool {
        let slot = format!("tools/{}", collection.tool_slot());
        self.bindings.values().any(|binding| {
            crate::source_graph::canonical_source_slot(&binding.logical_path)
                .ok()
                .as_deref()
                == Some(slot.as_str())
        }) || self.source_composition.entries.iter().any(|entry| {
            entry.is_disabled()
                && crate::source_graph::canonical_source_slot(&entry.source().logical_path)
                    .ok()
                    .as_deref()
                    == Some(slot.as_str())
        })
    }
}

/// One non-recursive compiled authored agent payload (resources + config).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompiledAgentNodeManifest {
    #[serde(flatten)]
    pub resources: CompiledAgentResources,
    pub config: CompiledAgentDefinition,
}

/// A compiled subagent node: static (with config) or dynamic (with a config resolver).
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledSubagentNode {
    pub backing: ResourceBacking,
    pub entry_path: String,
    pub logical_path: String,
    pub name: String,
    pub node_id: String,
    pub owner: AgentSourceOwner,
    pub parent_node_id: String,
    pub root_path: String,
    pub source_id: String,
    pub export_name: Option<String>,
    pub agent: CompiledSubagentAgent,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CompiledSubagentAgent {
    Static {
        agent: CompiledAgentNodeManifest,
        description: String,
    },
    Dynamic {
        agent: CompiledAgentResources,
        config_resolver: CompiledDynamicSubagentDefinition,
    },
}

impl CompiledSubagentNode {
    pub fn resources(&self) -> &CompiledAgentResources {
        match &self.agent {
            CompiledSubagentAgent::Static { agent, .. } => &agent.resources,
            CompiledSubagentAgent::Dynamic { agent, .. } => agent,
        }
    }
    pub fn resources_mut(&mut self) -> &mut CompiledAgentResources {
        match &mut self.agent {
            CompiledSubagentAgent::Static { agent, .. } => &mut agent.resources,
            CompiledSubagentAgent::Dynamic { agent, .. } => agent,
        }
    }
    pub fn config(&self) -> Option<&CompiledAgentDefinition> {
        match &self.agent {
            CompiledSubagentAgent::Static { agent, .. } => Some(&agent.config),
            CompiledSubagentAgent::Dynamic { .. } => None,
        }
    }
    pub fn config_resolver(&self) -> Option<&CompiledDynamicSubagentDefinition> {
        match &self.agent {
            CompiledSubagentAgent::Dynamic {
                config_resolver, ..
            } => Some(config_resolver),
            CompiledSubagentAgent::Static { .. } => None,
        }
    }
}

impl Serialize for CompiledSubagentNode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("backing", &self.backing)?;
        map.serialize_entry("entryPath", &self.entry_path)?;
        map.serialize_entry("logicalPath", &self.logical_path)?;
        map.serialize_entry("name", &self.name)?;
        map.serialize_entry("nodeId", &self.node_id)?;
        map.serialize_entry("owner", &self.owner)?;
        map.serialize_entry("parentNodeId", &self.parent_node_id)?;
        map.serialize_entry("rootPath", &self.root_path)?;
        map.serialize_entry("sourceId", &self.source_id)?;
        map.serialize_entry("sourceKind", "module")?;
        if let Some(export_name) = &self.export_name {
            map.serialize_entry("exportName", export_name)?;
        }
        match &self.agent {
            CompiledSubagentAgent::Static { agent, description } => {
                map.serialize_entry("agent", agent)?;
                map.serialize_entry("description", description)?;
            }
            CompiledSubagentAgent::Dynamic {
                agent,
                config_resolver,
            } => {
                map.serialize_entry("agent", agent)?;
                map.serialize_entry("configResolver", config_resolver)?;
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for CompiledSubagentNode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Raw {
            backing: ResourceBacking,
            entry_path: String,
            logical_path: String,
            name: String,
            node_id: String,
            owner: AgentSourceOwner,
            parent_node_id: String,
            root_path: String,
            source_id: String,
            #[allow(dead_code)]
            source_kind: ModuleSourceKind,
            #[serde(default)]
            export_name: Option<String>,
            agent: serde_json::Value,
            #[serde(default)]
            description: Option<String>,
            #[serde(default)]
            config_resolver: Option<CompiledDynamicSubagentDefinition>,
        }
        let raw = Raw::deserialize(deserializer)?;
        let agent = match (raw.description, raw.config_resolver) {
            (Some(description), None) => CompiledSubagentAgent::Static {
                agent: serde_json::from_value(raw.agent).map_err(serde::de::Error::custom)?,
                description,
            },
            (None, Some(config_resolver)) => CompiledSubagentAgent::Dynamic {
                agent: serde_json::from_value(raw.agent).map_err(serde::de::Error::custom)?,
                config_resolver,
            },
            _ => {
                return Err(serde::de::Error::custom(
                    "a compiled subagent node carries exactly one of description or configResolver",
                ));
            }
        };
        Ok(Self {
            backing: raw.backing,
            entry_path: raw.entry_path,
            logical_path: raw.logical_path,
            name: raw.name,
            node_id: raw.node_id,
            owner: raw.owner,
            parent_node_id: raw.parent_node_id,
            root_path: raw.root_path,
            source_id: raw.source_id,
            export_name: raw.export_name,
            agent,
        })
    }
}

/// Versioned compiled manifest emitted by the compiler and loaded by the runtime.
// `deny_unknown_fields` cannot combine with `flatten`; unknown keys at any level still fall
// through to `CompiledAgentResources`, which rejects them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompiledAgentManifest {
    #[serde(flatten)]
    pub node: CompiledAgentNodeManifest,
    pub kind: CompiledAgentManifestKind,
    pub subagents: Vec<CompiledSubagentNode>,
    pub version: u32,
}

impl std::ops::Deref for CompiledAgentManifest {
    type Target = CompiledAgentNodeManifest;
    fn deref(&self) -> &Self::Target {
        &self.node
    }
}

impl std::ops::DerefMut for CompiledAgentManifest {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.node
    }
}

impl std::ops::Deref for CompiledAgentNodeManifest {
    type Target = CompiledAgentResources;
    fn deref(&self) -> &Self::Target {
        &self.resources
    }
}

impl std::ops::DerefMut for CompiledAgentNodeManifest {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.resources
    }
}

/// Input used to build compiled resources with stable defaults.
#[derive(Clone, Debug, Default)]
pub struct CreateCompiledAgentResourcesInput {
    pub agent_root: String,
    pub app_root: String,
    pub bindings: IndexMap<String, CompiledModuleBinding>,
    pub channel_routes: CompiledChannelRoutePlan,
    pub connections: Vec<CompiledConnectionDefinition>,
    pub dynamic_connections: Vec<CompiledDynamicConnectionDefinition>,
    pub diagnostics_summary: Option<DiscoverDiagnosticsSummary>,
    pub source_composition: AgentSourceComposition,
    pub dynamic_instructions: Vec<CompiledDynamicInstructionsDefinition>,
    pub dynamic_skills: Vec<CompiledDynamicSkillDefinition>,
    pub dynamic_tools: Vec<CompiledDynamicToolDefinition>,
    pub extension_mounts: Vec<CompiledExtensionMount>,
    pub hooks: Vec<CompiledHookDefinition>,
    pub memories: Vec<CompiledMemoryDefinition>,
    pub remote_agents: Vec<CompiledRemoteAgentNode>,
    pub sandbox: Option<CompiledSandboxDefinition>,
    pub sandbox_workspaces: Vec<CompiledSandboxWorkspace>,
    pub schedules: Vec<CompiledScheduleDefinition>,
    pub schedule_collections: Vec<CompiledScheduleCollectionDefinition>,
    pub skills: Vec<CompiledSkillDefinition>,
    pub instructions: Vec<CompiledInstructionsDefinition>,
    pub tools: Vec<CompiledToolDefinition>,
    pub workspace_resource_root: Option<CompiledWorkspaceResourceRoot>,
}

/// Creates compiled filesystem-owned resources with stable defaults.
pub fn create_compiled_agent_resources(
    input: CreateCompiledAgentResourcesInput,
) -> CompiledAgentResources {
    let workspace_resource_root =
        input
            .workspace_resource_root
            .unwrap_or_else(|| CompiledWorkspaceResourceRoot {
                content_hash: None,
                logical_path: String::new(),
                root_entries: derive_resource_root_entries(&input.sandbox_workspaces),
            });
    CompiledAgentResources {
        agent_root: input.agent_root,
        app_root: input.app_root,
        bindings: input.bindings,
        channel_routes: input.channel_routes,
        connections: input.connections,
        dynamic_connections: input.dynamic_connections,
        diagnostics_summary: input.diagnostics_summary.unwrap_or_default(),
        source_composition: input.source_composition,
        dynamic_instructions: input.dynamic_instructions,
        dynamic_skills: input.dynamic_skills,
        dynamic_tools: input.dynamic_tools,
        extension_mounts: input.extension_mounts,
        hooks: input.hooks,
        memories: input.memories,
        instructions: input.instructions,
        remote_agents: input.remote_agents,
        sandbox: input
            .sandbox
            .expect("compiled resources require a sandbox definition"),
        sandbox_workspaces: input.sandbox_workspaces,
        schedules: input.schedules,
        schedule_collections: input.schedule_collections,
        skills: input.skills,
        tools: input.tools,
        workspace_resource_root,
    }
}

/// Creates a compiled authored agent payload with stable defaults, validating node invariants.
pub fn create_compiled_agent_node_manifest(
    input: CreateCompiledAgentResourcesInput,
    config: CompiledAgentDefinition,
) -> CompileResult<CompiledAgentNodeManifest> {
    let manifest = CompiledAgentNodeManifest {
        resources: create_compiled_agent_resources(input),
        config: clone_compiled_agent_definition(&config),
    };
    validate_compiled_agent_resources(
        &manifest.resources,
        Some(&manifest.config),
        &ResourceValidationOptions {
            allow_unknown_resource_winners: true,
            ..Default::default()
        },
    )?;
    Ok(manifest)
}

/// Rebuilds a config value in the canonical key order eve's clone emits, always materializing
/// `compaction`.
pub fn clone_compiled_agent_definition(
    config: &CompiledAgentDefinition,
) -> CompiledAgentDefinition {
    CompiledAgentDefinition {
        has_approval: config.has_approval,
        build: config.build.clone(),
        compaction: config.compaction.clone(),
        default_tools: config.default_tools,
        description: config.description.clone(),
        experimental: config.experimental.clone(),
        name: config.name.clone(),
        output_schema: config.output_schema.clone(),
        reasoning: config.reasoning,
        limits: config.limits,
        source: config.source.clone(),
        tool: config.tool,
        model: config.model.clone(),
        dynamic_model: config.dynamic_model.clone(),
    }
}

/// Computes the sorted `rootEntries` advertised by the workspace resource tree for one node.
pub fn derive_resource_root_entries(
    sandbox_workspaces: &[CompiledSandboxWorkspace],
) -> Vec<String> {
    let mut entries: Vec<String> = Vec::new();
    for workspace in sandbox_workspaces {
        for entry in &workspace.root_entries {
            if !entries.contains(entry) {
                entries.push(entry.clone());
            }
        }
    }
    adam_discover::collate::sort_locale(&mut entries);
    entries
}

/// Creates one stable compiled subagent node id from the parent node id and the source entry.
pub fn create_compiled_subagent_node_id(parent_node_id: &str, source_id: &str) -> String {
    if parent_node_id == ROOT_COMPILED_AGENT_NODE_ID {
        source_id.to_string()
    } else {
        format!("{parent_node_id}::{source_id}")
    }
}

/// Creates a compiled manifest with stable defaults and validates cross-node invariants.
pub fn create_compiled_agent_manifest(
    input: CreateCompiledAgentResourcesInput,
    config: CompiledAgentDefinition,
    subagents: Vec<CompiledSubagentNode>,
) -> CompileResult<CompiledAgentManifest> {
    let manifest = CompiledAgentManifest {
        node: create_compiled_agent_node_manifest(input, config)?,
        kind: CompiledAgentManifestKind,
        subagents,
        version: COMPILED_AGENT_MANIFEST_VERSION,
    };
    validate_compiled_agent_manifest(&manifest)?;
    Ok(manifest)
}
