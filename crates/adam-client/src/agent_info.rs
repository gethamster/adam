//! The `/eve/v1/info` v4 inspection payload contract (`client/agent-info-schema.ts`,
//! `client/agent-info-error.ts`).
//!
//! eve's schema layers strict shape checks with a `superRefine` pass that additionally checks
//! cross-field invariants: public-identity uniqueness within each collection, `total` fields
//! matching their array's length, and compiled-binding/source consistency. adam ports the shape
//! checks verbatim via `deny_unknown_fields`, and the `superRefine` invariants as
//! [`validate_agent_info_result`], run by [`parse_agent_info_result`] after a successful shape
//! parse — matching eve's `AgentInfoResultSchema.safeParse` which runs both passes together.

use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Owner {
    Application,
    Framework {
        feature: String,
    },
    Extension {
        namespace: String,
        #[serde(rename = "packageName")]
        package_name: String,
    },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum ModuleBacking {
    Filesystem {
        #[serde(rename = "externalDependencies")]
        external_dependencies: Vec<String>,
        #[serde(rename = "extensionScope", default)]
        extension_scope: Option<ExtensionScope>,
        #[serde(rename = "sourcePath")]
        source_path: String,
    },
    Programmatic {
        #[serde(default)]
        dependencies: Option<std::collections::BTreeMap<String, String>>,
        #[serde(rename = "moduleId")]
        module_id: String,
        #[serde(default)]
        parameters: Option<serde_json::Map<String, serde_json::Value>>,
        #[serde(rename = "registryId")]
        registry_id: String,
        revision: String,
        #[serde(rename = "semanticRevision", default)]
        semantic_revision: Option<String>,
    },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExtensionScope {
    pub namespace: String,
    pub source_root: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Binding {
    pub backing: ModuleBacking,
    pub logical_path: String,
    pub owner: Owner,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Source {
    #[serde(default)]
    pub binding: Option<Binding>,
    #[serde(rename = "exportName", default)]
    pub export_name: Option<String>,
    pub logical_path: String,
    pub owner: Owner,
    pub source_id: String,
    pub source_kind: SourceKind,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SourceKind {
    Markdown,
    Module,
    #[serde(rename = "skill-package")]
    SkillPackage,
}

#[derive(Clone, Debug, Deserialize)]

pub struct Entry {
    #[serde(flatten)]
    pub source: Source,
    pub name: String,
}

#[derive(Clone, Debug, Deserialize)]

pub struct DynamicResolverEntry {
    #[serde(flatten)]
    pub source: Source,
    #[serde(rename = "eventNames")]
    pub event_names: Vec<String>,
    pub slug: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ModelRouting {
    Gateway {
        target: String,
        #[serde(default)]
        byok: Option<String>,
    },
    External {
        provider: String,
    },
    Dynamic {
        resolver: DynamicResolverEntry,
    },
}

/// eve's `agentModel` union: both variants are `.strict()`, so unknown keys are rejected. The
/// variant invariants (static routing needs `id`; dynamic routing forbids `id` and `endpoint`)
/// and non-nullability are checked on the raw payload by [`parse_agent_info_result`].
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentModel {
    #[serde(default)]
    pub context_window_tokens: Option<f64>,
    #[serde(default)]
    pub provider_options: Option<serde_json::Value>,
    /// `z.enum([...]).optional().catch(undefined)`: an unknown level reads as absent.
    #[serde(default, deserialize_with = "deserialize_reasoning")]
    pub reasoning: Option<String>,
    #[serde(default)]
    pub source: Option<Source>,
    #[serde(default)]
    pub endpoint: Option<serde_json::Value>,
    #[serde(default)]
    pub id: Option<String>,
    pub routing: ModelRouting,
}

#[derive(Clone, Debug, Deserialize)]

pub struct ToolEntry {
    #[serde(flatten)]
    pub entry: Entry,
    pub description: String,
    #[serde(rename = "hasAuth")]
    pub has_auth: bool,
    #[serde(rename = "hasExecute")]
    pub has_execute: bool,
    #[serde(rename = "hasModelOutputProjection")]
    pub has_model_output_projection: bool,
    #[serde(rename = "hasOutputSchema")]
    pub has_output_schema: bool,
    #[serde(rename = "inputSchema")]
    pub input_schema: serde_json::Value,
    #[serde(rename = "outputSchema", default)]
    pub output_schema: Option<serde_json::Value>,
    #[serde(rename = "requiresApproval")]
    pub requires_approval: bool,
}

#[derive(Clone, Debug, Deserialize)]

pub struct SkillEntry {
    #[serde(flatten)]
    pub entry: Entry,
    pub description: String,
    #[serde(default)]
    pub license: Option<String>,
    pub markdown: String,
    #[serde(default)]
    pub metadata: Option<std::collections::BTreeMap<String, String>>,
}

#[derive(Clone, Debug, Deserialize)]

pub struct InstructionsEntry {
    #[serde(flatten)]
    pub entry: Entry,
    pub content: String,
    pub role: InstructionsRole,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstructionsRole {
    System,
    User,
}

#[derive(Clone, Debug, Deserialize)]

pub struct ScheduleEntry {
    #[serde(flatten)]
    pub entry: Entry,
    pub cron: String,
    #[serde(rename = "hasRun")]
    pub has_run: bool,
    #[serde(default)]
    pub markdown: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub enum ChannelMethod {
    GET,
    HEAD,
    POST,
    PUT,
    PATCH,
    DELETE,
    OPTIONS,
    WEBSOCKET,
}

#[derive(Clone, Debug, Deserialize)]

pub struct ChannelRouteEntry {
    #[serde(flatten)]
    pub entry: Entry,
    #[serde(rename = "adapterKind", default)]
    pub adapter_kind: Option<String>,
    pub method: ChannelMethod,
    #[serde(rename = "urlPath")]
    pub url_path: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum SourceDescriptorBacking {
    Module(ModuleBacking),
    Resource {
        #[serde(rename = "sourcePath")]
        source_path: String,
    },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SourceDescriptor {
    pub backing: SourceDescriptorBacking,
    pub form: SourceForm,
    pub layer: SourceLayer,
    pub logical_path: String,
    pub owner: Owner,
    pub source_id: String,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SourceForm {
    Derived,
    Direct,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SourceLayer {
    FrameworkDefault,
    ExtensionPackage,
    ExtensionOverride,
    Application,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ShadowedChannelRoute {
    pub method: ChannelMethod,
    pub source: SourceDescriptor,
    pub url_path: String,
    pub winner_source_id: String,
}

#[derive(Clone, Debug, Deserialize)]

pub struct ConnectionEntry {
    #[serde(flatten)]
    pub source: Source,
    #[serde(rename = "connectionName")]
    pub connection_name: String,
    pub description: String,
    #[serde(rename = "hasApproval")]
    pub has_approval: bool,
    #[serde(rename = "hasAuthorization")]
    pub has_authorization: bool,
    #[serde(rename = "hasHeaders")]
    pub has_headers: bool,
    pub protocol: String,
    #[serde(rename = "toolFilter", default)]
    pub tool_filter: Option<serde_json::Value>,
    pub url: String,
}

#[derive(Clone, Debug, Deserialize)]

pub struct HookEntry {
    #[serde(flatten)]
    pub source: Source,
    #[serde(rename = "eventNames")]
    pub event_names: Vec<String>,
    pub slug: String,
}

#[derive(Clone, Debug, Deserialize)]

pub struct MemoryEntry {
    #[serde(flatten)]
    pub source: Source,
    #[serde(default)]
    pub description: Option<String>,
    pub slot: String,
    pub visibility: MemoryVisibility,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryVisibility {
    Scope,
    Session,
}

#[derive(Clone, Debug, Deserialize)]

pub struct SandboxEntry {
    #[serde(flatten)]
    pub source: Source,
    #[serde(rename = "backendKind", default)]
    pub backend_kind: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(rename = "hasBootstrap")]
    pub has_bootstrap: bool,
    #[serde(rename = "hasOnSession")]
    pub has_on_session: bool,
    #[serde(rename = "revalidationKey", default)]
    pub revalidation_key: Option<String>,
    #[serde(rename = "sourceHash", default)]
    pub source_hash: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]

pub struct SubagentEntry {
    #[serde(flatten)]
    pub entry: Entry,
    #[serde(rename = "configResolver", default)]
    pub config_resolver: Option<DynamicResolverEntry>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(rename = "entryPath")]
    pub entry_path: String,
    #[serde(rename = "nodeId")]
    pub node_id: String,
    #[serde(rename = "parentNodeId")]
    pub parent_node_id: String,
    #[serde(rename = "rootPath")]
    pub root_path: String,
    pub summary: SubagentSummary,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubagentSummary {
    pub channels: u64,
    pub connections: u64,
    pub hooks: u64,
    pub instructions: u64,
    pub memories: u64,
    pub schedules: u64,
    pub skills: u64,
    pub tools: u64,
}

#[derive(Clone, Debug, Deserialize)]

pub struct RemoteAgentEntry {
    #[serde(flatten)]
    pub entry: Entry,
    pub description: String,
    #[serde(rename = "nodeId")]
    pub node_id: String,
    #[serde(rename = "parentNodeId")]
    pub parent_node_id: String,
    #[serde(default)]
    pub url: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KernelEffect {
    #[serde(default)]
    pub action: Option<String>,
    pub audience: Vec<String>,
    pub kind: String,
    pub source_id: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompositionDiagnostic {
    pub kind: String,
    pub logical_path: String,
    pub owner: Owner,
    pub source_id: String,
    #[serde(default)]
    pub winner_source_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoTools {
    pub dynamic: Vec<DynamicResolverEntry>,
    pub r#static: Vec<ToolEntry>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoSkills {
    pub dynamic: Vec<DynamicResolverEntry>,
    pub r#static: Vec<SkillEntry>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoInstructions {
    pub dynamic: Vec<DynamicResolverEntry>,
    pub r#static: Vec<InstructionsEntry>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoChannels {
    pub routes: Vec<ChannelRouteEntry>,
    pub shadowed: Vec<ShadowedChannelRoute>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoSubagents {
    pub local: Vec<SubagentEntry>,
    pub total: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoRemoteAgents {
    pub entries: Vec<RemoteAgentEntry>,
    pub total: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoAgent {
    pub agent_root: String,
    pub app_root: String,
    pub config: AgentConfigSource,
    #[serde(default)]
    pub description: Option<String>,
    pub model: AgentModel,
    pub name: String,
    pub node_id: String,
    #[serde(default)]
    pub output_schema: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Deserialize)]

pub struct AgentConfigSource {
    #[serde(flatten)]
    pub source: Source,
    pub binding: Binding,
}

/// Runtime contract for the authoritative `/eve/v1/info` v4 response.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoResult {
    pub agent: AgentInfoAgent,
    pub capabilities: AgentInfoCapabilities,
    pub channels: AgentInfoChannels,
    pub composition: AgentInfoComposition,
    pub connections: Vec<ConnectionEntry>,
    pub diagnostics: AgentInfoDiagnostics,
    pub hooks: Vec<HookEntry>,
    pub instructions: AgentInfoInstructions,
    #[serde(default)]
    pub instrumentation: Option<Source>,
    pub kernel_effects: Vec<KernelEffect>,
    pub kind: AgentInfoKind,
    pub memories: Vec<MemoryEntry>,
    pub mode: AgentInfoMode,
    pub remote_agents: AgentInfoRemoteAgents,
    pub sandbox: SandboxEntry,
    pub schedules: Vec<ScheduleEntry>,
    pub skills: AgentInfoSkills,
    pub subagents: AgentInfoSubagents,
    pub tools: AgentInfoTools,
    pub version: AgentInfoVersion4,
    pub workspace: AgentInfoWorkspace,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoCapabilities {
    pub dev_routes: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoComposition {
    pub disabled: Vec<CompositionDiagnostic>,
    pub shadowed: Vec<CompositionDiagnostic>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoDiagnostics {
    pub discovery_errors: u64,
    pub discovery_warnings: u64,
}

adam_protocol::literal_marker!(AgentInfoKind = "eve-agent-info");

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum AgentInfoMode {
    Development,
    Production,
}

#[derive(Clone, Copy, Debug)]
pub struct AgentInfoVersion4;
impl<'de> Deserialize<'de> for AgentInfoVersion4 {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match u64::deserialize(d)? {
            4 => Ok(AgentInfoVersion4),
            other => Err(serde::de::Error::custom(format!(
                "expected version 4, got {other}"
            ))),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentInfoWorkspace {
    pub resource_root: serde_json::Value,
    pub root_entries: Vec<String>,
}

/// Error thrown when the agent info route returns an authorized response whose body is not a
/// recognized agent-info payload.
#[derive(Debug, Clone)]
pub struct AgentInfoResponseError {
    pub issues: Vec<String>,
}

impl std::fmt::Display for AgentInfoResponseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.issues.is_empty() {
            write!(
                f,
                "The server returned an unrecognized response from the eve agent info route."
            )
        } else {
            write!(
                f,
                "The server returned an unrecognized response from the eve agent info route. ({})",
                self.issues.join("; ")
            )
        }
    }
}
impl std::error::Error for AgentInfoResponseError {}

/// eve's reasoning levels (`modelBaseFields.reasoning`).
const REASONING_LEVELS: &[&str] = &[
    "provider-default",
    "none",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
];

fn deserialize_reasoning<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(value
        .as_str()
        .filter(|level| REASONING_LEVELS.contains(level))
        .map(str::to_string))
}

/// The raw-payload half of eve's strict `agentModel` union: optional fields are not nullable,
/// a static model needs a string `id` and a valid `endpoint` when present, and a dynamic model
/// has neither (`z.never().optional()`). Returns the first issue as `"<path>: <message>"`.
fn agent_model_issue(model: &serde_json::Value) -> Option<String> {
    let object = model.as_object()?;
    for key in ["contextWindowTokens", "endpoint", "id", "source"] {
        if object.get(key).is_some_and(serde_json::Value::is_null) {
            return Some(format!("agent.model.{key}: Invalid input"));
        }
    }
    let dynamic = object
        .get("routing")
        .and_then(|routing| routing.get("kind"))
        .and_then(serde_json::Value::as_str)
        == Some("dynamic");
    if dynamic {
        for key in ["id", "endpoint"] {
            if object.contains_key(key) {
                return Some(format!("agent.model.{key}: Invalid input"));
            }
        }
        return None;
    }
    if !object.get("id").is_some_and(serde_json::Value::is_string) {
        return Some("agent.model.id: Invalid input".to_string());
    }
    if let Some(endpoint) = object.get("endpoint")
        && !is_valid_model_endpoint(endpoint)
    {
        return Some("agent.model.endpoint: Invalid input".to_string());
    }
    None
}

/// eve's `modelEndpoint` union (`client/agent-info-schema.ts`); every variant is `.strict()`.
fn is_valid_model_endpoint(endpoint: &serde_json::Value) -> bool {
    let Some(object) = endpoint.as_object() else {
        return false;
    };
    let str_field = |key: &str| object.get(key).and_then(serde_json::Value::as_str);
    let only = |allowed: &[&str]| object.keys().all(|key| allowed.contains(&key.as_str()));
    let optional_str = |key: &str| object.get(key).is_none_or(serde_json::Value::is_string);
    match str_field("kind") {
        Some("external") => str_field("provider").is_some() && only(&["kind", "provider"]),
        Some("chatgpt") => {
            matches!(
                str_field("state"),
                Some("checking" | "ready" | "signed-out" | "reauth-required" | "unavailable")
            ) && optional_str("accountLabel")
                && only(&["kind", "state", "accountLabel"])
        }
        Some("gateway") => match object.get("connected").and_then(serde_json::Value::as_bool) {
            Some(true) => {
                matches!(str_field("credential"), Some("api-key" | "oidc" | "oauth"))
                    && optional_str("team")
                    && only(&["kind", "connected", "credential", "team"])
            }
            Some(false) => only(&["kind", "connected"]),
            None => false,
        },
        _ => false,
    }
}

pub fn parse_agent_info_result(body: &str) -> Result<AgentInfoResult, AgentInfoResponseError> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|_| AgentInfoResponseError { issues: Vec::new() })?;
    // The strict `agentModel` union's variant invariants and its opaque `endpoint` value are
    // checked on the raw payload.
    if let Some(issue) = value.pointer("/agent/model").and_then(agent_model_issue) {
        return Err(AgentInfoResponseError {
            issues: vec![issue],
        });
    }
    // eve formats each zod issue as `"<dotted.path>: <message>"`.
    let result: AgentInfoResult = serde_path_to_error::deserialize(value).map_err(|error| {
        let path = error.path().to_string();
        let message = error.into_inner().to_string();
        AgentInfoResponseError {
            issues: vec![if path.is_empty() || path == "." {
                message
            } else {
                format!("{path}: {message}")
            }],
        }
    })?;
    let issues = validate_agent_info_result(&result);
    if !issues.is_empty() {
        return Err(AgentInfoResponseError {
            issues: issues.iter().take(5).map(ToString::to_string).collect(),
        });
    }
    Ok(result)
}

// ---------------------------------------------------------------------------------------------
// Cross-field validation (`AgentInfoResultSchema.superRefine`)
// ---------------------------------------------------------------------------------------------

/// One issue found by [`validate_agent_info_result`], mirroring one zod `ctx.addIssue` call
/// (`path` is the dotted field path, e.g. `"tools.static.2"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationIssue {
    pub path: String,
    pub message: String,
}

impl std::fmt::Display for ValidationIssue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.path.is_empty() {
            write!(f, "{}", self.message)
        } else {
            write!(f, "{}: {}", self.path, self.message)
        }
    }
}

/// Cross-field invariants eve's `AgentInfoResultSchema.superRefine` checks after the shape
/// itself validates: public-identity uniqueness within each collection, `total` fields matching
/// their array's length, and compiled-binding/source consistency. Collects every violation
/// (like zod's `ctx.addIssue`) instead of stopping at the first.
pub fn validate_agent_info_result(value: &AgentInfoResult) -> Vec<ValidationIssue> {
    let mut issues = Vec::new();

    assert_unique(
        &value.tools.r#static,
        |e| e.entry.name.clone(),
        &["tools", "static"],
        &mut issues,
    );
    assert_unique(
        &value.tools.dynamic,
        |e| e.slug.clone(),
        &["tools", "dynamic"],
        &mut issues,
    );
    assert_unique(
        &value.skills.r#static,
        |e| e.entry.name.clone(),
        &["skills", "static"],
        &mut issues,
    );
    assert_unique(
        &value.skills.dynamic,
        |e| e.slug.clone(),
        &["skills", "dynamic"],
        &mut issues,
    );
    assert_unique(
        &value.instructions.r#static,
        |e| e.entry.name.clone(),
        &["instructions", "static"],
        &mut issues,
    );
    assert_unique(
        &value.instructions.dynamic,
        |e| e.slug.clone(),
        &["instructions", "dynamic"],
        &mut issues,
    );
    assert_unique(
        &value.schedules,
        |e| e.entry.name.clone(),
        &["schedules"],
        &mut issues,
    );
    assert_unique(
        &value.connections,
        |e| e.connection_name.clone(),
        &["connections"],
        &mut issues,
    );
    assert_unique(&value.hooks, |e| e.slug.clone(), &["hooks"], &mut issues);
    assert_unique(
        &value.memories,
        |e| e.slot.clone(),
        &["memories"],
        &mut issues,
    );
    assert_unique(
        &value.channels.routes,
        |e| {
            format!(
                "{} {}",
                channel_method_str(e.method),
                normalize_route_pattern(&e.url_path)
            )
        },
        &["channels", "routes"],
        &mut issues,
    );
    assert_unique(
        &value.subagents.local,
        |e| e.node_id.clone(),
        &["subagents", "local"],
        &mut issues,
    );
    assert_unique(
        &value.remote_agents.entries,
        |e| e.node_id.clone(),
        &["remoteAgents", "entries"],
        &mut issues,
    );

    assert_total(
        value.subagents.total,
        value.subagents.local.len(),
        &["subagents", "total"],
        &mut issues,
    );
    assert_total(
        value.remote_agents.total,
        value.remote_agents.entries.len(),
        &["remoteAgents", "total"],
        &mut issues,
    );

    // `agent.config` carries a required binding (`source.extend({ binding })` in the zod
    // schema), unlike every other bound source, whose `binding` is optional on `Source` itself.
    check_binding(
        value.agent.config.source.source_kind,
        &value.agent.config.source.logical_path,
        &value.agent.config.source.owner,
        Some(&value.agent.config.binding),
        "agent.config",
        &mut issues,
    );
    if let Some(source) = &value.agent.model.source {
        check_source_binding(source, "agent.model.source", &mut issues);
    }
    if let ModelRouting::Dynamic { resolver } = &value.agent.model.routing {
        check_source_binding(
            &resolver.source,
            "agent.model.routing.resolver",
            &mut issues,
        );
    }
    for (index, entry) in value.channels.routes.iter().enumerate() {
        check_source_binding(
            &entry.entry.source,
            &seg(&["channels", "routes"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.connections.iter().enumerate() {
        check_source_binding(&entry.source, &seg(&["connections"], index), &mut issues);
    }
    for (index, entry) in value.hooks.iter().enumerate() {
        check_source_binding(&entry.source, &seg(&["hooks"], index), &mut issues);
    }
    for (index, entry) in value.instructions.dynamic.iter().enumerate() {
        check_source_binding(
            &entry.source,
            &seg(&["instructions", "dynamic"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.instructions.r#static.iter().enumerate() {
        check_source_binding(
            &entry.entry.source,
            &seg(&["instructions", "static"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.memories.iter().enumerate() {
        check_source_binding(&entry.source, &seg(&["memories"], index), &mut issues);
    }
    if let Some(source) = &value.instrumentation {
        check_source_binding(source, "instrumentation", &mut issues);
    }
    for (index, entry) in value.remote_agents.entries.iter().enumerate() {
        check_source_binding(
            &entry.entry.source,
            &seg(&["remoteAgents", "entries"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.schedules.iter().enumerate() {
        check_source_binding(
            &entry.entry.source,
            &seg(&["schedules"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.skills.dynamic.iter().enumerate() {
        check_source_binding(
            &entry.source,
            &seg(&["skills", "dynamic"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.skills.r#static.iter().enumerate() {
        check_source_binding(
            &entry.entry.source,
            &seg(&["skills", "static"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.subagents.local.iter().enumerate() {
        if let Some(resolver) = &entry.config_resolver {
            check_source_binding(
                &resolver.source,
                &format!("{}.configResolver", seg(&["subagents", "local"], index)),
                &mut issues,
            );
        }
    }
    for (index, entry) in value.tools.dynamic.iter().enumerate() {
        check_source_binding(
            &entry.source,
            &seg(&["tools", "dynamic"], index),
            &mut issues,
        );
    }
    for (index, entry) in value.tools.r#static.iter().enumerate() {
        check_source_binding(
            &entry.entry.source,
            &seg(&["tools", "static"], index),
            &mut issues,
        );
    }
    check_source_binding(&value.sandbox.source, "sandbox", &mut issues);

    issues
}

fn seg(base: &[&str], index: usize) -> String {
    format!("{}.{index}", base.join("."))
}

fn channel_method_str(method: ChannelMethod) -> &'static str {
    match method {
        ChannelMethod::GET => "GET",
        ChannelMethod::HEAD => "HEAD",
        ChannelMethod::POST => "POST",
        ChannelMethod::PUT => "PUT",
        ChannelMethod::PATCH => "PATCH",
        ChannelMethod::DELETE => "DELETE",
        ChannelMethod::OPTIONS => "OPTIONS",
        ChannelMethod::WEBSOCKET => "WEBSOCKET",
    }
}

/// Mirrors `normalizeRoutePattern`: strips leading/trailing slashes and collapses every
/// `:param` or `[param]` segment to a bare `:`, so two routes that only differ in parameter
/// names still collide.
fn normalize_route_pattern(path: &str) -> String {
    let trimmed = path.trim_matches('/');
    trimmed
        .split('/')
        .map(|segment| {
            let is_param = segment.starts_with(':')
                || (segment.starts_with('[') && segment.ends_with(']') && segment.len() > 2);
            if is_param { ":" } else { segment }
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn assert_unique<T>(
    entries: &[T],
    identity: impl Fn(&T) -> String,
    base_path: &[&str],
    issues: &mut Vec<ValidationIssue>,
) {
    let mut seen = std::collections::HashSet::new();
    for (index, entry) in entries.iter().enumerate() {
        let key = identity(entry);
        if !seen.insert(key.clone()) {
            issues.push(ValidationIssue {
                path: seg(base_path, index),
                message: format!("Duplicate public identity \"{key}\"."),
            });
        }
    }
}

fn assert_total(total: u64, len: usize, base_path: &[&str], issues: &mut Vec<ValidationIssue>) {
    if total as usize != len || total > i64::MAX as u64 {
        issues.push(ValidationIssue {
            path: base_path.join("."),
            message: format!("Expected total {len}, received {total}."),
        });
    }
}

fn check_source_binding(source: &Source, path: &str, issues: &mut Vec<ValidationIssue>) {
    check_binding(
        source.source_kind,
        &source.logical_path,
        &source.owner,
        source.binding.as_ref(),
        path,
        issues,
    );
}

fn check_binding(
    source_kind: SourceKind,
    logical_path: &str,
    owner: &Owner,
    binding: Option<&Binding>,
    path: &str,
    issues: &mut Vec<ValidationIssue>,
) {
    let is_module = matches!(source_kind, SourceKind::Module);
    match (is_module, binding) {
        (true, None) => {
            issues.push(ValidationIssue {
                path: format!("{path}.binding"),
                message: "Module source is missing its compiled binding.".to_string(),
            });
            return;
        }
        (false, Some(_)) => {
            let kind_label = match source_kind {
                SourceKind::Markdown => "markdown",
                SourceKind::Module => "module",
                SourceKind::SkillPackage => "skill-package",
            };
            issues.push(ValidationIssue {
                path: format!("{path}.binding"),
                message: format!("{kind_label} source cannot carry a module binding."),
            });
            return;
        }
        _ => {}
    }
    let Some(binding) = binding else { return };
    if binding.logical_path != logical_path {
        issues.push(ValidationIssue {
            path: format!("{path}.binding.logicalPath"),
            message: "Source and binding logical paths do not match.".to_string(),
        });
    }
    if &binding.owner != owner {
        issues.push(ValidationIssue {
            path: format!("{path}.binding.owner"),
            message: "Source and binding owners do not match.".to_string(),
        });
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn valid_fixture() -> serde_json::Value {
        let owner = serde_json::json!({"kind": "application"});
        serde_json::json!({
            "agent": {
                "agentRoot": "/tmp/test-agent/agent",
                "appRoot": "/tmp/test-agent",
                "config": {
                    "binding": {
                        "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/test-agent/agent/agent.ts"},
                        "logicalPath": "agent.ts",
                        "owner": owner,
                    },
                    "logicalPath": "agent.ts",
                    "owner": owner,
                    "sourceId": "agent.ts",
                    "sourceKind": "module",
                },
                "model": {"id": "openai/gpt-5.5", "routing": {"kind": "gateway", "target": "openai"}},
                "name": "Test Agent",
                "nodeId": "__root__",
            },
            "capabilities": {"devRoutes": true},
            "channels": {"routes": [], "shadowed": []},
            "composition": {"disabled": [], "shadowed": []},
            "connections": [],
            "diagnostics": {"discoveryErrors": 0, "discoveryWarnings": 0},
            "hooks": [],
            "instructions": {"dynamic": [], "static": []},
            "kernelEffects": [],
            "kind": "eve-agent-info",
            "memories": [],
            "mode": "development",
            "remoteAgents": {"entries": [], "total": 0},
            "sandbox": {
                "binding": {
                    "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/test-agent/agent/sandbox.ts"},
                    "logicalPath": "sandbox.ts",
                    "owner": owner,
                },
                "hasBootstrap": false,
                "hasOnSession": false,
                "logicalPath": "sandbox.ts",
                "owner": owner,
                "sourceId": "sandbox.ts",
                "sourceKind": "module",
            },
            "schedules": [],
            "skills": {"dynamic": [], "static": []},
            "subagents": {"local": [], "total": 0},
            "tools": {"dynamic": [], "static": []},
            "version": 4,
            "workspace": {"resourceRoot": null, "rootEntries": []},
        })
    }

    fn tool_entry(name: &str) -> serde_json::Value {
        let owner = serde_json::json!({"kind": "application"});
        serde_json::json!({
            "binding": {
                "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": format!("/tmp/test-agent/agent/tools/{name}.ts")},
                "logicalPath": format!("tools/{name}.ts"),
                "owner": owner,
            },
            "description": "a tool",
            "hasAuth": false,
            "hasExecute": true,
            "hasModelOutputProjection": false,
            "hasOutputSchema": false,
            "inputSchema": {},
            "logicalPath": format!("tools/{name}.ts"),
            "name": name,
            "owner": owner,
            "requiresApproval": false,
            "sourceId": format!("tools/{name}.ts"),
            "sourceKind": "module",
        })
    }

    #[test]
    fn the_minimal_fixture_has_no_validation_issues() {
        let result: AgentInfoResult = serde_json::from_value(valid_fixture()).unwrap();
        assert_eq!(validate_agent_info_result(&result), Vec::new());
    }

    #[test]
    fn parse_agent_info_result_accepts_the_minimal_fixture() {
        let body = serde_json::to_string(&valid_fixture()).unwrap();
        assert!(parse_agent_info_result(&body).is_ok());
    }

    #[test]
    fn rejects_duplicate_tool_names() {
        let mut fixture = valid_fixture();
        fixture["tools"]["static"] = serde_json::json!([tool_entry("bash"), tool_entry("bash")]);
        let result: AgentInfoResult = serde_json::from_value(fixture).unwrap();
        let issues = validate_agent_info_result(&result);
        assert_eq!(
            issues,
            vec![ValidationIssue {
                path: "tools.static.1".to_string(),
                message: "Duplicate public identity \"bash\".".to_string(),
            }]
        );
    }

    #[test]
    fn rejects_a_subagents_total_that_does_not_match_the_array_length() {
        let mut fixture = valid_fixture();
        fixture["subagents"]["total"] = serde_json::json!(3);
        let result: AgentInfoResult = serde_json::from_value(fixture).unwrap();
        let issues = validate_agent_info_result(&result);
        assert_eq!(
            issues,
            vec![ValidationIssue {
                path: "subagents.total".to_string(),
                message: "Expected total 0, received 3.".to_string(),
            }]
        );
    }

    #[test]
    fn rejects_a_module_source_missing_its_binding() {
        let mut fixture = valid_fixture();
        let mut tool = tool_entry("bash");
        tool.as_object_mut().unwrap().remove("binding");
        fixture["tools"]["static"] = serde_json::json!([tool]);
        let result: AgentInfoResult = serde_json::from_value(fixture).unwrap();
        let issues = validate_agent_info_result(&result);
        assert_eq!(
            issues,
            vec![ValidationIssue {
                path: "tools.static.0.binding".to_string(),
                message: "Module source is missing its compiled binding.".to_string(),
            }]
        );
    }

    #[test]
    fn rejects_a_binding_whose_logical_path_does_not_match_its_source() {
        let mut fixture = valid_fixture();
        let mut tool = tool_entry("bash");
        tool["binding"]["logicalPath"] = serde_json::json!("tools/other.ts");
        fixture["tools"]["static"] = serde_json::json!([tool]);
        let result: AgentInfoResult = serde_json::from_value(fixture).unwrap();
        let issues = validate_agent_info_result(&result);
        assert_eq!(
            issues,
            vec![ValidationIssue {
                path: "tools.static.0.binding.logicalPath".to_string(),
                message: "Source and binding logical paths do not match.".to_string(),
            }]
        );
    }

    #[test]
    fn rejects_a_binding_whose_owner_does_not_match_its_source() {
        let mut fixture = valid_fixture();
        let mut tool = tool_entry("bash");
        tool["binding"]["owner"] = serde_json::json!({"kind": "framework", "feature": "core"});
        fixture["tools"]["static"] = serde_json::json!([tool]);
        let result: AgentInfoResult = serde_json::from_value(fixture).unwrap();
        let issues = validate_agent_info_result(&result);
        assert_eq!(
            issues,
            vec![ValidationIssue {
                path: "tools.static.0.binding.owner".to_string(),
                message: "Source and binding owners do not match.".to_string(),
            }]
        );
    }

    #[test]
    fn normalizes_param_segments_when_detecting_duplicate_channel_routes() {
        assert_eq!(
            normalize_route_pattern("/slack/:id/events"),
            "slack/:/events"
        );
        assert_eq!(
            normalize_route_pattern("/slack/[id]/events"),
            "slack/:/events"
        );
        assert_eq!(normalize_route_pattern("slack/events/"), "slack/events");
    }

    fn parse_with_model(
        model: serde_json::Value,
    ) -> Result<AgentInfoResult, AgentInfoResponseError> {
        let mut payload = valid_fixture();
        payload["agent"]["model"] = model;
        parse_agent_info_result(&payload.to_string())
    }

    fn dynamic_routing() -> serde_json::Value {
        let owner = serde_json::json!({"kind": "application"});
        serde_json::json!({
            "kind": "dynamic",
            "resolver": {
                "binding": {
                    "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/test-agent/agent/model.ts"},
                    "logicalPath": "model.ts",
                    "owner": owner,
                },
                "eventNames": ["session.started"],
                "logicalPath": "model.ts",
                "owner": owner,
                "slug": "model",
                "sourceId": "model.ts",
                "sourceKind": "module",
            },
        })
    }

    #[test]
    fn model_object_rejects_unknown_keys_like_evens_strict_schema() {
        let error = parse_with_model(serde_json::json!({
            "endpointPending": "adam-model",
            "id": "openai/gpt-5.5",
            "routing": {"kind": "gateway", "target": "openai"},
        }))
        .expect_err("unknown model key");
        assert!(error.issues[0].contains("endpointPending"), "{error}");
        assert!(
            parse_with_model(serde_json::json!({
                "id": "openai/gpt-5.5",
                "maxOutputTokens": 10,
                "routing": {"kind": "gateway", "target": "openai"},
            }))
            .is_err()
        );
    }

    #[test]
    fn model_object_accepts_every_declared_key() {
        let info = parse_with_model(serde_json::json!({
            "contextWindowTokens": 200000,
            "endpoint": {"kind": "gateway", "connected": true, "credential": "api-key"},
            "id": "openai/gpt-5.5",
            "providerOptions": {"openai": {"store": false}},
            "reasoning": "high",
            "routing": {"kind": "gateway", "target": "openai"},
        }))
        .expect("strict model parses");
        assert_eq!(info.agent.model.reasoning.as_deref(), Some("high"));
        assert_eq!(info.agent.model.context_window_tokens, Some(200000.0));
    }

    #[test]
    fn model_reasoning_catches_an_unknown_level_as_absent() {
        let info = parse_with_model(serde_json::json!({
            "id": "openai/gpt-5.5",
            "reasoning": "extreme",
            "routing": {"kind": "gateway", "target": "openai"},
        }))
        .expect("an unknown reasoning level is caught");
        assert_eq!(info.agent.model.reasoning, None);
    }

    #[test]
    fn model_optional_fields_are_not_nullable() {
        for key in ["contextWindowTokens", "endpoint", "source"] {
            let mut model = serde_json::json!({
                "id": "openai/gpt-5.5",
                "routing": {"kind": "gateway", "target": "openai"},
            });
            model[key] = serde_json::Value::Null;
            let error = parse_with_model(model).expect_err(key);
            assert_eq!(
                error.issues,
                vec![format!("agent.model.{key}: Invalid input")]
            );
        }
    }

    #[test]
    fn static_model_requires_an_id() {
        let error = parse_with_model(serde_json::json!({
            "routing": {"kind": "gateway", "target": "openai"},
        }))
        .expect_err("static model without id");
        assert_eq!(error.issues, vec!["agent.model.id: Invalid input"]);
    }

    #[test]
    fn dynamic_model_forbids_id_and_endpoint() {
        let info = parse_with_model(serde_json::json!({ "routing": dynamic_routing() }))
            .expect("dynamic model parses");
        assert!(matches!(
            info.agent.model.routing,
            ModelRouting::Dynamic { .. }
        ));
        for (key, value) in [
            ("id", serde_json::json!("openai/gpt-5.5")),
            (
                "endpoint",
                serde_json::json!({"kind": "gateway", "connected": false}),
            ),
        ] {
            let mut model = serde_json::json!({ "routing": dynamic_routing() });
            model[key] = value;
            let error = parse_with_model(model).expect_err(key);
            assert_eq!(
                error.issues,
                vec![format!("agent.model.{key}: Invalid input")]
            );
        }
    }
}
