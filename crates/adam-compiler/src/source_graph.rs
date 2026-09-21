//! The source composition algebra (`compiler/source-graph.ts`): candidates from every layer are
//! grouped by canonical slot and the highest `(layer, form)` wins; losers are recorded as shadowed.

use std::sync::Arc;

use adam_discover::filesystem::{normalize_logical_path, strip_logical_path_extension};
use adam_discover::path;
use adam_protocol::JsonObject;
use indexmap::IndexMap;
use serde::de::Error as _;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::CompileResult;
use crate::namespace::ModuleNamespace;

/// Who owns a source: the application, a framework feature, or a mounted extension.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum AgentSourceOwner {
    Application,
    Framework {
        feature: String,
    },
    Extension {
        namespace: String,
        package_name: String,
    },
}

impl AgentSourceOwner {
    pub fn framework(feature: impl Into<String>) -> Self {
        AgentSourceOwner::Framework {
            feature: feature.into(),
        }
    }
    pub fn extension(namespace: impl Into<String>, package_name: impl Into<String>) -> Self {
        AgentSourceOwner::Extension {
            namespace: namespace.into(),
            package_name: package_name.into(),
        }
    }
    pub fn kind(&self) -> &'static str {
        match self {
            AgentSourceOwner::Application => "application",
            AgentSourceOwner::Framework { .. } => "framework",
            AgentSourceOwner::Extension { .. } => "extension",
        }
    }
}

impl Serialize for AgentSourceOwner {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            AgentSourceOwner::Application => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("kind", "application")?;
                map.end()
            }
            AgentSourceOwner::Framework { feature } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("feature", feature)?;
                map.serialize_entry("kind", "framework")?;
                map.end()
            }
            AgentSourceOwner::Extension {
                namespace,
                package_name,
            } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("kind", "extension")?;
                map.serialize_entry("namespace", namespace)?;
                map.serialize_entry("packageName", package_name)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for AgentSourceOwner {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let object = value
            .as_object()
            .ok_or_else(|| D::Error::custom("expected an owner object"))?;
        let kind = object.get("kind").and_then(Value::as_str).unwrap_or("");
        let string = |key: &str| -> Result<String, D::Error> {
            object
                .get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .ok_or_else(|| D::Error::custom(format!("owner is missing \"{key}\"")))
        };
        match kind {
            "application" => Ok(AgentSourceOwner::Application),
            "framework" => Ok(AgentSourceOwner::Framework {
                feature: string("feature")?,
            }),
            "extension" => Ok(AgentSourceOwner::Extension {
                namespace: string("namespace")?,
                package_name: string("packageName")?,
            }),
            other => Err(D::Error::custom(format!("unknown owner kind \"{other}\""))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AgentSourceLayer {
    FrameworkDefault,
    ExtensionPackage,
    ExtensionOverride,
    Application,
}

impl AgentSourceLayer {
    pub fn as_str(self) -> &'static str {
        match self {
            AgentSourceLayer::FrameworkDefault => "framework-default",
            AgentSourceLayer::ExtensionPackage => "extension-package",
            AgentSourceLayer::ExtensionOverride => "extension-override",
            AgentSourceLayer::Application => "application",
        }
    }
    fn precedence(self) -> u8 {
        match self {
            AgentSourceLayer::FrameworkDefault => 0,
            AgentSourceLayer::ExtensionPackage => 1,
            AgentSourceLayer::ExtensionOverride => 2,
            AgentSourceLayer::Application => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentSourceForm {
    Derived,
    Direct,
}

impl AgentSourceForm {
    pub fn as_str(self) -> &'static str {
        match self {
            AgentSourceForm::Derived => "derived",
            AgentSourceForm::Direct => "direct",
        }
    }
    fn precedence(self) -> u8 {
        match self {
            AgentSourceForm::Derived => 0,
            AgentSourceForm::Direct => 1,
        }
    }
}

/// Extension source scope carried by filesystem backings.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExtensionScope {
    pub namespace: String,
    pub source_root: String,
}

/// Where a source's bytes and behavior come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentSourceBacking {
    Filesystem {
        external_dependencies: Vec<String>,
        extension_scope: Option<ExtensionScope>,
        source_path: String,
    },
    Programmatic {
        dependencies: Option<IndexMap<String, String>>,
        module_id: String,
        parameters: Option<JsonObject>,
        registry_id: String,
        revision: String,
        semantic_revision: Option<String>,
    },
    Resource {
        source_path: String,
    },
}

/// A module backing: filesystem or programmatic (never a resource).
pub type AgentModuleBacking = AgentSourceBacking;

impl AgentSourceBacking {
    pub fn kind(&self) -> &'static str {
        match self {
            AgentSourceBacking::Filesystem { .. } => "filesystem",
            AgentSourceBacking::Programmatic { .. } => "programmatic",
            AgentSourceBacking::Resource { .. } => "resource",
        }
    }
    pub fn is_resource(&self) -> bool {
        matches!(self, AgentSourceBacking::Resource { .. })
    }
    pub fn is_programmatic(&self) -> bool {
        matches!(self, AgentSourceBacking::Programmatic { .. })
    }
    pub fn source_path(&self) -> Option<&str> {
        match self {
            AgentSourceBacking::Filesystem { source_path, .. }
            | AgentSourceBacking::Resource { source_path } => Some(source_path),
            AgentSourceBacking::Programmatic { .. } => None,
        }
    }
    pub fn dependencies(&self) -> Option<&IndexMap<String, String>> {
        match self {
            AgentSourceBacking::Programmatic { dependencies, .. } => dependencies.as_ref(),
            _ => None,
        }
    }
}

impl Serialize for AgentSourceBacking {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            AgentSourceBacking::Filesystem {
                external_dependencies,
                extension_scope,
                source_path,
            } => {
                let mut map = serializer.serialize_map(None)?;
                map.serialize_entry("externalDependencies", external_dependencies)?;
                if let Some(scope) = extension_scope {
                    map.serialize_entry("extensionScope", scope)?;
                }
                map.serialize_entry("kind", "filesystem")?;
                map.serialize_entry("sourcePath", source_path)?;
                map.end()
            }
            AgentSourceBacking::Programmatic {
                dependencies,
                module_id,
                parameters,
                registry_id,
                revision,
                semantic_revision,
            } => {
                let mut map = serializer.serialize_map(None)?;
                if let Some(dependencies) = dependencies {
                    map.serialize_entry("dependencies", dependencies)?;
                }
                map.serialize_entry("kind", "programmatic")?;
                map.serialize_entry("moduleId", module_id)?;
                if let Some(parameters) = parameters {
                    map.serialize_entry("parameters", parameters)?;
                }
                map.serialize_entry("registryId", registry_id)?;
                map.serialize_entry("revision", revision)?;
                if let Some(semantic_revision) = semantic_revision {
                    map.serialize_entry("semanticRevision", semantic_revision)?;
                }
                map.end()
            }
            AgentSourceBacking::Resource { source_path } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("kind", "resource")?;
                map.serialize_entry("sourcePath", source_path)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for AgentSourceBacking {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let object = value
            .as_object()
            .ok_or_else(|| D::Error::custom("expected a backing object"))?;
        let kind = object.get("kind").and_then(Value::as_str).unwrap_or("");
        let string = |key: &str| -> Result<String, D::Error> {
            object
                .get(key)
                .and_then(Value::as_str)
                .map(str::to_string)
                .ok_or_else(|| D::Error::custom(format!("backing is missing \"{key}\"")))
        };
        match kind {
            "filesystem" => Ok(AgentSourceBacking::Filesystem {
                external_dependencies: object
                    .get("externalDependencies")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(D::Error::custom)?
                    .unwrap_or_default(),
                extension_scope: object
                    .get("extensionScope")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(D::Error::custom)?,
                source_path: string("sourcePath")?,
            }),
            "programmatic" => Ok(AgentSourceBacking::Programmatic {
                dependencies: object
                    .get("dependencies")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(D::Error::custom)?,
                module_id: string("moduleId")?,
                parameters: object
                    .get("parameters")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(D::Error::custom)?,
                registry_id: string("registryId")?,
                revision: string("revision")?,
                semantic_revision: object
                    .get("semanticRevision")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            }),
            "resource" => Ok(AgentSourceBacking::Resource {
                source_path: string("sourcePath")?,
            }),
            other => Err(D::Error::custom(format!(
                "unknown backing kind \"{other}\""
            ))),
        }
    }
}

/// One candidate for a slot before composition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentSourceCandidate {
    pub backing: AgentSourceBacking,
    pub export_name: Option<String>,
    pub form: AgentSourceForm,
    pub layer: AgentSourceLayer,
    pub logical_path: String,
    pub node_id: String,
    pub owner: AgentSourceOwner,
    pub source_id: String,
}

impl AgentSourceCandidate {
    pub fn is_module(&self) -> bool {
        !self.backing.is_resource()
    }
}

/// A module candidate is any candidate with a non-resource backing.
pub type AgentModuleCandidate = AgentSourceCandidate;

/// A selected module's link record before lifecycle usage is known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentModuleBinding {
    pub backing: AgentModuleBacking,
    pub logical_path: String,
    pub owner: AgentSourceOwner,
}

/// Namespace usage classification of a selected binding.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledModuleUsage {
    /// The compiler evaluated this namespace while normalizing the node.
    pub compile: bool,
    /// The namespace is an entry in the runtime module map.
    pub runtime_entry: bool,
}

/// A selected binding with its lifecycle usage (`CompiledModuleBinding`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledModuleBinding {
    pub backing: AgentModuleBacking,
    pub logical_path: String,
    pub owner: AgentSourceOwner,
    pub usage: CompiledModuleUsage,
}

impl CompiledModuleBinding {
    pub fn binding(&self) -> AgentModuleBinding {
        AgentModuleBinding {
            backing: self.backing.clone(),
            logical_path: self.logical_path.clone(),
            owner: self.owner.clone(),
        }
    }
}

/// Serializable description of one candidate for composition records.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentSourceDescriptor {
    pub backing: AgentSourceBacking,
    pub form: AgentSourceForm,
    pub layer: AgentSourceLayer,
    pub logical_path: String,
    pub owner: AgentSourceOwner,
    pub source_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum AgentSourceCompositionEntry {
    Shadowed {
        source: AgentSourceDescriptor,
        #[serde(rename = "winnerSourceId")]
        winner_source_id: String,
    },
    Disabled {
        source: AgentSourceDescriptor,
    },
}

impl AgentSourceCompositionEntry {
    pub fn source(&self) -> &AgentSourceDescriptor {
        match self {
            AgentSourceCompositionEntry::Shadowed { source, .. }
            | AgentSourceCompositionEntry::Disabled { source } => source,
        }
    }
    pub fn is_disabled(&self) -> bool {
        matches!(self, AgentSourceCompositionEntry::Disabled { .. })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSourceComposition {
    pub entries: Vec<AgentSourceCompositionEntry>,
}

/// Composition output: the selected candidate per canonical slot plus the loser records.
#[derive(Clone, Debug, Default)]
pub struct ComposedAgentModuleCandidates {
    pub composition: AgentSourceComposition,
    /// Keyed by canonical slot, in sorted slot order.
    pub selected: IndexMap<String, AgentSourceCandidate>,
}

impl ComposedAgentModuleCandidates {
    pub fn selected_source_ids(&self) -> std::collections::HashSet<String> {
        self.selected
            .values()
            .map(|candidate| candidate.source_id.clone())
            .collect()
    }
}

// ---------------------------------------------------------------------------------------------
// programmatic sources
// ---------------------------------------------------------------------------------------------

/// Context a programmatic module loader receives.
pub struct ProgrammaticModuleLoadContext {
    pub dependencies: IndexMap<String, ModuleNamespace>,
    pub parameters: JsonObject,
}

pub type ProgrammaticNamespaceLoader =
    Arc<dyn Fn(&ProgrammaticModuleLoadContext) -> CompileResult<ModuleNamespace> + Send + Sync>;

/// One module contributed by a programmatic source.
#[derive(Clone)]
pub struct ProgrammaticAgentModule {
    pub export_name: Option<String>,
    pub load_namespace: ProgrammaticNamespaceLoader,
    pub logical_path: String,
    pub semantic_revision: Option<String>,
}

impl ProgrammaticAgentModule {
    pub fn new(
        logical_path: impl Into<String>,
        load_namespace: ProgrammaticNamespaceLoader,
    ) -> Self {
        Self {
            export_name: None,
            load_namespace,
            logical_path: logical_path.into(),
            semantic_revision: None,
        }
    }

    /// A module whose namespace is a single `default` export produced by `factory`.
    pub fn default_export(
        logical_path: impl Into<String>,
        factory: impl Fn() -> CompileResult<adam_definitions::Export> + Send + Sync + 'static,
    ) -> Self {
        let factory: crate::namespace::ExportFactory = Arc::new(factory);
        Self::new(
            logical_path,
            Arc::new(move |_| Ok(ModuleNamespace::default_factory(Arc::clone(&factory)))),
        )
    }

    pub fn with_semantic_revision(mut self, revision: impl Into<String>) -> Self {
        self.semantic_revision = Some(revision.into());
        self
    }

    pub fn with_export_name(mut self, export_name: impl Into<String>) -> Self {
        self.export_name = Some(export_name.into());
        self
    }
}

impl std::fmt::Debug for ProgrammaticAgentModule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProgrammaticAgentModule")
            .field("logical_path", &self.logical_path)
            .field("export_name", &self.export_name)
            .field("semantic_revision", &self.semantic_revision)
            .finish()
    }
}

/// A registered programmatic source: id, revision, modules.
#[derive(Clone, Debug)]
pub struct ProgrammaticAgentSource {
    pub id: String,
    pub modules: Vec<ProgrammaticAgentModule>,
    pub revision: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceApplyTo {
    Root,
    AllLocalNodes,
}

#[derive(Clone, Debug)]
pub struct AgentSourceRegistration {
    pub apply_to: SourceApplyTo,
    pub source: Arc<ProgrammaticAgentSource>,
}

/// A template registered for derived modules; only a registry can create one.
#[derive(Clone, Debug)]
pub struct RegisteredProgrammaticTemplate {
    pub module: ProgrammaticAgentModule,
    pub source: Arc<ProgrammaticAgentSource>,
}

#[derive(Clone, Debug, Default)]
pub struct AgentSourceRegistry {
    pub registrations: Vec<AgentSourceRegistration>,
    pub sources: IndexMap<String, Arc<ProgrammaticAgentSource>>,
    pub templates: IndexMap<String, RegisteredProgrammaticTemplate>,
    /// Whether this is the framework registry (its registrations compose at the
    /// `framework-default` layer).
    pub framework: bool,
}

/// Validates and freezes one programmatic source.
pub fn define_programmatic_agent_source(
    input: ProgrammaticAgentSource,
) -> CompileResult<ProgrammaticAgentSource> {
    let id = expect_non_empty(&input.id, "Programmatic agent source id")?;
    let revision = expect_non_empty(
        &input.revision,
        &format!("Programmatic agent source \"{id}\" revision"),
    )?;
    let mut logical_paths: Vec<String> = Vec::new();
    let mut modules = Vec::new();
    for module in input.modules {
        let logical_path = validate_programmatic_logical_path(&module.logical_path)?;
        if logical_paths.contains(&logical_path) {
            return Err(compile_err!(
                "Programmatic agent source \"{id}\" declares \"{logical_path}\" more than once."
            ));
        }
        logical_paths.push(logical_path.clone());
        let semantic_revision = match &module.semantic_revision {
            None => None,
            Some(revision) => Some(expect_non_empty(
                revision,
                &format!("Programmatic module \"{id}:{logical_path}\" semanticRevision"),
            )?),
        };
        modules.push(ProgrammaticAgentModule {
            export_name: module.export_name,
            load_namespace: module.load_namespace,
            logical_path,
            semantic_revision,
        });
    }
    Ok(ProgrammaticAgentSource {
        id,
        modules,
        revision,
    })
}

/// Builds a registry from registrations and templates.
pub fn create_agent_source_registry(
    registrations: Vec<(SourceApplyTo, ProgrammaticAgentSource)>,
    templates: Vec<ProgrammaticAgentSource>,
) -> CompileResult<AgentSourceRegistry> {
    let mut registry = AgentSourceRegistry::default();
    let add_source = |registry: &mut AgentSourceRegistry,
                      input: ProgrammaticAgentSource|
     -> CompileResult<Arc<ProgrammaticAgentSource>> {
        let source = Arc::new(define_programmatic_agent_source(input)?);
        if registry.sources.contains_key(&source.id) {
            return Err(compile_err!(
                "Programmatic agent source id \"{}\" is registered more than once.",
                source.id
            ));
        }
        registry
            .sources
            .insert(source.id.clone(), Arc::clone(&source));
        Ok(source)
    };
    for (apply_to, input) in registrations {
        let source = add_source(&mut registry, input)?;
        registry
            .registrations
            .push(AgentSourceRegistration { apply_to, source });
    }
    for input in templates {
        let source = add_source(&mut registry, input)?;
        if source.modules.len() != 1 {
            return Err(compile_err!(
                "Programmatic template source \"{}\" must register exactly one module.",
                source.id
            ));
        }
        let template = RegisteredProgrammaticTemplate {
            module: source.modules[0].clone(),
            source: Arc::clone(&source),
        };
        registry.templates.insert(source.id.clone(), template);
    }
    Ok(registry)
}

/// Candidates for every module of one registration.
pub fn create_programmatic_module_candidates(
    layer: AgentSourceLayer,
    node_id: &str,
    owner: &AgentSourceOwner,
    registration: &AgentSourceRegistration,
) -> Vec<AgentModuleCandidate> {
    registration
        .source
        .modules
        .iter()
        .map(|module| AgentSourceCandidate {
            backing: AgentSourceBacking::Programmatic {
                dependencies: None,
                module_id: module.logical_path.clone(),
                parameters: None,
                registry_id: registration.source.id.clone(),
                revision: registration.source.revision.clone(),
                semantic_revision: module.semantic_revision.clone(),
            },
            export_name: module.export_name.clone(),
            form: AgentSourceForm::Direct,
            layer,
            logical_path: module.logical_path.clone(),
            node_id: node_id.to_string(),
            owner: owner.clone(),
            source_id: format!("{}:{}", registration.source.id, module.logical_path),
        })
        .collect()
}

/// Input for [`instantiate_programmatic_template`].
pub struct InstantiateTemplateInput<'a> {
    pub anchor: &'a AgentModuleCandidate,
    pub dependencies: IndexMap<String, &'a AgentModuleCandidate>,
    pub logical_path: &'a str,
    pub owner: AgentSourceOwner,
    pub parameters: Option<JsonObject>,
    pub template: &'a RegisteredProgrammaticTemplate,
}

/// Derives one programmatic module from a registered template, anchored on a selected candidate.
pub fn instantiate_programmatic_template(
    input: InstantiateTemplateInput<'_>,
) -> CompileResult<AgentModuleCandidate> {
    let logical_path = validate_programmatic_logical_path(input.logical_path)?;
    let anchor_source_id = expect_non_empty(
        &input.anchor.source_id,
        "Derived programmatic module anchor source id",
    )?;
    let source_id = format!(
        "{}:{logical_path}:from:{anchor_source_id}",
        input.template.source.id
    );
    if !input
        .dependencies
        .values()
        .any(|candidate| candidate.source_id == anchor_source_id)
    {
        return Err(compile_err!(
            "Derived programmatic module \"{source_id}\" must include its anchor source as a dependency."
        ));
    }
    let mut aliases: Vec<(&String, &&AgentModuleCandidate)> = input.dependencies.iter().collect();
    aliases.sort_by(|(left, _), (right, _)| adam_discover::collate::locale_compare(left, right));
    let mut dependencies = IndexMap::new();
    for (alias, candidate) in aliases {
        expect_non_empty(alias, "Derived programmatic module dependency alias")?;
        if candidate.node_id != input.anchor.node_id {
            return Err(compile_err!(
                "Derived programmatic module \"{source_id}\" cannot depend on source \"{}\" from another node.",
                candidate.source_id
            ));
        }
        dependencies.insert(alias.clone(), candidate.source_id.clone());
    }
    Ok(AgentSourceCandidate {
        backing: AgentSourceBacking::Programmatic {
            dependencies: Some(dependencies),
            module_id: input.template.module.logical_path.clone(),
            parameters: Some(input.parameters.unwrap_or_default()),
            registry_id: input.template.source.id.clone(),
            revision: input.template.source.revision.clone(),
            semantic_revision: input.template.module.semantic_revision.clone(),
        },
        export_name: input.template.module.export_name.clone(),
        form: AgentSourceForm::Derived,
        layer: input.anchor.layer,
        logical_path,
        node_id: input.anchor.node_id.clone(),
        owner: input.owner,
        source_id,
    })
}

/// Composes candidates into one selection per canonical slot.
pub fn compose_agent_module_candidates(
    candidates: &[AgentSourceCandidate],
) -> CompileResult<ComposedAgentModuleCandidates> {
    let mut candidates_by_slot: IndexMap<String, Vec<&AgentSourceCandidate>> = IndexMap::new();
    let mut source_ids = std::collections::HashSet::new();

    for candidate in candidates {
        if !source_ids.insert(candidate.source_id.clone()) {
            return Err(compile_err!(
                "Agent source id \"{}\" is declared more than once in node \"{}\".",
                candidate.source_id,
                candidate.node_id
            ));
        }
        let slot = canonical_source_slot(&candidate.logical_path)?;
        candidates_by_slot.entry(slot).or_default().push(candidate);
    }

    let mut slots: Vec<(&String, &Vec<&AgentSourceCandidate>)> =
        candidates_by_slot.iter().collect();
    slots.sort_by(|(left, _), (right, _)| adam_discover::collate::locale_compare(left, right));

    let mut selected = IndexMap::new();
    let mut entries = Vec::new();

    for (slot, slot_candidates) in slots {
        let mut seen_precedence: Vec<(AgentSourceLayer, AgentSourceForm)> = Vec::new();
        for candidate in slot_candidates {
            let precedence = (candidate.layer, candidate.form);
            if seen_precedence.contains(&precedence) {
                return Err(compile_err!(
                    "Agent source slot \"{slot}\" has more than one {} {} candidate.",
                    candidate.layer.as_str(),
                    candidate.form.as_str()
                ));
            }
            seen_precedence.push(precedence);
        }

        let mut ordered: Vec<&AgentSourceCandidate> = slot_candidates.clone();
        // Stable sort: highest layer, then highest form, first.
        ordered.sort_by(|left, right| {
            right
                .layer
                .precedence()
                .cmp(&left.layer.precedence())
                .then(right.form.precedence().cmp(&left.form.precedence()))
        });
        let winner = ordered[0];
        selected.insert(slot.clone(), winner.clone());
        for loser in &ordered[1..] {
            entries.push(AgentSourceCompositionEntry::Shadowed {
                source: describe_agent_source_candidate(loser),
                winner_source_id: winner.source_id.clone(),
            });
        }
    }

    validate_selected_candidate_dependencies(&selected)?;

    Ok(ComposedAgentModuleCandidates {
        composition: AgentSourceComposition { entries },
        selected,
    })
}

/// Removes the selected source for a slot after its module exported a disable sentinel.
pub fn disable_composed_candidate(
    composed: &ComposedAgentModuleCandidates,
    candidate: &AgentSourceCandidate,
    allow_unmatched: bool,
) -> CompileResult<ComposedAgentModuleCandidates> {
    let slot = canonical_source_slot(&candidate.logical_path)?;
    let mut selected = composed.selected.clone();
    if selected.get(&slot).map(|c| c.source_id.as_str()) != Some(candidate.source_id.as_str()) {
        return Err(compile_err!(
            "Only the selected source for \"{slot}\" can disable that slot."
        ));
    }
    let replaced = composed.composition.entries.iter().any(|entry| {
        matches!(entry, AgentSourceCompositionEntry::Shadowed { winner_source_id, .. } if *winner_source_id == candidate.source_id)
    });
    if !replaced && !allow_unmatched {
        return Err(compile_err!(
            "Source \"{}\" disables a slot with no lower-precedence source.",
            candidate.logical_path
        ));
    }
    selected.shift_remove(&slot);
    let mut entries = composed.composition.entries.clone();
    entries.push(AgentSourceCompositionEntry::Disabled {
        source: describe_agent_source_candidate(candidate),
    });
    Ok(ComposedAgentModuleCandidates {
        composition: AgentSourceComposition { entries },
        selected,
    })
}

pub fn create_agent_module_binding(candidate: &AgentModuleCandidate) -> AgentModuleBinding {
    AgentModuleBinding {
        backing: candidate.backing.clone(),
        logical_path: candidate.logical_path.clone(),
        owner: candidate.owner.clone(),
    }
}

/// Loads one programmatic module's namespace from the registries that own it.
pub fn load_programmatic_module_namespace(
    backing: &AgentModuleBacking,
    dependency_namespaces: &IndexMap<String, ModuleNamespace>,
    registries: &[&AgentSourceRegistry],
) -> CompileResult<ModuleNamespace> {
    let AgentSourceBacking::Programmatic {
        dependencies,
        module_id,
        parameters,
        registry_id,
        revision,
        semantic_revision,
    } = backing
    else {
        return Err(compile_err!("Expected a programmatic module backing."));
    };
    let matching: Vec<&Arc<ProgrammaticAgentSource>> = registries
        .iter()
        .filter_map(|registry| registry.sources.get(registry_id))
        .collect();
    if matching.len() != 1 {
        return Err(compile_err!(
            "Expected exactly one registered programmatic source \"{registry_id}\", found {}.",
            matching.len()
        ));
    }
    let source = matching[0];
    if source.revision != *revision {
        return Err(compile_err!(
            "Programmatic source \"{}\" revision mismatch: artifact requires \"{revision}\", registry provides \"{}\".",
            source.id,
            source.revision
        ));
    }
    let Some(module) = source
        .modules
        .iter()
        .find(|candidate| candidate.logical_path == *module_id)
    else {
        return Err(compile_err!(
            "Programmatic source \"{}\" does not register module \"{module_id}\".",
            source.id
        ));
    };
    if module.semantic_revision != *semantic_revision {
        return Err(compile_err!(
            "Programmatic module \"{}:{}\" semantic revision does not match the compiled binding.",
            source.id,
            module.logical_path
        ));
    }
    let mut resolved = IndexMap::new();
    for (alias, source_id) in dependencies.iter().flatten() {
        let Some(namespace) = dependency_namespaces.get(alias) else {
            return Err(compile_err!(
                "Programmatic module \"{}:{}\" requires unresolved binding \"{source_id}\" as dependency \"{alias}\".",
                source.id,
                module.logical_path
            ));
        };
        resolved.insert(alias.clone(), namespace.clone());
    }
    (module.load_namespace)(&ProgrammaticModuleLoadContext {
        dependencies: resolved,
        parameters: parameters.clone().unwrap_or_default(),
    })
}

/// Canonical slot for a module logical path, after validating it as a programmatic path.
pub fn canonical_module_slot(logical_path: &str) -> CompileResult<String> {
    validate_programmatic_logical_path(logical_path)?;
    canonical_source_slot(logical_path)
}

/// Canonical composition slot for one logical path. Module extensions, folder forms and skill
/// packages collapse onto the same authored primitive identity.
pub fn canonical_source_slot(logical_path: &str) -> CompileResult<String> {
    let normalized = normalize_logical_path(logical_path);
    if normalized.is_empty()
        || normalized == "."
        || normalized.starts_with("../")
        || normalized.contains("/../")
        || path::normalize(&normalized) != normalized
    {
        return Err(compile_err!(
            "Agent source logical path \"{logical_path}\" is invalid."
        ));
    }
    let without_extension = strip_logical_path_extension(&normalized);
    if let Some(rest) = without_extension.strip_prefix("connections/")
        && let Some(name) = rest.strip_suffix("/connection")
        && !name.is_empty()
        && !name.contains('/')
    {
        return Ok(format!("connections/{name}"));
    }
    if without_extension == "sandbox/sandbox" {
        return Ok("sandbox".to_string());
    }
    if let Some(rest) = without_extension.strip_prefix("skills/")
        && let Some(name) = rest.strip_suffix("/SKILL")
        && !name.is_empty()
        && !name.contains('/')
    {
        return Ok(format!("skills/{name}"));
    }
    Ok(without_extension)
}

const MODULE_SLOT_EXTENSIONS: &[&str] = &[".cts", ".mts", ".cjs", ".mjs", ".ts", ".js", ".rs"];

fn module_slot_base_name(file_name: &str) -> Option<String> {
    if file_name.ends_with(".d.ts")
        || file_name.ends_with(".d.cts")
        || file_name.ends_with(".d.mts")
    {
        return None;
    }
    MODULE_SLOT_EXTENSIONS
        .iter()
        .find(|extension| file_name.ends_with(**extension) && file_name.len() > extension.len())
        .map(|extension| file_name[..file_name.len() - extension.len()].to_string())
}

/// Validates a programmatic module logical path: relative, non-traversing, module-extensioned, and
/// selecting a real module slot.
pub fn validate_programmatic_logical_path(input: &str) -> CompileResult<String> {
    if input.is_empty() || path::is_absolute(input) || input.contains('\\') {
        return Err(compile_err!(
            "Programmatic module logical path \"{input}\" must be a relative POSIX path."
        ));
    }
    let logical_path = normalize_logical_path(input);
    if logical_path == "."
        || logical_path.starts_with("../")
        || logical_path.contains("/../")
        || path::normalize(&logical_path) != logical_path
    {
        return Err(compile_err!(
            "Programmatic module logical path \"{input}\" may not traverse directories."
        ));
    }
    let segments: Vec<&str> = logical_path.split('/').collect();
    let file_name = segments.last().copied().unwrap_or("");
    let Some(base_name) = module_slot_base_name(file_name) else {
        return Err(compile_err!(
            "Programmatic module logical path \"{input}\" must use a supported module extension."
        ));
    };
    let root = segments[0];
    let extensionless = strip_logical_path_extension(&logical_path);
    let supported = (segments.len() == 1
        && ["agent", "memory", "sandbox"].contains(&extensionless.as_str()))
        || (root == "sandbox" && segments.len() == 2 && base_name == "sandbox")
        || ([
            "channels",
            "connections",
            "hooks",
            "instructions",
            "instrumentation",
            "memory",
            "schedules",
            "skills",
            "tools",
        ]
        .contains(&root)
            && segments.len() >= 2);
    if !supported {
        return Err(compile_err!(
            "Programmatic module logical path \"{input}\" does not select an eve module slot."
        ));
    }
    Ok(logical_path)
}

pub fn describe_agent_source_candidate(candidate: &AgentSourceCandidate) -> AgentSourceDescriptor {
    AgentSourceDescriptor {
        backing: candidate.backing.clone(),
        form: candidate.form,
        layer: candidate.layer,
        logical_path: candidate.logical_path.clone(),
        owner: candidate.owner.clone(),
        source_id: candidate.source_id.clone(),
    }
}

fn validate_selected_candidate_dependencies(
    selected: &IndexMap<String, AgentSourceCandidate>,
) -> CompileResult<()> {
    let selected_source_ids: std::collections::HashSet<&str> = selected
        .values()
        .map(|candidate| candidate.source_id.as_str())
        .collect();
    for candidate in selected.values() {
        let Some(dependencies) = candidate.backing.dependencies() else {
            continue;
        };
        for source_id in dependencies.values() {
            if !selected_source_ids.contains(source_id.as_str()) {
                return Err(compile_err!(
                    "Derived programmatic source \"{}\" depends on unselected source \"{source_id}\".",
                    candidate.source_id
                ));
            }
        }
    }
    Ok(())
}

fn expect_non_empty(value: &str, label: &str) -> CompileResult<String> {
    if value.trim().is_empty() {
        return Err(compile_err!("{label} must be non-empty."));
    }
    Ok(value.to_string())
}
