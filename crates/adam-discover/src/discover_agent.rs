//! Discovering the authored agent source graph (`discover/discover-agent.ts`).

use crate::connections::discover_connection_sources;
use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::discover_subagent::discover_subagents;
use crate::error::DiscoverResult;
use crate::extensions::{
    DISCOVER_EXTENSION_AGENT_CONFIG_UNSUPPORTED, DISCOVER_EXTENSION_INSTRUMENTATION_UNSUPPORTED,
    DISCOVER_EXTENSION_MEMORY_UNSUPPORTED, DISCOVER_EXTENSION_MOUNT_AMBIGUOUS,
    DISCOVER_EXTENSION_MOUNT_CYCLE, DISCOVER_EXTENSION_MOUNT_MISSING_DECLARATION,
    DISCOVER_EXTENSION_SANDBOX_UNSUPPORTED, locate_extension_mount, mount_namespace,
};
use crate::filesystem::{
    AgentRootEntryKind, classify_agent_root_entry, matches_supported_module_base_name,
    normalize_logical_path,
};
use crate::grammar::{
    DISCOVER_CHANNELS_DIRECTORY_INVALID, DISCOVER_EXTENSIONS_DIRECTORY_INVALID,
    DISCOVER_HOOKS_DIRECTORY_INVALID, DISCOVER_INSTRUMENTATION_DIRECTORY_INVALID,
    DISCOVER_TOOLS_DIRECTORY_INVALID, create_channel_name_diagnostic,
    create_extension_name_diagnostic, create_hook_name_diagnostic,
    create_instrumentation_name_diagnostic, create_instrumentation_removed_single_file_diagnostic,
    create_tool_name_diagnostic, create_unsupported_root_directory_diagnostics,
    discover_flat_module_source, discover_instructions_source, read_sorted_directory_entries,
};
use crate::lib_sources::discover_lib_sources;
use crate::manifest::{
    AgentSourceManifest, CreateAgentSourceManifestInput, ExtensionSourceRef,
    ResolvedExtensionMount, create_agent_source_manifest, create_module_source_ref,
};
use crate::memory::discover_memory_sources;
use crate::module_grammar::ModuleGrammar;
use crate::named_source_directory::{
    DiscoverNamedSourceDirectoryInput, discover_named_source_directory,
};
use crate::package_manifest::{PackageManifest, strip_npm_package_scope};
use crate::path;
use crate::project_source::{DiskProjectSource, ProjectSource, ProjectSourceEntry};
use crate::sandbox::discover_sandbox_source;
use crate::schedules::discover_schedule_sources;
use crate::skills::{DiscoverSkillsInput, discover_skills};

/// Discovery role. `Agent` resolves mounted extensions and accepts agent-level config. `Extension`
/// discovers an extension's own source tree: it rejects `agent.<ext>`/`sandbox`, while nested
/// extension mounts retain cycle-checked ancestry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DiscoverRole {
    #[default]
    Agent,
    Extension,
}

/// Input for discovering the authored agent source graph from resolved roots.
pub struct DiscoverAgentInput<'a> {
    pub agent_root: &'a str,
    pub app_root: &'a str,
    /// Project source for all reads; defaults to disk.
    pub source: Option<&'a dyn ProjectSource>,
    /// Module grammar; defaults to [`ModuleGrammar::rust`].
    pub grammar: Option<&'a ModuleGrammar>,
    pub role: DiscoverRole,
}

impl<'a> DiscoverAgentInput<'a> {
    pub fn new(agent_root: &'a str, app_root: &'a str) -> Self {
        Self {
            agent_root,
            app_root,
            source: None,
            grammar: None,
            role: DiscoverRole::Agent,
        }
    }

    pub fn source(mut self, source: &'a dyn ProjectSource) -> Self {
        self.source = Some(source);
        self
    }

    pub fn grammar(mut self, grammar: &'a ModuleGrammar) -> Self {
        self.grammar = Some(grammar);
        self
    }

    pub fn role(mut self, role: DiscoverRole) -> Self {
        self.role = role;
        self
    }
}

/// Result of discovering one authored agent source graph.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscoverAgentResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub manifest: AgentSourceManifest,
}

/// Discovers the current agent's authored source graph without importing authored modules.
pub fn discover_agent(input: DiscoverAgentInput<'_>) -> DiscoverResult<DiscoverAgentResult> {
    let disk = DiskProjectSource;
    let default_grammar = ModuleGrammar::default();
    let cx = DiscoverContext::new(
        input.source.unwrap_or(&disk),
        input.grammar.unwrap_or(&default_grammar),
    );
    discover_agent_with(cx, input.agent_root, input.app_root, input.role)
}

/// [`discover_agent`] over an explicit context.
pub fn discover_agent_with(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    app_root: &str,
    role: DiscoverRole,
) -> DiscoverResult<DiscoverAgentResult> {
    discover_agent_with_ancestry(cx, agent_root, app_root, role, &[])
}

fn discover_agent_with_ancestry(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    app_root: &str,
    role: DiscoverRole,
    ancestors: &[String],
) -> DiscoverResult<DiscoverAgentResult> {
    let mut ancestry = ancestors.to_vec();
    ancestry.push(path::resolve(agent_root));
    let app_root = path::resolve(app_root);
    let agent_root = path::resolve(agent_root);
    let mut diagnostics: Vec<DiscoverDiagnostic> = Vec::new();
    let package_name = try_read_package_name(cx, &app_root);
    let root_entries = read_sorted_directory_entries(cx.source, &agent_root)?;

    diagnostics.extend(create_unsupported_root_directory_diagnostics(
        &|name, entry_type| {
            classify_agent_root_entry(cx.grammar, name, entry_type) != AgentRootEntryKind::Unknown
        },
        &|directory_name| {
            format!("Ignoring unsupported directory \"{directory_name}/\" in the agent root.")
        },
        &root_entries,
        &agent_root,
    ));

    let instructions_result = discover_instructions_source(
        cx,
        &root_entries,
        &agent_root,
        role != DiscoverRole::Extension,
    )?;
    diagnostics.extend(instructions_result.diagnostics);

    let config_module_result =
        discover_flat_module_source(cx.grammar, &root_entries, &agent_root, "agent", None);
    diagnostics.extend(config_module_result.diagnostics);

    let validate_channel =
        |segment: &str, source_path: &str| create_channel_name_diagnostic(segment, source_path);
    let mut channels_input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "channels",
        DISCOVER_CHANNELS_DIRECTORY_INVALID,
        format!(
            "Expected \"{}\" to be a directory of authored channels.",
            path::join2(&agent_root, "channels")
        ),
        true,
        &root_entries,
        &agent_root,
    );
    channels_input.validate_segment = Some(&validate_channel);
    let channels_result = discover_named_source_directory(cx, channels_input)?;
    diagnostics.extend(channels_result.diagnostics);

    let lib_result = discover_lib_sources(cx, &agent_root, &root_entries)?;
    diagnostics.extend(lib_result.diagnostics);

    let schedules_result = discover_schedule_sources(cx, &agent_root, &root_entries)?;
    diagnostics.extend(schedules_result.diagnostics);

    let connections_result = discover_connection_sources(cx, &root_entries, &agent_root)?;
    diagnostics.extend(connections_result.diagnostics);

    let memory_result = discover_memory_sources(cx, &root_entries, &agent_root)?;
    diagnostics.extend(memory_result.diagnostics);

    let sandbox_result = discover_sandbox_source(cx, &root_entries, &agent_root)?;
    diagnostics.extend(sandbox_result.diagnostics);

    if role == DiscoverRole::Extension {
        if let Some(module) = &config_module_result.module {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_EXTENSION_AGENT_CONFIG_UNSUPPORTED,
                format!(
                    "An extension may not declare agent config (agent{}) — model, limits, and sandbox are the consuming agent's to own.",
                    cx.grammar.primary_extension
                ),
                path::join2(&agent_root, &module.logical_path),
            ));
        }
        if let Some(instrumentation_directory) = root_entries
            .iter()
            .find(|entry| entry.name == "instrumentation" && entry.is_directory())
        {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_EXTENSION_INSTRUMENTATION_UNSUPPORTED,
                "An extension may not declare instrumentation providers — process-wide observability belongs to the consuming agent.",
                path::join2(&agent_root, &instrumentation_directory.name),
            ));
        }
        if let Some(first_memory) = memory_result.memories.first() {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_EXTENSION_MEMORY_UNSUPPORTED,
                "An extension may not declare memory — scope and lifecycle state belong to the consuming application.",
                path::join2(&agent_root, &first_memory.module.logical_path),
            ));
        }
        if let Some(sandbox) = &sandbox_result.sandbox {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_EXTENSION_SANDBOX_UNSUPPORTED,
                "An extension may not declare a sandbox — it is the consuming agent's to own.",
                path::join2(&agent_root, &sandbox.logical_path),
            ));
        }
    }

    let validate_tool =
        |segment: &str, source_path: &str| create_tool_name_diagnostic(segment, source_path);
    let mut tools_input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "tools",
        DISCOVER_TOOLS_DIRECTORY_INVALID,
        format!(
            "Expected \"{}\" to be a directory of authored tools.",
            path::join2(&agent_root, "tools")
        ),
        true,
        &root_entries,
        &agent_root,
    );
    tools_input.validate_segment = Some(&validate_tool);
    let tools_result = discover_named_source_directory(cx, tools_input)?;
    diagnostics.extend(tools_result.diagnostics);

    let validate_hook =
        |segment: &str, source_path: &str| create_hook_name_diagnostic(segment, source_path);
    let mut hooks_input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "hooks",
        DISCOVER_HOOKS_DIRECTORY_INVALID,
        format!(
            "Expected \"{}\" to be a directory of authored hooks.",
            path::join2(&agent_root, "hooks")
        ),
        true,
        &root_entries,
        &agent_root,
    );
    hooks_input.validate_segment = Some(&validate_hook);
    let hooks_result = discover_named_source_directory(cx, hooks_input)?;
    diagnostics.extend(hooks_result.diagnostics);

    // A root-level `instrumentation.<ext>` file is the layout eve removed in favor of one file per
    // provider under `instrumentation/` (`internal/instrumentation-layout.ts`'s
    // `findRemovedInstrumentationFile`). Agent-scoped only: eve never resolves instrumentation for
    // an extension root, and extensions already reject the whole `instrumentation/` directory below.
    if role != DiscoverRole::Extension
        && let Some(removed_file) = root_entries.iter().find(|entry| {
            entry.is_file()
                && matches_supported_module_base_name(cx.grammar, &entry.name, "instrumentation")
        })
    {
        diagnostics.push(create_instrumentation_removed_single_file_diagnostic(
            &path::join2(&agent_root, &removed_file.name),
        ));
    }

    // `instrumentation/<n>.*`: flat, one provider per file (`internal/instrumentation-layout.ts`'s
    // `collectInstrumentationProviderModules`, which does not descend into subdirectories; authored
    // test files are skipped by every named-source-directory walk, see `named_source_directory.rs`).
    // Extensions reject the whole directory above; still walk it here so a malformed provider
    // filename is diagnosed the same way it would be for the agent role.
    let validate_instrumentation = |segment: &str, source_path: &str| {
        create_instrumentation_name_diagnostic(segment, source_path)
    };
    let mut instrumentation_input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "instrumentation",
        DISCOVER_INSTRUMENTATION_DIRECTORY_INVALID,
        format!(
            "Expected \"{}\" to be a directory of authored instrumentation providers.",
            path::join2(&agent_root, "instrumentation")
        ),
        false,
        &root_entries,
        &agent_root,
    );
    instrumentation_input.validate_segment = Some(&validate_instrumentation);
    let instrumentation_result = discover_named_source_directory(cx, instrumentation_input)?;
    diagnostics.extend(instrumentation_result.diagnostics);

    let extensions_result = discover_extension_mount_files(cx, &agent_root, &root_entries)?;
    diagnostics.extend(extensions_result.diagnostics);

    let skills_result = discover_skills(
        cx,
        DiscoverSkillsInput {
            agent_root: agent_root.clone(),
            ..Default::default()
        },
    )?;
    diagnostics.extend(skills_result.diagnostics);

    let subagents_result = discover_subagents(cx, &agent_root, &app_root, None, None)?;
    diagnostics.extend(subagents_result.diagnostics);

    let mount_collection =
        collect_extension_mounts(cx, &agent_root, &extensions_result.sources, &root_entries)?;
    diagnostics.extend(mount_collection.diagnostics);

    let result = resolve_extension_mounts_with_ancestry(
        cx,
        &agent_root,
        &app_root,
        &mount_collection.mounts,
        &ancestry,
    )?;
    diagnostics.extend(result.diagnostics);
    let resolved_extensions = result.mounts;

    let is_extension = role == DiscoverRole::Extension;
    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_id: None,
        agent_root,
        app_root,
        channels: modules_of(channels_result.sources),
        connections: connections_result.connections,
        config_module: if is_extension {
            None
        } else {
            config_module_result.module
        },
        diagnostics: diagnostics.clone(),
        extensions: mount_collection
            .mounts
            .iter()
            .map(|descriptor| descriptor.mount_ref.clone())
            .collect(),
        resolved_extensions,
        hooks: modules_of(hooks_result.sources),
        instrumentation: if is_extension {
            vec![]
        } else {
            modules_of(instrumentation_result.sources)
        },
        memories: if is_extension {
            vec![]
        } else {
            memory_result.memories
        },
        lib: lib_result.lib,
        package_name,
        instructions: instructions_result.instructions,
        sandbox: if is_extension {
            None
        } else {
            sandbox_result.sandbox
        },
        sandbox_workspaces: if is_extension {
            vec![]
        } else {
            sandbox_result.sandbox_workspace.into_iter().collect()
        },
        schedules: schedules_result.schedules,
        skills: skills_result.skills,
        tools: modules_of(tools_result.sources),
        subagents: subagents_result.subagents,
    });

    Ok(DiscoverAgentResult {
        diagnostics,
        manifest,
    })
}

pub(crate) fn modules_of(
    sources: Vec<crate::manifest::MarkdownOrModuleSourceRef<()>>,
) -> Vec<adam_definitions::source_ref::ModuleSourceRef> {
    sources
        .into_iter()
        .filter_map(|source| source.as_module().cloned())
        .collect()
}

/// One extension mount discovered under `agent/extensions/`, in either the flat file form or the
/// directory form.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionMountDescriptor {
    /// Mount namespace prefixed onto every composed contribution.
    pub namespace: String,
    /// Module ref for the mount declaration the package specifier is read from.
    pub mount_ref: ExtensionSourceRef,
    /// Absolute path to the mount directory when this is the directory form.
    pub overrides_root: Option<String>,
}

/// Result of [`resolve_extension_mounts`].
pub struct ResolveExtensionMountsResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub mounts: Vec<ResolvedExtensionMount>,
}

/// Resolves extension declarations into their discovered source manifests.
pub fn resolve_extension_mounts(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    app_root: &str,
    mounts: &[ExtensionMountDescriptor],
) -> DiscoverResult<ResolveExtensionMountsResult> {
    resolve_extension_mounts_with_ancestry(
        cx,
        agent_root,
        app_root,
        mounts,
        &[path::resolve(agent_root)],
    )
}

fn resolve_extension_mounts_with_ancestry(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    app_root: &str,
    mounts: &[ExtensionMountDescriptor],
    ancestors: &[String],
) -> DiscoverResult<ResolveExtensionMountsResult> {
    let mut diagnostics = Vec::new();
    let mut resolved = Vec::new();

    for descriptor in mounts {
        let located = locate_extension_mount(
            cx,
            agent_root,
            app_root,
            &descriptor.mount_ref,
            &descriptor.namespace,
        )?;
        diagnostics.extend(located.diagnostics);
        let Some(location) = located.location else {
            continue;
        };

        if ancestors.len() > 64 || ancestors.contains(&path::resolve(&location.source_root)) {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_EXTENSION_MOUNT_CYCLE,
                "Extension mounts must have acyclic ancestry of at most 64 levels.".to_string(),
                path::join2(agent_root, &descriptor.mount_ref.logical_path),
            ));
            continue;
        }
        let extension_result = discover_agent_with_ancestry(
            cx,
            &location.source_root,
            &location.package_root,
            DiscoverRole::Extension,
            ancestors,
        )?;
        diagnostics.extend(extension_result.diagnostics);

        let mut overrides = None;
        if let Some(overrides_root) = &descriptor.overrides_root {
            let overrides_result = discover_agent_with_ancestry(
                cx,
                overrides_root,
                app_root,
                DiscoverRole::Extension,
                ancestors,
            )?;
            diagnostics.extend(overrides_result.diagnostics);
            overrides = Some(overrides_result.manifest);
        }

        resolved.push(ResolvedExtensionMount {
            namespace: location.namespace,
            specifier: location.specifier,
            package_name: location.package_name,
            package_root: location.package_root,
            source_root: location.source_root,
            manifest: extension_result.manifest,
            external_dependencies: location.external_dependencies,
            overrides,
        });
    }

    Ok(ResolveExtensionMountsResult {
        diagnostics,
        mounts: resolved,
    })
}

/// Result of [`discover_extension_mount_declarations`].
pub struct DiscoverExtensionMountDeclarationsResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub mounts: Vec<ExtensionMountDescriptor>,
}

/// Discovers extension mount declarations without resolving or inspecting their package
/// distributions.
pub fn discover_extension_mount_declarations(
    cx: DiscoverContext<'_>,
    agent_root: &str,
) -> DiscoverResult<DiscoverExtensionMountDeclarationsResult> {
    let agent_root = path::resolve(agent_root);
    let root_entries = read_sorted_directory_entries(cx.source, &agent_root)?;
    let extensions_result = discover_extension_mount_files(cx, &agent_root, &root_entries)?;
    let collection =
        collect_extension_mounts(cx, &agent_root, &extensions_result.sources, &root_entries)?;
    let mut diagnostics = extensions_result.diagnostics;
    diagnostics.extend(collection.diagnostics);
    Ok(DiscoverExtensionMountDeclarationsResult {
        diagnostics,
        mounts: collection.mounts,
    })
}

struct ExtensionMountFiles {
    diagnostics: Vec<DiscoverDiagnostic>,
    sources: Vec<ExtensionSourceRef>,
}

fn discover_extension_mount_files(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    root_entries: &[ProjectSourceEntry],
) -> DiscoverResult<ExtensionMountFiles> {
    let validate =
        |segment: &str, source_path: &str| create_extension_name_diagnostic(segment, source_path);
    let mut input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "extensions",
        DISCOVER_EXTENSIONS_DIRECTORY_INVALID,
        format!(
            "Expected \"{}\" to be a directory of extension mounts.",
            path::join2(agent_root, "extensions")
        ),
        false,
        root_entries,
        agent_root,
    );
    input.validate_segment = Some(&validate);
    let result = discover_named_source_directory(cx, input)?;
    Ok(ExtensionMountFiles {
        diagnostics: result.diagnostics,
        sources: modules_of(result.sources),
    })
}

struct ExtensionMountCollection {
    diagnostics: Vec<DiscoverDiagnostic>,
    mounts: Vec<ExtensionMountDescriptor>,
}

/// Collects extension mounts in both the flat file form and the directory form, validating
/// directory names and rejecting a namespace claimed by both forms.
fn collect_extension_mounts(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    file_mounts: &[ExtensionSourceRef],
    root_entries: &[ProjectSourceEntry],
) -> DiscoverResult<ExtensionMountCollection> {
    let mut diagnostics = Vec::new();
    let extensions_root = path::join2(agent_root, "extensions");
    let ext = cx.grammar.primary_extension;

    let file_descriptors: Vec<ExtensionMountDescriptor> = file_mounts
        .iter()
        .map(|mount_ref| ExtensionMountDescriptor {
            namespace: mount_namespace(cx.grammar, &mount_ref.logical_path),
            mount_ref: mount_ref.clone(),
            overrides_root: None,
        })
        .collect();
    let file_namespaces: Vec<&str> = file_descriptors
        .iter()
        .map(|d| d.namespace.as_str())
        .collect();

    let extensions_entry = root_entries.iter().find(|entry| entry.name == "extensions");
    let mut directory_descriptors: Vec<ExtensionMountDescriptor> = Vec::new();
    let mut ambiguous_namespaces: Vec<String> = Vec::new();

    if extensions_entry.is_some_and(|entry| entry.is_directory()) {
        let entries = read_sorted_directory_entries(cx.source, &extensions_root)?;
        for entry in entries {
            if !entry.is_directory() {
                continue;
            }
            let namespace = entry.name.clone();
            let mount_dir = path::join2(&extensions_root, &namespace);
            if let Some(name_diagnostic) = create_extension_name_diagnostic(&namespace, &mount_dir)
            {
                diagnostics.push(name_diagnostic);
                continue;
            }

            let mount_entries = read_sorted_directory_entries(cx.source, &mount_dir)?;
            let declaration_result = discover_flat_module_source(
                cx.grammar,
                &mount_entries,
                &mount_dir,
                "extension",
                None,
            );
            diagnostics.extend(declaration_result.diagnostics);

            let Some(module) = declaration_result.module else {
                diagnostics.push(create_discover_error_diagnostic(
                    DISCOVER_EXTENSION_MOUNT_MISSING_DECLARATION,
                    format!(
                        "Extension mount directory \"extensions/{namespace}/\" must declare its mount in \"extension{ext}\" (or another supported module extension)."
                    ),
                    mount_dir,
                ));
                continue;
            };

            if file_namespaces.contains(&namespace.as_str())
                && !ambiguous_namespaces.contains(&namespace)
            {
                ambiguous_namespaces.push(namespace.clone());
            }

            directory_descriptors.push(ExtensionMountDescriptor {
                namespace: namespace.clone(),
                mount_ref: create_module_source_ref(&normalize_logical_path(&path::join(&[
                    "extensions",
                    &namespace,
                    &module.logical_path,
                ]))),
                overrides_root: Some(mount_dir),
            });
        }
    }

    for namespace in &ambiguous_namespaces {
        diagnostics.push(create_discover_error_diagnostic(
            DISCOVER_EXTENSION_MOUNT_AMBIGUOUS,
            format!(
                "Extension namespace \"{namespace}\" is claimed by both a file mount (\"extensions/{namespace}{ext}\") and a directory mount (\"extensions/{namespace}/\"). Keep only one."
            ),
            extensions_root.clone(),
        ));
    }

    let mounts = file_descriptors
        .into_iter()
        .chain(directory_descriptors)
        .filter(|descriptor| !ambiguous_namespaces.contains(&descriptor.namespace))
        .collect();

    Ok(ExtensionMountCollection {
        diagnostics,
        mounts,
    })
}

/// Reads the package name from the app root's package manifest (npm scope stripped). `None` when
/// the file does not exist, cannot be parsed, or has no non-empty string `name`.
fn try_read_package_name(cx: DiscoverContext<'_>, app_root: &str) -> Option<String> {
    let manifest_path = path::join2(app_root, cx.grammar.package_manifest_file_name);
    let text = cx.source.read_text_file(&manifest_path).ok()?;
    let manifest = PackageManifest::parse(cx.grammar, &text).ok()?;
    let name = manifest.name()?;
    if name.is_empty() {
        return None;
    }
    Some(strip_npm_package_scope(name))
}
