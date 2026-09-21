//! Local subagent discovery (`discover/discover-subagent.ts`).

use crate::connections::discover_connection_sources;
use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::discover_agent::{
    discover_extension_mount_declarations, modules_of, resolve_extension_mounts,
};
use crate::error::DiscoverResult;
use crate::filesystem::{
    LocalSubagentEntryKind, classify_local_subagent_entry, get_directory_entry_type,
    get_supported_module_base_name, normalize_logical_path,
};
use crate::grammar::{
    DISCOVER_HOOKS_DIRECTORY_INVALID, DISCOVER_TOOLS_DIRECTORY_INVALID, MissingDiagnostic,
    create_hook_name_diagnostic, create_tool_name_diagnostic,
    create_unsupported_root_directory_diagnostics, discover_flat_module_source,
    discover_instructions_source, read_sorted_directory_entries,
};
use crate::lib_sources::discover_lib_sources;
use crate::manifest::{
    CreateAgentSourceManifestInput, CreateLocalSubagentSourceRefInput, LocalSubagentSourceRef,
    SubagentSourceRef, create_agent_source_manifest, create_local_subagent_source_ref,
    create_module_source_ref,
};
use crate::memory::discover_memory_sources;
use crate::named_source_directory::{
    DiscoverNamedSourceDirectoryInput, discover_named_source_directory,
};
use crate::path;
use crate::project_source::{ProjectSourceEntry, ProjectSourceEntryKind};
use crate::sandbox::discover_sandbox_source;
use crate::skills::{DiscoverSkillsInput, discover_skills};

pub const DISCOVER_LOCAL_SUBAGENT_SCHEDULES_INVALID: &str =
    "discover/local-subagent-schedules-invalid";
pub const DISCOVER_REQUIRED_SUBAGENT_CONFIG_MODULE_MISSING: &str =
    "discover/required-subagent-config-module-missing";
pub const DISCOVER_SUBAGENTS_DIRECTORY_INVALID: &str = "discover/subagents-directory-invalid";

/// Result of discovering local subagent packages.
pub struct DiscoverSubagentsResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub subagents: Vec<SubagentSourceRef>,
}

/// Discovers local subagent packages recursively without importing authored modules.
pub fn discover_subagents(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    app_root: &str,
    subagents_directory_path: Option<&str>,
    subagents_logical_path: Option<&str>,
) -> DiscoverResult<DiscoverSubagentsResult> {
    let agent_root = path::resolve(agent_root);
    let subagents_directory_path = path::resolve(
        &subagents_directory_path
            .map(str::to_string)
            .unwrap_or_else(|| path::join2(&agent_root, "subagents")),
    );
    let subagents_logical_path = normalize_logical_path(
        &subagents_logical_path
            .map(str::to_string)
            .unwrap_or_else(|| path::relative(&agent_root, &subagents_directory_path)),
    );

    match cx.source.stat(&subagents_directory_path) {
        ProjectSourceEntryKind::Missing => {
            return Ok(DiscoverSubagentsResult {
                diagnostics: vec![],
                subagents: vec![],
            });
        }
        ProjectSourceEntryKind::Directory => {}
        _ => {
            return Ok(DiscoverSubagentsResult {
                diagnostics: vec![create_discover_error_diagnostic(
                    DISCOVER_SUBAGENTS_DIRECTORY_INVALID,
                    format!(
                        "Expected \"{subagents_directory_path}\" to be a directory of authored subagents."
                    ),
                    subagents_directory_path,
                )],
                subagents: vec![],
            });
        }
    }

    let entries = read_sorted_directory_entries(cx.source, &subagents_directory_path)?;
    let mut diagnostics = Vec::new();
    let mut subagents = Vec::new();

    for entry in &entries {
        if entry.is_file() {
            let Some(subagent_id) = get_supported_module_base_name(cx.grammar, &entry.name) else {
                continue;
            };
            subagents.push(discover_single_file_subagent(
                &agent_root,
                app_root,
                &subagent_id,
                &path::join2(&subagents_logical_path, &entry.name),
                &path::join2(&subagents_directory_path, &entry.name),
            ));
            continue;
        }

        if !entry.is_directory() {
            continue;
        }

        let local = discover_local_subagent_package(
            cx,
            app_root,
            &entry.name,
            &path::join2(&subagents_logical_path, &entry.name),
            &path::join2(&subagents_directory_path, &entry.name),
        )?;
        diagnostics.extend(local.diagnostics);
        subagents.push(local.subagent);
    }

    Ok(DiscoverSubagentsResult {
        diagnostics,
        subagents,
    })
}

fn discover_single_file_subagent(
    agent_root: &str,
    app_root: &str,
    subagent_id: &str,
    subagent_logical_path: &str,
    subagent_path: &str,
) -> LocalSubagentSourceRef {
    let config_module = create_module_source_ref(subagent_logical_path);
    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_id: Some(subagent_id.to_string()),
        agent_root: agent_root.to_string(),
        app_root: app_root.to_string(),
        config_module: Some(config_module),
        ..Default::default()
    });
    create_local_subagent_source_ref(CreateLocalSubagentSourceRefInput {
        entry_path: subagent_path.to_string(),
        logical_path: subagent_logical_path.to_string(),
        manifest,
        root_path: agent_root.to_string(),
        source_id: None,
        subagent_id: subagent_id.to_string(),
    })
}

struct LocalSubagentPackage {
    diagnostics: Vec<DiscoverDiagnostic>,
    subagent: LocalSubagentSourceRef,
}

fn discover_local_subagent_package(
    cx: DiscoverContext<'_>,
    app_root: &str,
    subagent_id: &str,
    subagent_logical_path: &str,
    subagent_root: &str,
) -> DiscoverResult<LocalSubagentPackage> {
    let mut diagnostics = Vec::new();
    let root_entries = read_sorted_directory_entries(cx.source, subagent_root)?;

    diagnostics.extend(create_unsupported_root_directory_diagnostics(
        &|name, entry_type| {
            classify_local_subagent_entry(cx.grammar, name, entry_type)
                != LocalSubagentEntryKind::Unknown
        },
        &|directory_name| {
            format!(
                "Ignoring unsupported directory \"{directory_name}/\" in the local subagent root."
            )
        },
        &root_entries,
        subagent_root,
    ));

    let instructions_result =
        discover_instructions_source(cx, &root_entries, subagent_root, false)?;
    diagnostics.extend(instructions_result.diagnostics);

    let config_module_result = discover_flat_module_source(
        cx.grammar,
        &root_entries,
        subagent_root,
        "agent",
        Some(MissingDiagnostic {
            code: DISCOVER_REQUIRED_SUBAGENT_CONFIG_MODULE_MISSING.to_string(),
            message: format!(
                "Expected one authored subagent config module at {}.",
                cx.grammar.module_file_name_alternatives("agent")
            ),
        }),
    );
    diagnostics.extend(config_module_result.diagnostics);

    let connections_result = discover_connection_sources(cx, &root_entries, subagent_root)?;
    diagnostics.extend(connections_result.diagnostics);

    let memory_result = discover_memory_sources(cx, &root_entries, subagent_root)?;
    diagnostics.extend(memory_result.diagnostics);

    let sandbox_result = discover_sandbox_source(cx, &root_entries, subagent_root)?;
    diagnostics.extend(sandbox_result.diagnostics);

    let validate_tool =
        |segment: &str, source_path: &str| create_tool_name_diagnostic(segment, source_path);
    let mut tools_input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "tools",
        DISCOVER_TOOLS_DIRECTORY_INVALID,
        format!(
            "Expected \"{}\" to be a directory of authored tools.",
            path::join2(subagent_root, "tools")
        ),
        true,
        &root_entries,
        subagent_root,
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
            path::join2(subagent_root, "hooks")
        ),
        true,
        &root_entries,
        subagent_root,
    );
    hooks_input.validate_segment = Some(&validate_hook);
    let hooks_result = discover_named_source_directory(cx, hooks_input)?;
    diagnostics.extend(hooks_result.diagnostics);

    let lib_result = discover_lib_sources(cx, subagent_root, &root_entries)?;
    diagnostics.extend(lib_result.diagnostics);

    diagnostics.extend(create_local_subagent_schedule_diagnostics(
        cx,
        subagent_root,
        &root_entries,
    ));

    let skills_result = discover_skills(
        cx,
        DiscoverSkillsInput {
            agent_root: subagent_root.to_string(),
            ..Default::default()
        },
    )?;
    diagnostics.extend(skills_result.diagnostics);

    let subagents_result = discover_subagents(cx, subagent_root, app_root, None, None)?;
    diagnostics.extend(subagents_result.diagnostics);

    let extensions_result = discover_extension_mount_declarations(cx, subagent_root)?;
    diagnostics.extend(extensions_result.diagnostics);
    let resolved_extensions =
        resolve_extension_mounts(cx, subagent_root, app_root, &extensions_result.mounts)?;
    diagnostics.extend(resolved_extensions.diagnostics);

    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_id: None,
        agent_root: subagent_root.to_string(),
        app_root: app_root.to_string(),
        channels: vec![],
        connections: connections_result.connections,
        config_module: config_module_result.module,
        diagnostics: diagnostics.clone(),
        extensions: extensions_result
            .mounts
            .iter()
            .map(|mount| mount.mount_ref.clone())
            .collect(),
        resolved_extensions: resolved_extensions.mounts,
        hooks: modules_of(hooks_result.sources),
        instrumentation: vec![],
        memories: memory_result.memories,
        lib: lib_result.lib,
        package_name: None,
        instructions: instructions_result.instructions,
        sandbox: sandbox_result.sandbox,
        sandbox_workspaces: sandbox_result.sandbox_workspace.into_iter().collect(),
        schedules: vec![],
        skills: skills_result.skills,
        tools: modules_of(tools_result.sources),
        subagents: subagents_result.subagents,
    });

    Ok(LocalSubagentPackage {
        diagnostics,
        subagent: create_local_subagent_source_ref(CreateLocalSubagentSourceRefInput {
            entry_path: subagent_root.to_string(),
            logical_path: subagent_logical_path.to_string(),
            manifest,
            root_path: subagent_root.to_string(),
            source_id: None,
            subagent_id: subagent_id.to_string(),
        }),
    })
}

fn create_local_subagent_schedule_diagnostics(
    cx: DiscoverContext<'_>,
    subagent_root: &str,
    root_entries: &[ProjectSourceEntry],
) -> Vec<DiscoverDiagnostic> {
    root_entries
        .iter()
        .filter(|entry| {
            classify_local_subagent_entry(cx.grammar, &entry.name, get_directory_entry_type(entry))
                == LocalSubagentEntryKind::InvalidSchedulesDirectory
        })
        .map(|entry| {
            let schedules_path = path::join2(subagent_root, &entry.name);
            create_discover_error_diagnostic(
                DISCOVER_LOCAL_SUBAGENT_SCHEDULES_INVALID,
                format!("Local subagent packages cannot define schedules at \"{schedules_path}\"."),
                schedules_path,
            )
        })
        .collect()
}
