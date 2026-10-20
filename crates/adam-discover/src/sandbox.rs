//! Sandbox discovery (`discover/sandbox.ts`): `sandbox/` folder (module + `workspace/`) or the
//! top-level `sandbox.<ext>` shorthand.

use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::error::DiscoverResult;
use crate::filesystem::normalize_logical_path;
use crate::grammar::{
    DISCOVER_MODULE_SLOT_COLLISION, DISCOVER_SANDBOX_DIRECTORY_INVALID, format_quoted_file_list,
    read_sorted_directory_entries,
};
use crate::manifest::{
    SandboxSourceRef, SandboxWorkspaceFolderSourceRef, create_module_source_ref,
    create_path_derived_source_id,
};
use crate::path;
use crate::project_source::{ProjectSource, ProjectSourceEntry};
use crate::slots::{collect_flat_slot_candidates, collect_named_slot_candidates};

const SANDBOX_DIRECTORY_NAME: &str = "sandbox";
const SANDBOX_WORKSPACE_DIRECTORY_NAME: &str = "workspace";
const SANDBOX_DEFINITION_BASE_NAME: &str = "sandbox";

/// Emitted when the `sandbox/` folder exists but contains neither a `sandbox.<ext>` module nor a
/// `workspace/` subdirectory.
pub const DISCOVER_SANDBOX_FOLDER_EMPTY: &str = "discover/sandbox-folder-empty";

/// Result of discovering the authored sandbox from a single agent root.
pub struct DiscoverSandboxSourceResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub sandbox: Option<SandboxSourceRef>,
    pub sandbox_workspace: Option<SandboxWorkspaceFolderSourceRef>,
}

/// Discovers the single authored sandbox.
pub fn discover_sandbox_source(
    cx: DiscoverContext<'_>,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
) -> DiscoverResult<DiscoverSandboxSourceResult> {
    let mut diagnostics = Vec::new();

    let Some(directory_entry) = root_entries
        .iter()
        .find(|entry| entry.name == SANDBOX_DIRECTORY_NAME)
    else {
        return Ok(discover_root_sandbox_module(
            cx,
            diagnostics,
            root_entries,
            root_path,
        ));
    };

    let directory_path = path::join2(root_path, SANDBOX_DIRECTORY_NAME);

    if !directory_entry.is_directory() {
        diagnostics.push(create_discover_error_diagnostic(
            DISCOVER_SANDBOX_DIRECTORY_INVALID,
            format!("Expected \"{directory_path}\" to be the sandbox folder."),
            directory_path,
        ));
        return Ok(DiscoverSandboxSourceResult {
            diagnostics,
            sandbox: None,
            sandbox_workspace: None,
        });
    }

    let folder_entries = read_sorted_directory_entries(cx.source, &directory_path)?;
    let sandbox_module_candidates = collect_folder_sandbox_module_candidates(cx, &folder_entries);
    let has_workspace = folder_entries
        .iter()
        .any(|entry| entry.name == SANDBOX_WORKSPACE_DIRECTORY_NAME && entry.is_directory());

    if sandbox_module_candidates.len() > 1 {
        diagnostics.push(create_discover_error_diagnostic(
            DISCOVER_MODULE_SLOT_COLLISION,
            format!(
                "Found multiple sandbox definition modules inside \"{}\": {}",
                normalize_logical_path(SANDBOX_DIRECTORY_NAME),
                format_quoted_file_list(&sandbox_module_candidates)
            ),
            directory_path,
        ));
        return Ok(DiscoverSandboxSourceResult {
            diagnostics,
            sandbox: None,
            sandbox_workspace: None,
        });
    }

    let module_file_name = sandbox_module_candidates.first();

    if module_file_name.is_none() && !has_workspace {
        diagnostics.push(create_discover_error_diagnostic(
            DISCOVER_SANDBOX_FOLDER_EMPTY,
            "Sandbox folder \"sandbox/\" contains neither a \"sandbox.<ext>\" definition nor a \"workspace/\" subdirectory. Add one or the other, or remove the folder.",
            directory_path,
        ));
        return Ok(DiscoverSandboxSourceResult {
            diagnostics,
            sandbox: None,
            sandbox_workspace: None,
        });
    }

    let sandbox = module_file_name
        .map(|name| create_module_source_ref(&path::join2(SANDBOX_DIRECTORY_NAME, name)));

    let sandbox_workspace = if has_workspace {
        let workspace_path = path::join2(&directory_path, SANDBOX_WORKSPACE_DIRECTORY_NAME);
        let workspace_logical_path = normalize_logical_path(&path::join2(
            SANDBOX_DIRECTORY_NAME,
            SANDBOX_WORKSPACE_DIRECTORY_NAME,
        ));
        let root_entries = collect_workspace_root_entries(cx.source, &workspace_path)?;
        Some(SandboxWorkspaceFolderSourceRef {
            logical_path: workspace_logical_path.clone(),
            root_entries,
            source_id: create_path_derived_source_id(&workspace_logical_path),
            source_path: workspace_path,
        })
    } else {
        None
    };

    Ok(DiscoverSandboxSourceResult {
        diagnostics,
        sandbox,
        sandbox_workspace,
    })
}

fn discover_root_sandbox_module(
    cx: DiscoverContext<'_>,
    mut diagnostics: Vec<DiscoverDiagnostic>,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
) -> DiscoverSandboxSourceResult {
    let candidates = collect_flat_slot_candidates(
        cx.grammar,
        root_entries,
        None,
        Some(SANDBOX_DEFINITION_BASE_NAME),
    );

    if candidates.module_file_names.len() > 1 {
        diagnostics.push(create_discover_error_diagnostic(
            DISCOVER_MODULE_SLOT_COLLISION,
            format!(
                "Found multiple top-level sandbox definition modules: {}",
                format_quoted_file_list(&candidates.module_file_names)
            ),
            root_path,
        ));
        return DiscoverSandboxSourceResult {
            diagnostics,
            sandbox: None,
            sandbox_workspace: None,
        };
    }

    DiscoverSandboxSourceResult {
        diagnostics,
        sandbox: candidates
            .module_file_names
            .first()
            .map(|name| create_module_source_ref(name)),
        sandbox_workspace: None,
    }
}

fn collect_folder_sandbox_module_candidates(
    cx: DiscoverContext<'_>,
    entries: &[ProjectSourceEntry],
) -> Vec<String> {
    let module_entries: Vec<ProjectSourceEntry> = entries
        .iter()
        .filter(|entry| entry.is_file())
        .cloned()
        .collect();
    let mut candidates = Vec::new();
    for candidate in collect_named_slot_candidates(cx.grammar, &module_entries, false, true) {
        if candidate.slot_name == SANDBOX_DEFINITION_BASE_NAME {
            candidates.extend(candidate.module_file_names);
        }
    }
    candidates
}

fn collect_workspace_root_entries(
    source: &dyn ProjectSource,
    workspace_path: &str,
) -> DiscoverResult<Vec<String>> {
    let entries = crate::named_source_directory::read_sorted_resource_directory_entries(
        source,
        workspace_path,
    )?;
    let mut rendered = Vec::new();
    for entry in entries {
        if entry.is_directory() {
            rendered.push(format!("{}/", entry.name));
        } else if entry.is_file() {
            rendered.push(entry.name);
        }
    }
    Ok(rendered)
}
