//! Connection discovery under `connections/` (`discover/connections.ts`).

use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::error::DiscoverResult;
use crate::filesystem::normalize_logical_path;
use crate::grammar::{
    DISCOVER_MODULE_SLOT_COLLISION, create_connection_name_diagnostic,
    create_module_slot_collision_diagnostic, format_quoted_file_list,
    read_sorted_directory_entries,
};
use crate::manifest::{ConnectionSourceRef, create_connection_source_ref};
use crate::path;
use crate::project_source::ProjectSourceEntry;
use crate::slots::collect_named_slot_candidates;

/// Emitted when the authored `connections/` root is not a directory.
pub const DISCOVER_CONNECTIONS_DIRECTORY_INVALID: &str = "discover/connections-directory-invalid";
/// Emitted when a connection exists in both file form and folder form.
pub const DISCOVER_CONNECTION_FILE_FOLDER_COLLISION: &str =
    "discover/connection-file-folder-collision";
/// Emitted when a folder-form connection contains no `connection.<ext>` definition module.
pub const DISCOVER_CONNECTION_FOLDER_EMPTY: &str = "discover/connection-folder-empty";

const CONNECTION_DEFINITION_BASE_NAME: &str = "connection";

/// Result of discovering authored connection sources from a single agent root.
pub struct DiscoverConnectionSourcesResult {
    pub connections: Vec<ConnectionSourceRef>,
    pub diagnostics: Vec<DiscoverDiagnostic>,
}

/// Discovers authored connections under `agent/connections/`.
pub fn discover_connection_sources(
    cx: DiscoverContext<'_>,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
) -> DiscoverResult<DiscoverConnectionSourcesResult> {
    let directory_name = "connections";
    let directory_path = path::join2(root_path, directory_name);
    let ext = cx.grammar.primary_extension;
    let Some(directory_entry) = root_entries
        .iter()
        .find(|entry| entry.name == directory_name)
    else {
        return Ok(DiscoverConnectionSourcesResult {
            connections: vec![],
            diagnostics: vec![],
        });
    };

    if !directory_entry.is_directory() {
        return Ok(DiscoverConnectionSourcesResult {
            connections: vec![],
            diagnostics: vec![create_discover_error_diagnostic(
                DISCOVER_CONNECTIONS_DIRECTORY_INVALID,
                format!("Expected \"{directory_path}\" to be a directory of authored connections."),
                directory_path,
            )],
        });
    }

    let directory_entries = read_sorted_directory_entries(cx.source, &directory_path)?;
    let mut connections: Vec<ConnectionSourceRef> = Vec::new();
    let mut diagnostics = Vec::new();

    let mut file_form_names: Vec<String> = Vec::new();
    for candidates in collect_named_slot_candidates(cx.grammar, &directory_entries, false, true) {
        let slot_logical_path =
            normalize_logical_path(&path::join2(directory_name, &candidates.slot_name));

        if candidates.module_file_names.len() > 1 {
            file_form_names.push(candidates.slot_name.clone());
            diagnostics.push(create_module_slot_collision_diagnostic(
                &directory_path,
                &slot_logical_path,
                &candidates.module_file_names,
            ));
            continue;
        }

        let Some(module_file_name) = candidates.module_file_names.first() else {
            continue;
        };

        file_form_names.push(candidates.slot_name.clone());

        if let Some(slot_diagnostic) = create_connection_name_diagnostic(
            &candidates.slot_name,
            &path::join2(&directory_path, module_file_name),
        ) {
            diagnostics.push(slot_diagnostic);
            continue;
        }

        connections.push(create_connection_source_ref(
            &candidates.slot_name,
            &path::join2(directory_name, module_file_name),
        ));
    }

    for entry in &directory_entries {
        if !entry.is_directory() {
            continue;
        }

        let connection_name = &entry.name;
        let folder_path = path::join2(&directory_path, connection_name);

        if file_form_names.contains(connection_name) {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_CONNECTION_FILE_FOLDER_COLLISION,
                format!(
                    "Connection \"{connection_name}\" is defined twice. Found both file-form \"connections/{connection_name}{ext}\" and folder-form \"connections/{connection_name}/\". Use one form, not both."
                ),
                folder_path,
            ));
            connections.retain(|connection| connection.connection_name != *connection_name);
            continue;
        }

        if let Some(slot_diagnostic) =
            create_connection_name_diagnostic(connection_name, &folder_path)
        {
            diagnostics.push(slot_diagnostic);
            continue;
        }

        let folder_entries = read_sorted_directory_entries(cx.source, &folder_path)?;
        let module_candidates = collect_folder_connection_module_candidates(cx, &folder_entries);

        if module_candidates.len() > 1 {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_MODULE_SLOT_COLLISION,
                format!(
                    "Found multiple connection definition modules inside \"{}\": {}",
                    normalize_logical_path(&path::join2(directory_name, connection_name)),
                    format_quoted_file_list(&module_candidates)
                ),
                folder_path,
            ));
            continue;
        }

        let Some(module_file_name) = module_candidates.first() else {
            diagnostics.push(create_discover_error_diagnostic(
                DISCOVER_CONNECTION_FOLDER_EMPTY,
                format!(
                    "Connection folder \"connections/{connection_name}/\" contains no \"connection{ext}\" definition. Add \"connections/{connection_name}/connection{ext}\" or use the file form \"connections/{connection_name}{ext}\"."
                ),
                folder_path,
            ));
            continue;
        };

        connections.push(create_connection_source_ref(
            connection_name,
            &path::join(&[directory_name, connection_name, module_file_name]),
        ));
    }

    Ok(DiscoverConnectionSourcesResult {
        connections,
        diagnostics,
    })
}

fn collect_folder_connection_module_candidates(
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
        if candidate.slot_name == CONNECTION_DEFINITION_BASE_NAME {
            candidates.extend(candidate.module_file_names);
        }
    }
    candidates
}
