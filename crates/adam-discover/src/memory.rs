//! Memory slot discovery (`discover/memory.ts`): flat `memory.<ext>` or `memory/<slot>.<ext>`.

use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::error::DiscoverResult;
use crate::filesystem::{matches_supported_module_base_name, strip_logical_path_extension};
use crate::grammar::{TOOL_SLUG_PATTERN, discover_flat_module_source};
use crate::manifest::MemorySourceRef;
use crate::named_source_directory::{
    DiscoverNamedSourceDirectoryInput, discover_named_source_directory,
};
use crate::path;
use crate::project_source::ProjectSourceEntry;

pub const DISCOVER_MEMORY_DIRECTORY_INVALID: &str = "discover/memory-directory-invalid";
pub const DISCOVER_MEMORY_SLOT_AMBIGUOUS: &str = "discover/memory-slot-ambiguous";
pub const DISCOVER_MEMORY_NAME_INVALID: &str = "discover/memory-name-invalid";

/// Result of [`discover_memory_sources`].
pub struct DiscoverMemorySourcesResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub memories: Vec<MemorySourceRef>,
}

/// Discovers authored memory slots at one agent root.
pub fn discover_memory_sources(
    cx: DiscoverContext<'_>,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
) -> DiscoverResult<DiscoverMemorySourcesResult> {
    let flat = discover_flat_module_source(cx.grammar, root_entries, root_path, "memory", None);
    let has_flat_module = root_entries.iter().any(|entry| {
        entry.is_file() && matches_supported_module_base_name(cx.grammar, &entry.name, "memory")
    });
    let has_directory = root_entries
        .iter()
        .any(|entry| entry.name == "memory" && entry.is_directory());
    let validate =
        |segment: &str, source_path: &str| create_memory_name_diagnostic(segment, source_path);
    let mut input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "memory",
        DISCOVER_MEMORY_DIRECTORY_INVALID,
        format!(
            "Expected \"{}\" to be a directory of authored memory slots.",
            path::join2(root_path, "memory")
        ),
        false,
        root_entries,
        root_path,
    );
    input.validate_segment = Some(&validate);
    let directory = discover_named_source_directory(cx, input)?;

    let mut diagnostics = flat.diagnostics;
    diagnostics.extend(directory.diagnostics);

    if has_flat_module && has_directory {
        diagnostics.push(create_discover_error_diagnostic(
            DISCOVER_MEMORY_SLOT_AMBIGUOUS,
            format!(
                "Memory must use either the flat \"memory{}\" form or the named \"memory/\" directory form, not both.",
                cx.grammar.primary_extension
            ),
            root_path,
        ));
        return Ok(DiscoverMemorySourcesResult {
            diagnostics,
            memories: vec![],
        });
    }
    if let Some(module) = flat.module {
        return Ok(DiscoverMemorySourcesResult {
            diagnostics,
            memories: vec![MemorySourceRef {
                module,
                slot: "memory".to_string(),
            }],
        });
    }
    Ok(DiscoverMemorySourcesResult {
        diagnostics,
        memories: directory
            .sources
            .into_iter()
            .filter_map(|source| source.as_module().cloned())
            .map(|module| {
                let slot = strip_logical_path_extension(&module.logical_path)["memory/".len()..]
                    .to_string();
                MemorySourceRef { module, slot }
            })
            .collect(),
    })
}

fn create_memory_name_diagnostic(segment: &str, source_path: &str) -> Option<DiscoverDiagnostic> {
    if TOOL_SLUG_PATTERN.is_match(segment) {
        return None;
    }
    Some(create_discover_error_diagnostic(
        DISCOVER_MEMORY_NAME_INVALID,
        format!(
            "Memory slot \"{segment}\" must start with an ASCII letter and contain only letters, digits, underscores, or dashes (64 characters maximum)."
        ),
        source_path,
    ))
}
