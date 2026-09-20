//! Helper module discovery under `lib/` (`discover/lib.ts`).

use adam_definitions::source_ref::ModuleSourceRef;

use crate::context::DiscoverContext;
use crate::diagnostics::DiscoverDiagnostic;
use crate::error::DiscoverResult;
use crate::named_source_directory::{
    DiscoverNamedSourceDirectoryInput, discover_named_source_directory,
};
use crate::project_source::ProjectSourceEntry;

/// Emitted when the authored `lib/` root exists but is not a directory.
pub const DISCOVER_LIB_DIRECTORY_INVALID: &str = "discover/lib-directory-invalid";
/// Emitted when discovery finds an unsupported entry under the authored `lib/` tree.
pub const DISCOVER_LIB_ENTRY_UNSUPPORTED: &str = "discover/lib-entry-unsupported";

/// Result of recursively discovering authored helper modules under `lib/`.
pub struct DiscoverLibSourcesResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub lib: Vec<ModuleSourceRef>,
}

/// Discovers module-only helper sources under `lib/` without executing authored modules.
pub fn discover_lib_sources(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    root_entries: &[ProjectSourceEntry],
) -> DiscoverResult<DiscoverLibSourcesResult> {
    let unsupported = |source_path: &str, _directory: &str| {
        format!("Expected \"{source_path}\" to be a supported authored module within \"lib/\".")
    };
    let mut input = DiscoverNamedSourceDirectoryInput::<()>::modules(
        "lib",
        DISCOVER_LIB_DIRECTORY_INVALID,
        format!("Expected \"{agent_root}/lib\" to be a directory of authored helper modules."),
        true,
        root_entries,
        agent_root,
    );
    input.unsupported_entry_code = Some(DISCOVER_LIB_ENTRY_UNSUPPORTED);
    input.unsupported_entry_message = Some(&unsupported);
    input.unsupported_file_code = Some(DISCOVER_LIB_ENTRY_UNSUPPORTED);
    input.unsupported_file_message = Some(&unsupported);
    let result = discover_named_source_directory(cx, input)?;
    Ok(DiscoverLibSourcesResult {
        diagnostics: result.diagnostics,
        lib: result
            .sources
            .into_iter()
            .filter_map(|source| source.as_module().cloned())
            .collect(),
    })
}
