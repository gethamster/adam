//! Schedule discovery under `schedules/` (`discover/schedules.ts`).

use adam_definitions::schedule::MarkdownScheduleDefinition;

use crate::context::DiscoverContext;
use crate::diagnostics::DiscoverDiagnostic;
use crate::error::DiscoverResult;
use crate::lowering::lower_schedule_markdown;
use crate::manifest::ScheduleSourceRef;
use crate::named_source_directory::{
    DiscoverNamedSourceDirectoryInput, discover_named_source_directory,
};
use crate::path;
use crate::project_source::ProjectSourceEntry;

/// Emitted when the authored `schedules/` root exists but is not a directory.
pub const DISCOVER_SCHEDULES_DIRECTORY_INVALID: &str = "discover/schedules-directory-invalid";
/// Emitted when discovery finds a file under `schedules/` that is neither an authored module nor a
/// markdown schedule.
pub const DISCOVER_SCHEDULE_FILE_UNSUPPORTED: &str = "discover/schedule-file-unsupported";

/// Result of discovering authored schedules under `schedules/`.
pub struct DiscoverScheduleSourcesResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub schedules: Vec<ScheduleSourceRef>,
}

/// Discovers authored schedule sources under `schedules/`: `<name>.<ext>` modules or `<name>.md`
/// files with frontmatter declaring `cron`. Nesting is supported; the schedule name is the
/// relative path minus the extension.
pub fn discover_schedule_sources(
    cx: DiscoverContext<'_>,
    agent_root: &str,
    root_entries: &[ProjectSourceEntry],
) -> DiscoverResult<DiscoverScheduleSourcesResult> {
    let schedules_root = path::join2(agent_root, "schedules");
    let lower = |markdown: &str, _name: &str| lower_schedule_markdown(markdown);
    let language = cx.grammar.language_name;
    let unsupported_file_message = move |source_path: &str, _directory: &str| {
        format!(
            "Expected \"{source_path}\" to be a {language} or markdown schedule file within \"schedules/\"."
        )
    };
    let result = discover_named_source_directory::<MarkdownScheduleDefinition>(
        cx,
        DiscoverNamedSourceDirectoryInput {
            directory_name: "schedules",
            invalid_directory_code: DISCOVER_SCHEDULES_DIRECTORY_INVALID,
            invalid_directory_message: format!(
                "Expected \"{schedules_root}\" to be a directory of authored schedules."
            ),
            root_entries,
            root_path: agent_root,
            recursive: true,
            markdown_lowerer: Some(&lower),
            validate_segment: None,
            skip_leaf_file_name: None,
            unsupported_file_code: Some(DISCOVER_SCHEDULE_FILE_UNSUPPORTED),
            unsupported_file_message: Some(&unsupported_file_message),
            unsupported_entry_code: None,
            unsupported_entry_message: None,
        },
    )?;
    Ok(DiscoverScheduleSourcesResult {
        diagnostics: result.diagnostics,
        schedules: result.sources,
    })
}
