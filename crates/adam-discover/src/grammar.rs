//! Shared discovery grammar: diagnostic codes, slug patterns, the instructions/flat-slot resolvers
//! and collision diagnostics (`discover/grammar.ts`).

use std::sync::LazyLock;

use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::source_ref::ModuleSourceRef;
use regex::Regex;

use crate::context::DiscoverContext;
use crate::diagnostics::{
    DiscoverDiagnostic, create_discover_error_diagnostic, create_discover_warning_diagnostic,
};
use crate::error::DiscoverResult;
use crate::filesystem::get_directory_entry_type;
use crate::lowering::lower_instructions_markdown;
use crate::manifest::{InstructionsSourceRef, MarkdownOrModuleSourceRef, create_module_source_ref};
use crate::markdown::discover_markdown_source;
use crate::module_grammar::ModuleGrammar;
use crate::named_source_directory::{
    DiscoverNamedSourceDirectoryInput, discover_named_source_directory,
};
use crate::path;
use crate::project_source::{DirectoryEntryType, ProjectSourceEntry};
use crate::slots::collect_flat_slot_candidates;

pub use crate::named_source_directory::read_sorted_directory_entries;

/// Shared diagnostic emitted when a slot has multiple authored module sources.
pub const DISCOVER_MODULE_SLOT_COLLISION: &str = "discover/module-slot-collision";
/// Shared diagnostic emitted when the required instructions prompt source is missing.
pub const DISCOVER_REQUIRED_INSTRUCTIONS_MISSING: &str = "discover/required-instructions-missing";
/// Emitted when discovery falls back to the deprecated `system.{md,ts,...}` slot.
pub const DISCOVER_DEPRECATED_SYSTEM_SLOT: &str = "discover/deprecated-system-slot";
/// Shared diagnostic emitted when a slot has both markdown and module sources.
pub const DISCOVER_SLOT_COLLISION: &str = "discover/slot-collision";
pub const DISCOVER_TOOLS_DIRECTORY_INVALID: &str = "discover/tools-directory-invalid";
pub const DISCOVER_HOOKS_DIRECTORY_INVALID: &str = "discover/hooks-directory-invalid";
pub const DISCOVER_INSTRUMENTATION_DIRECTORY_INVALID: &str =
    "discover/instrumentation-directory-invalid";
pub const DISCOVER_CHANNELS_DIRECTORY_INVALID: &str = "discover/channels-directory-invalid";
pub const DISCOVER_EXTENSIONS_DIRECTORY_INVALID: &str = "discover/extensions-directory-invalid";
pub const DISCOVER_TOOL_NAME_INVALID: &str = "discover/tool-name-invalid";
pub const DISCOVER_CONNECTION_NAME_INVALID: &str = "discover/connection-name-invalid";
pub const DISCOVER_SANDBOX_DIRECTORY_INVALID: &str = "discover/sandbox-directory-invalid";
pub const DISCOVER_INSTRUCTIONS_DIRECTORY_INVALID: &str = "discover/instructions-directory-invalid";
pub const DISCOVER_CHANNEL_NAME_INVALID: &str = "discover/channel-name-invalid";
pub const DISCOVER_HOOK_NAME_INVALID: &str = "discover/hook-name-invalid";
pub const DISCOVER_INSTRUMENTATION_NAME_INVALID: &str = "discover/instrumentation-name-invalid";
/// Emitted for a root-level `instrumentation.<ext>` file, the layout eve removed in favor of the
/// `instrumentation/` directory (`internal/instrumentation-layout.ts`'s
/// `findRemovedInstrumentationFile`).
pub const DISCOVER_INSTRUMENTATION_REMOVED_SINGLE_FILE: &str =
    "discover/instrumentation-removed-single-file";
pub const DISCOVER_EXTENSION_NAME_INVALID: &str = "discover/extension-name-invalid";
/// Shared diagnostic emitted when discovery ignores one unsupported directory.
pub const DISCOVER_UNSUPPORTED_DIRECTORY: &str = "discover/unsupported-directory";

/// Tool filename charset: ASCII letter first, then letters, digits, underscores and dashes, up to
/// 64 characters. The model-facing tool name is the filename slug verbatim.
pub static TOOL_SLUG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$").expect("valid regex"));
/// Connection filename charset: lowercase kebab-case.
pub static CONNECTION_SLUG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9-]{0,63}$").expect("valid regex"));
/// Channel filename / directory segment charset.
pub static CHANNEL_SLUG_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(\.?[a-z][a-z0-9-]{0,63}|\[[a-zA-Z][a-zA-Z0-9_]{0,63}\])$").expect("valid regex")
});
/// Hook filename / directory segment charset.
pub static HOOK_SLUG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$").expect("valid regex"));
/// Instrumentation provider filename charset (`internal/instrumentation-layout.ts`'s
/// `instrumentation/<slot>.<ext>`, one provider per file, flat directory only).
pub static INSTRUMENTATION_SLUG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$").expect("valid regex"));
/// Extension mount filename charset.
pub static EXTENSION_SLUG_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$").expect("valid regex"));

/// Result of [`discover_instructions_source`].
pub struct DiscoverInstructionsResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub instructions: Vec<InstructionsSourceRef>,
}

/// Discovers instructions sources from a root directory.
///
/// Supports three forms: the `instructions/` directory, the flat `instructions.md|<ext>` file, and
/// the legacy `system.md|<ext>` file with a deprecation warning. A flat file and a directory can
/// coexist; the flat file appears first.
pub fn discover_instructions_source(
    cx: DiscoverContext<'_>,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
    required: bool,
) -> DiscoverResult<DiscoverInstructionsResult> {
    let has_directory = root_entries
        .iter()
        .any(|entry| entry.name == "instructions" && entry.is_directory());

    // Check for flat-file candidates alongside the directory.
    let flat_result = discover_slot_source(
        cx,
        "instructions.md",
        "instructions",
        root_entries,
        root_path,
        "instructions",
    )?;

    if has_directory {
        let lower = |markdown: &str, _name: &str| lower_instructions_markdown(markdown);
        let dir_result = discover_named_source_directory::<InstructionsDefinition>(
            cx,
            DiscoverNamedSourceDirectoryInput {
                directory_name: "instructions",
                invalid_directory_code: DISCOVER_INSTRUCTIONS_DIRECTORY_INVALID,
                invalid_directory_message: format!(
                    "Expected \"{}\" to be a directory of authored instructions.",
                    path::join2(root_path, "instructions")
                ),
                root_entries,
                root_path,
                recursive: false,
                markdown_lowerer: Some(&lower),
                validate_segment: None,
                skip_leaf_file_name: None,
                unsupported_file_code: None,
                unsupported_file_message: None,
                unsupported_entry_code: None,
                unsupported_entry_message: None,
            },
        )?;
        let mut instructions = dir_result.sources;
        if let Some(source) = flat_result.source {
            instructions.insert(0, source);
        }
        let mut diagnostics = flat_result.diagnostics;
        diagnostics.extend(dir_result.diagnostics);
        return Ok(DiscoverInstructionsResult {
            diagnostics,
            instructions,
        });
    }

    // Flat file path.
    if !flat_result.diagnostics.is_empty() || flat_result.source.is_some() {
        return Ok(DiscoverInstructionsResult {
            diagnostics: flat_result.diagnostics,
            instructions: flat_result.source.into_iter().collect(),
        });
    }

    // Legacy system.{md,ts,...} fallback.
    let legacy_result =
        discover_slot_source(cx, "system.md", "system", root_entries, root_path, "system")?;

    if let Some(source) = legacy_result.source {
        let file_name = if source.is_markdown() {
            "system.md".to_string()
        } else {
            source.logical_path().to_string()
        };
        let renamed = match file_name.strip_prefix("system") {
            Some(rest) => format!("instructions{rest}"),
            None => file_name.clone(),
        };
        let mut diagnostics = vec![create_discover_warning_diagnostic(
            DISCOVER_DEPRECATED_SYSTEM_SLOT,
            format!(
                "The \"{file_name}\" slot is deprecated. Rename it to \"{renamed}\" — the runtime still loads the legacy slot for now, but support will be removed in a future release."
            ),
            path::join2(root_path, &file_name),
        )];
        diagnostics.extend(legacy_result.diagnostics);
        return Ok(DiscoverInstructionsResult {
            diagnostics,
            instructions: vec![source],
        });
    }

    if !legacy_result.diagnostics.is_empty() {
        return Ok(DiscoverInstructionsResult {
            diagnostics: legacy_result.diagnostics,
            instructions: vec![],
        });
    }

    if !required {
        return Ok(DiscoverInstructionsResult {
            diagnostics: vec![],
            instructions: vec![],
        });
    }

    Ok(DiscoverInstructionsResult {
        diagnostics: vec![create_discover_error_diagnostic(
            DISCOVER_REQUIRED_INSTRUCTIONS_MISSING,
            required_instructions_missing_message(cx.grammar),
            root_path,
        )],
        instructions: vec![],
    })
}

fn required_instructions_missing_message(grammar: &ModuleGrammar) -> String {
    let mut items = vec!["\"instructions.md\"".to_string()];
    items.extend(grammar.quoted_module_file_names("instructions"));
    format!(
        "Expected authored instructions at {}, or \"instructions/\" directory.",
        items.join(", ")
    )
}

struct SlotSourceResult {
    diagnostics: Vec<DiscoverDiagnostic>,
    source: Option<InstructionsSourceRef>,
}

fn discover_slot_source(
    cx: DiscoverContext<'_>,
    markdown_file_name: &str,
    module_base_name: &str,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
    slot_label: &str,
) -> DiscoverResult<SlotSourceResult> {
    let candidates = collect_flat_slot_candidates(
        cx.grammar,
        root_entries,
        Some(markdown_file_name),
        Some(module_base_name),
    );

    if candidates.markdown_file_name.is_some() && !candidates.module_file_names.is_empty() {
        let mut file_names = vec![candidates.markdown_file_name.clone().expect("checked")];
        file_names.extend(candidates.module_file_names.iter().cloned());
        return Ok(SlotSourceResult {
            diagnostics: vec![create_slot_collision_diagnostic(
                root_path,
                slot_label,
                &file_names,
            )],
            source: None,
        });
    }

    if candidates.module_file_names.len() > 1 {
        return Ok(SlotSourceResult {
            diagnostics: vec![create_module_slot_collision_diagnostic(
                root_path,
                slot_label,
                &candidates.module_file_names,
            )],
            source: None,
        });
    }

    if let Some(found_markdown_file_name) = &candidates.markdown_file_name {
        let lower = |markdown: &str, _name: &str| lower_instructions_markdown(markdown);
        let markdown = discover_markdown_source(
            cx,
            markdown_file_name,
            &lower,
            &path::join2(root_path, found_markdown_file_name),
        )?;
        return Ok(SlotSourceResult {
            diagnostics: vec![],
            source: Some(MarkdownOrModuleSourceRef::Markdown(markdown)),
        });
    }

    if let Some(logical_path) = candidates.module_file_names.first() {
        return Ok(SlotSourceResult {
            diagnostics: vec![],
            source: Some(MarkdownOrModuleSourceRef::Module(create_module_source_ref(
                logical_path,
            ))),
        });
    }

    Ok(SlotSourceResult {
        diagnostics: vec![],
        source: None,
    })
}

/// A diagnostic to emit when a flat module slot is missing.
#[derive(Clone, Debug)]
pub struct MissingDiagnostic {
    pub code: String,
    pub message: String,
}

/// Result of [`discover_flat_module_source`].
pub struct DiscoverFlatModuleResult {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub module: Option<ModuleSourceRef>,
}

/// Discovers one flat module slot such as `agent.ts` or `subagent.cjs`.
pub fn discover_flat_module_source(
    grammar: &ModuleGrammar,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
    slot_name: &str,
    missing_diagnostic: Option<MissingDiagnostic>,
) -> DiscoverFlatModuleResult {
    let candidates = collect_flat_slot_candidates(grammar, root_entries, None, Some(slot_name));

    if candidates.module_file_names.len() > 1 {
        return DiscoverFlatModuleResult {
            diagnostics: vec![create_module_slot_collision_diagnostic(
                root_path,
                slot_name,
                &candidates.module_file_names,
            )],
            module: None,
        };
    }

    if let Some(logical_path) = candidates.module_file_names.first() {
        return DiscoverFlatModuleResult {
            diagnostics: vec![],
            module: Some(create_module_source_ref(logical_path)),
        };
    }

    match missing_diagnostic {
        None => DiscoverFlatModuleResult {
            diagnostics: vec![],
            module: None,
        },
        Some(missing) => DiscoverFlatModuleResult {
            diagnostics: vec![create_discover_error_diagnostic(
                &missing.code,
                missing.message,
                root_path,
            )],
            module: None,
        },
    }
}

/// Returns a diagnostic when a tool slot name violates [`TOOL_SLUG_PATTERN`].
pub fn create_tool_name_diagnostic(
    slot_name: &str,
    source_path: &str,
) -> Option<DiscoverDiagnostic> {
    if TOOL_SLUG_PATTERN.is_match(slot_name) {
        return None;
    }
    Some(create_discover_error_diagnostic(
        DISCOVER_TOOL_NAME_INVALID,
        format!(
            "Tool filename \"{slot_name}\" is not a legal tool name. Expected ASCII letters, digits, underscores, and dashes only, starting with a letter, up to 64 characters."
        ),
        source_path,
    ))
}

/// Returns a diagnostic when a connection slot name violates [`CONNECTION_SLUG_PATTERN`].
pub fn create_connection_name_diagnostic(
    slot_name: &str,
    source_path: &str,
) -> Option<DiscoverDiagnostic> {
    if CONNECTION_SLUG_PATTERN.is_match(slot_name) {
        return None;
    }
    Some(create_discover_error_diagnostic(
        DISCOVER_CONNECTION_NAME_INVALID,
        format!(
            "Connection filename \"{slot_name}\" is not a legal connection name. Expected lowercase ASCII letters, digits, and dashes only, starting with a letter, up to 64 characters."
        ),
        source_path,
    ))
}

/// Returns a diagnostic when a channel filesystem segment violates [`CHANNEL_SLUG_PATTERN`].
pub fn create_channel_name_diagnostic(
    segment: &str,
    source_path: &str,
) -> Option<DiscoverDiagnostic> {
    if CHANNEL_SLUG_PATTERN.is_match(segment) {
        return None;
    }
    Some(create_discover_error_diagnostic(
        DISCOVER_CHANNEL_NAME_INVALID,
        format!(
            "Channel path segment \"{segment}\" is not a legal channel name. Expected lowercase kebab-case (`my-channel`), optionally with a leading dot (`.well-known`), or a path parameter form (`[sessionId]`)."
        ),
        source_path,
    ))
}

/// Returns a diagnostic when a hook filesystem segment violates [`HOOK_SLUG_PATTERN`].
pub fn create_hook_name_diagnostic(segment: &str, source_path: &str) -> Option<DiscoverDiagnostic> {
    if HOOK_SLUG_PATTERN.is_match(segment) {
        return None;
    }
    Some(create_discover_error_diagnostic(
        DISCOVER_HOOK_NAME_INVALID,
        format!(
            "Hook path segment \"{segment}\" is not a legal hook name. Expected ASCII letters, digits, underscores, and dashes only, starting with a letter, up to 64 characters."
        ),
        source_path,
    ))
}

/// Returns a diagnostic when an instrumentation provider filename violates
/// [`INSTRUMENTATION_SLUG_PATTERN`].
pub fn create_instrumentation_name_diagnostic(
    segment: &str,
    source_path: &str,
) -> Option<DiscoverDiagnostic> {
    if INSTRUMENTATION_SLUG_PATTERN.is_match(segment) {
        return None;
    }
    Some(create_discover_error_diagnostic(
        DISCOVER_INSTRUMENTATION_NAME_INVALID,
        format!(
            "Instrumentation path segment \"{segment}\" is not a legal instrumentation provider name. Expected ASCII letters, digits, underscores, and dashes only, starting with a letter, up to 64 characters."
        ),
        source_path,
    ))
}

/// Creates the diagnostic for a root-level `instrumentation.<ext>` file: the single-file layout
/// eve removed in favor of one file per provider under `instrumentation/`
/// (`internal/instrumentation-layout.ts`'s `findRemovedInstrumentationFile`).
pub fn create_instrumentation_removed_single_file_diagnostic(
    source_path: &str,
) -> DiscoverDiagnostic {
    create_discover_error_diagnostic(
        DISCOVER_INSTRUMENTATION_REMOVED_SINGLE_FILE,
        format!(
            "Found removed instrumentation file \"{source_path}\". Move it into the \"instrumentation/\" directory as one file per provider."
        ),
        source_path,
    )
}

/// Returns a diagnostic when an extension mount filename violates [`EXTENSION_SLUG_PATTERN`].
pub fn create_extension_name_diagnostic(
    slot_name: &str,
    source_path: &str,
) -> Option<DiscoverDiagnostic> {
    if EXTENSION_SLUG_PATTERN.is_match(slot_name) {
        return None;
    }
    Some(create_discover_error_diagnostic(
        DISCOVER_EXTENSION_NAME_INVALID,
        format!(
            "Extension mount filename \"{slot_name}\" is not a legal extension namespace. Expected ASCII letters, digits, underscores, and dashes only, starting with a letter, up to 64 characters."
        ),
        source_path,
    ))
}

/// Emits shared diagnostics for unsupported root-level directories.
pub fn create_unsupported_root_directory_diagnostics(
    is_known: &dyn Fn(&str, DirectoryEntryType) -> bool,
    create_unsupported_directory_message: &dyn Fn(&str) -> String,
    root_entries: &[ProjectSourceEntry],
    root_path: &str,
) -> Vec<DiscoverDiagnostic> {
    root_entries
        .iter()
        .filter(|entry| entry.is_directory())
        .filter(|entry| !is_known(&entry.name, get_directory_entry_type(entry)))
        .map(|entry| {
            create_discover_warning_diagnostic(
                DISCOVER_UNSUPPORTED_DIRECTORY,
                create_unsupported_directory_message(&entry.name),
                path::join2(root_path, &entry.name),
            )
        })
        .collect()
}

/// Creates one slot-collision diagnostic with shared wording.
pub fn create_slot_collision_diagnostic(
    directory_path: &str,
    slot_logical_path: &str,
    file_names: &[String],
) -> DiscoverDiagnostic {
    create_discover_error_diagnostic(
        DISCOVER_SLOT_COLLISION,
        format!(
            "Found conflicting authored sources for \"{slot_logical_path}\": {}.",
            format_quoted_file_list(file_names)
        ),
        directory_path,
    )
}

/// Creates one module-slot collision diagnostic with shared wording.
pub fn create_module_slot_collision_diagnostic(
    directory_path: &str,
    slot_logical_path: &str,
    file_names: &[String],
) -> DiscoverDiagnostic {
    create_discover_error_diagnostic(
        DISCOVER_MODULE_SLOT_COLLISION,
        format!(
            "Found multiple authored module sources for \"{slot_logical_path}\": {}.",
            format_quoted_file_list(file_names)
        ),
        directory_path,
    )
}

pub(crate) fn format_quoted_file_list(file_names: &[String]) -> String {
    file_names
        .iter()
        .map(|file_name| format!("\"{file_name}\""))
        .collect::<Vec<_>>()
        .join(", ")
}
