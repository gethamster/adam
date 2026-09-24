//! The recursive named-directory walker (`discover/named-source-directory.ts`).

use crate::collate::locale_compare;
use crate::context::DiscoverContext;
use crate::diagnostics::{DiscoverDiagnostic, create_discover_error_diagnostic};
use crate::error::DiscoverResult;
use crate::filesystem::{
    get_directory_entry_type, get_supported_module_base_name, is_typescript_declaration_file_name,
    normalize_logical_path,
};
use crate::grammar::{create_module_slot_collision_diagnostic, create_slot_collision_diagnostic};
use crate::manifest::{MarkdownOrModuleSourceRef, create_module_source_ref};
use crate::markdown::{MarkdownLowerer, discover_markdown_source};
use crate::path;
use crate::project_source::{DirectoryEntryType, ProjectSource, ProjectSourceEntry};

/// Reads one directory through `source` and returns its entries sorted by name.
pub fn read_sorted_directory_entries(
    source: &dyn ProjectSource,
    directory_path: &str,
) -> DiscoverResult<Vec<ProjectSourceEntry>> {
    let mut entries = source.read_directory(directory_path)?;
    entries.sort_by(|left, right| locale_compare(&left.name, &right.name));
    Ok(entries)
}

/// Validates one path segment; returns a diagnostic to drop the candidate.
pub type SegmentValidator<'a> = &'a dyn Fn(&str, &str) -> Option<DiscoverDiagnostic>;

/// Renders an unsupported-entry message from `(source_path, directory_name)`.
pub type UnsupportedMessage<'a> = &'a dyn Fn(&str, &str) -> String;

/// Shared input shape for [`discover_named_source_directory`].
pub struct DiscoverNamedSourceDirectoryInput<'a, T> {
    /// Top-level directory name relative to `root_path` (e.g. `"tools"`).
    pub directory_name: &'a str,
    /// Diagnostic code emitted when `directory_name` exists but is not a directory.
    pub invalid_directory_code: &'a str,
    /// Diagnostic message emitted when `directory_name` exists but is not a directory.
    pub invalid_directory_message: String,
    pub root_entries: &'a [ProjectSourceEntry],
    pub root_path: &'a str,
    /// Whether to descend into subdirectories.
    pub recursive: bool,
    /// Markdown leaves are lowered through this when set.
    pub markdown_lowerer: Option<MarkdownLowerer<'a, T>>,
    /// Validates each path segment encountered during the walk.
    pub validate_segment: Option<SegmentValidator<'a>>,
    /// Silently skips a leaf file by name before slot collection — no diagnostic, unlike
    /// `validate_segment`. Used by instrumentation discovery to ignore authored test files.
    pub skip_leaf_file_name: Option<&'a dyn Fn(&str) -> bool>,
    /// When set, emit this diagnostic for any leaf file that is neither a supported authored module
    /// nor (when allowed) a markdown file.
    pub unsupported_file_code: Option<&'a str>,
    pub unsupported_file_message: Option<UnsupportedMessage<'a>>,
    /// When set, emit this diagnostic for any directory entry that is neither a regular file nor a
    /// directory.
    pub unsupported_entry_code: Option<&'a str>,
    pub unsupported_entry_message: Option<UnsupportedMessage<'a>>,
}

impl<'a, T> DiscoverNamedSourceDirectoryInput<'a, T> {
    /// A module-only walker input with the common defaults.
    pub fn modules(
        directory_name: &'a str,
        invalid_directory_code: &'a str,
        invalid_directory_message: String,
        recursive: bool,
        root_entries: &'a [ProjectSourceEntry],
        root_path: &'a str,
    ) -> Self {
        Self {
            directory_name,
            invalid_directory_code,
            invalid_directory_message,
            root_entries,
            root_path,
            recursive,
            markdown_lowerer: None,
            validate_segment: None,
            skip_leaf_file_name: None,
            unsupported_file_code: None,
            unsupported_file_message: None,
            unsupported_entry_code: None,
            unsupported_entry_message: None,
        }
    }
}

/// Result of [`discover_named_source_directory`].
pub struct DiscoverNamedSourceDirectoryResult<T> {
    pub diagnostics: Vec<DiscoverDiagnostic>,
    pub sources: Vec<MarkdownOrModuleSourceRef<T>>,
}

/// Discovers one named directory of authored sources, supporting flat or recursive walks and
/// (optionally) markdown leaves alongside modules.
///
/// Returned `sources` preserve depth-first walk order: subdirectories are traversed before leaf
/// files at each level, and entries are alphabetically sorted within each level.
pub fn discover_named_source_directory<T>(
    cx: DiscoverContext<'_>,
    input: DiscoverNamedSourceDirectoryInput<'_, T>,
) -> DiscoverResult<DiscoverNamedSourceDirectoryResult<T>> {
    let directory_path = path::join2(input.root_path, input.directory_name);
    let Some(directory_entry) = input
        .root_entries
        .iter()
        .find(|entry| entry.name == input.directory_name)
    else {
        return Ok(DiscoverNamedSourceDirectoryResult {
            diagnostics: vec![],
            sources: vec![],
        });
    };

    if !directory_entry.is_directory() {
        return Ok(DiscoverNamedSourceDirectoryResult {
            diagnostics: vec![create_discover_error_diagnostic(
                input.invalid_directory_code,
                input.invalid_directory_message.clone(),
                directory_path,
            )],
            sources: vec![],
        });
    }

    let mut walk = Walk {
        cx,
        input: &input,
        diagnostics: Vec::new(),
        sources: Vec::new(),
        root_directory_path: directory_path,
    };
    walk.walk_named_source_directory("")?;

    Ok(DiscoverNamedSourceDirectoryResult {
        diagnostics: walk.diagnostics,
        sources: walk.sources,
    })
}

struct Walk<'a, 'i, T> {
    cx: DiscoverContext<'a>,
    input: &'a DiscoverNamedSourceDirectoryInput<'i, T>,
    diagnostics: Vec<DiscoverDiagnostic>,
    sources: Vec<MarkdownOrModuleSourceRef<T>>,
    root_directory_path: String,
}

impl<T> Walk<'_, '_, T> {
    fn allow_markdown(&self) -> bool {
        self.input.markdown_lowerer.is_some()
    }

    fn walk_named_source_directory(&mut self, subdirectory_relative: &str) -> DiscoverResult<()> {
        let absolute_directory = if subdirectory_relative.is_empty() {
            self.root_directory_path.clone()
        } else {
            path::join2(&self.root_directory_path, subdirectory_relative)
        };
        let directory_entries = read_sorted_directory_entries(self.cx.source, &absolute_directory)?;

        // Recurse into subdirectories first so deeply-nested files appear in a stable, depth-first
        // order. Skipped entirely when `recursive` is false.
        if self.input.recursive {
            self.walk_subdirectories(
                subdirectory_relative,
                &directory_entries,
                &absolute_directory,
            )?;
        }

        if self.input.unsupported_file_code.is_some() || self.input.unsupported_entry_code.is_some()
        {
            self.emit_unsupported_leaf_diagnostics(&directory_entries, &absolute_directory);
        }

        self.collect_leaf_sources(
            subdirectory_relative,
            &directory_entries,
            &absolute_directory,
        )
    }

    fn walk_subdirectories(
        &mut self,
        subdirectory_relative: &str,
        directory_entries: &[ProjectSourceEntry],
        absolute_directory: &str,
    ) -> DiscoverResult<()> {
        for entry in directory_entries {
            if !entry.is_directory() {
                continue;
            }
            let segment_path = path::join2(absolute_directory, &entry.name);
            if let Some(validate_segment) = self.input.validate_segment
                && let Some(segment_diagnostic) = validate_segment(&entry.name, &segment_path)
            {
                self.diagnostics.push(segment_diagnostic);
                continue;
            }
            let next = if subdirectory_relative.is_empty() {
                entry.name.clone()
            } else {
                path::join2(subdirectory_relative, &entry.name)
            };
            self.walk_named_source_directory(&next)?;
        }
        Ok(())
    }

    fn emit_unsupported_leaf_diagnostics(
        &mut self,
        directory_entries: &[ProjectSourceEntry],
        absolute_directory: &str,
    ) {
        let relative_directory = self.input.directory_name;
        for entry in directory_entries {
            let entry_type = get_directory_entry_type(entry);
            let entry_path = path::join2(absolute_directory, &entry.name);

            if entry_type == DirectoryEntryType::Directory {
                continue;
            }

            if entry_type == DirectoryEntryType::Other {
                if let Some(code) = self.input.unsupported_entry_code {
                    let message = match self.input.unsupported_entry_message {
                        Some(render) => render(&entry_path, relative_directory),
                        None => format!(
                            "Expected \"{entry_path}\" to be a regular file or directory within \"{relative_directory}/\"."
                        ),
                    };
                    self.diagnostics
                        .push(create_discover_error_diagnostic(code, message, entry_path));
                }
                continue;
            }

            let Some(code) = self.input.unsupported_file_code else {
                continue;
            };

            if is_typescript_declaration_file_name(self.cx.grammar, &entry.name) {
                continue;
            }

            let is_module = get_supported_module_base_name(self.cx.grammar, &entry.name).is_some();
            let is_markdown = self.allow_markdown() && entry.name.ends_with(".md");
            if is_module || is_markdown {
                continue;
            }

            let message = match self.input.unsupported_file_message {
                Some(render) => render(&entry_path, relative_directory),
                None => format!(
                    "Expected \"{entry_path}\" to be a supported authored source within \"{relative_directory}/\"."
                ),
            };
            self.diagnostics
                .push(create_discover_error_diagnostic(code, message, entry_path));
        }
    }

    fn collect_leaf_sources(
        &mut self,
        subdirectory_relative: &str,
        directory_entries: &[ProjectSourceEntry],
        absolute_directory: &str,
    ) -> DiscoverResult<()> {
        let relative_directory = self.input.directory_name;
        let filtered_entries: Vec<ProjectSourceEntry>;
        let directory_entries: &[ProjectSourceEntry] = match self.input.skip_leaf_file_name {
            Some(skip) => {
                filtered_entries = directory_entries
                    .iter()
                    .filter(|entry| !(entry.is_file() && skip(&entry.name)))
                    .cloned()
                    .collect();
                &filtered_entries
            }
            None => directory_entries,
        };
        for candidates in crate::slots::collect_named_slot_candidates(
            self.cx.grammar,
            directory_entries,
            self.allow_markdown(),
            true,
        ) {
            let slot_subpath = if subdirectory_relative.is_empty() {
                candidates.slot_name.clone()
            } else {
                path::join2(subdirectory_relative, &candidates.slot_name)
            };
            let slot_logical_path =
                normalize_logical_path(&path::join2(relative_directory, &slot_subpath));

            if let Some(validate_segment) = self.input.validate_segment {
                let probe_file_name = candidates
                    .markdown_file_name
                    .clone()
                    .or_else(|| candidates.module_file_names.first().cloned())
                    .unwrap_or_else(|| candidates.slot_name.clone());
                if let Some(segment_diagnostic) = validate_segment(
                    &candidates.slot_name,
                    &path::join2(absolute_directory, &probe_file_name),
                ) {
                    self.diagnostics.push(segment_diagnostic);
                    continue;
                }
            }

            if candidates.markdown_file_name.is_some() && !candidates.module_file_names.is_empty() {
                let mut file_names = vec![candidates.markdown_file_name.clone().expect("checked")];
                file_names.extend(candidates.module_file_names.iter().cloned());
                self.diagnostics.push(create_slot_collision_diagnostic(
                    absolute_directory,
                    &slot_logical_path,
                    &file_names,
                ));
                continue;
            }

            if candidates.module_file_names.len() > 1 {
                self.diagnostics
                    .push(create_module_slot_collision_diagnostic(
                        absolute_directory,
                        &slot_logical_path,
                        &candidates.module_file_names,
                    ));
                continue;
            }

            if let Some(markdown_file_name) = &candidates.markdown_file_name {
                let file_subpath = if subdirectory_relative.is_empty() {
                    markdown_file_name.clone()
                } else {
                    path::join2(subdirectory_relative, markdown_file_name)
                };
                let markdown_logical_path =
                    normalize_logical_path(&path::join2(relative_directory, &file_subpath));
                let Some(lower) = self.input.markdown_lowerer else {
                    // Defensive: should never happen because allowMarkdown gates lower.
                    continue;
                };
                let markdown_ref = discover_markdown_source(
                    self.cx,
                    &markdown_logical_path,
                    lower,
                    &path::join2(&self.root_directory_path, &file_subpath),
                )?;
                self.sources
                    .push(MarkdownOrModuleSourceRef::Markdown(markdown_ref));
                continue;
            }

            let Some(logical_file_name) = candidates.module_file_names.first() else {
                continue;
            };
            let file_subpath = if subdirectory_relative.is_empty() {
                logical_file_name.clone()
            } else {
                path::join2(subdirectory_relative, logical_file_name)
            };
            self.sources
                .push(MarkdownOrModuleSourceRef::Module(create_module_source_ref(
                    &normalize_logical_path(&path::join2(relative_directory, &file_subpath)),
                )));
        }
        Ok(())
    }
}
