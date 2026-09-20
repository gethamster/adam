//! Abstraction over the filesystem root discovery reads from (`discover/project-source.ts`).
//!
//! Every read performed by discovery goes through a [`ProjectSource`]. Production callers use
//! [`DiskProjectSource`]; tests use [`MemoryProjectSource`] to run discovery against an in-memory
//! tree without touching disk.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::error::{DiscoverError, DiscoverResult};

/// Minimum directory-entry shape returned by a [`ProjectSource`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectSourceEntry {
    pub name: String,
    pub kind: DirectoryEntryType,
}

impl ProjectSourceEntry {
    pub fn file(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: DirectoryEntryType::File,
        }
    }

    pub fn directory(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: DirectoryEntryType::Directory,
        }
    }

    pub fn other(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: DirectoryEntryType::Other,
        }
    }

    pub fn is_directory(&self) -> bool {
        self.kind == DirectoryEntryType::Directory
    }

    pub fn is_file(&self) -> bool {
        self.kind == DirectoryEntryType::File
    }
}

/// Filesystem entry type used by discovery classifiers (`DirectoryEntryType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DirectoryEntryType {
    Directory,
    File,
    Other,
}

/// Result of a filesystem-style stat against a [`ProjectSource`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProjectSourceEntryKind {
    Directory,
    File,
    Missing,
    Other,
}

/// Diagnostic label for a source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProjectSourceKind {
    Disk,
    Memory,
}

/// Abstraction over the filesystem root discovery reads from.
pub trait ProjectSource {
    /// Diagnostic label for this source. Used only for logs and error messages.
    fn kind(&self) -> ProjectSourceKind;
    /// Returns the entries of `directory_path` without any intrinsic ordering. Fails when the path
    /// does not resolve to a directory.
    fn read_directory(&self, directory_path: &str) -> DiscoverResult<Vec<ProjectSourceEntry>>;
    /// Returns the UTF-8 text content of `file_path`. Fails when the path is missing or is not a
    /// regular file.
    fn read_text_file(&self, file_path: &str) -> DiscoverResult<String>;
    /// Returns the kind of `target_path` without failing for missing paths.
    fn stat(&self, target_path: &str) -> ProjectSourceEntryKind;
}

/// A [`ProjectSource`] backed by the real filesystem.
#[derive(Clone, Copy, Debug, Default)]
pub struct DiskProjectSource;

impl ProjectSource for DiskProjectSource {
    fn kind(&self) -> ProjectSourceKind {
        ProjectSourceKind::Disk
    }

    fn read_directory(&self, directory_path: &str) -> DiscoverResult<Vec<ProjectSourceEntry>> {
        let entries = fs::read_dir(Path::new(directory_path)).map_err(|error| {
            DiscoverError::Source(format!("ENOENT: {error}, scandir '{directory_path}'"))
        })?;
        let mut result = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| DiscoverError::Source(error.to_string()))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            // Node's `withFileTypes` reports the link itself, not its target.
            let file_type = entry
                .file_type()
                .map_err(|error| DiscoverError::Source(error.to_string()))?;
            let kind = if file_type.is_dir() {
                DirectoryEntryType::Directory
            } else if file_type.is_file() {
                DirectoryEntryType::File
            } else {
                DirectoryEntryType::Other
            };
            result.push(ProjectSourceEntry { name, kind });
        }
        Ok(result)
    }

    fn read_text_file(&self, file_path: &str) -> DiscoverResult<String> {
        fs::read_to_string(Path::new(file_path))
            .map_err(|error| DiscoverError::Source(format!("{error}, open '{file_path}'")))
    }

    fn stat(&self, target_path: &str) -> ProjectSourceEntryKind {
        match fs::metadata(Path::new(target_path)) {
            Ok(metadata) if metadata.is_dir() => ProjectSourceEntryKind::Directory,
            Ok(metadata) if metadata.is_file() => ProjectSourceEntryKind::File,
            Ok(_) => ProjectSourceEntryKind::Other,
            Err(_) => ProjectSourceEntryKind::Missing,
        }
    }
}

/// Declarative descriptor of an in-memory directory tree consumed by [`MemoryProjectSource::new`].
#[derive(Clone, Debug, Default)]
pub struct MemoryProjectSourceInput {
    /// Optional root hint used only for diagnostics.
    pub root_dir: Option<String>,
    /// Map of absolute paths to file content.
    pub files: Vec<(String, String)>,
    /// Absolute paths that should exist as directories even though no files live underneath them.
    pub directories: Vec<String>,
}

/// A [`ProjectSource`] backed by an in-memory file tree.
///
/// Directories are inferred from the set of file paths: every parent of every file is treated as a
/// directory, and directory listings return the immediate children in registration order.
#[derive(Clone, Debug)]
pub struct MemoryProjectSource {
    root_dir: Option<String>,
    files_by_normalized_path: BTreeMap<String, String>,
    directories_by_normalized_path: BTreeMap<String, Vec<(String, DirectoryEntryType)>>,
}

impl MemoryProjectSource {
    /// Builds the source; panics (like eve's `TypeError`) when a path is registered as both a file
    /// and a directory or a root path is registered as a file.
    pub fn new(input: MemoryProjectSourceInput) -> Self {
        let mut source = Self {
            root_dir: input.root_dir,
            files_by_normalized_path: BTreeMap::new(),
            directories_by_normalized_path: BTreeMap::new(),
        };

        for (raw_path, content) in &input.files {
            let normalized_path = normalize_to_posix(raw_path);
            source
                .files_by_normalized_path
                .insert(normalized_path.clone(), content.clone());
            let segments = split_posix_path(&normalized_path);
            let Some((file_name, parents)) = segments.split_last() else {
                panic!("MemoryProjectSource: cannot register root path \"{raw_path}\" as a file.");
            };
            let mut current_directory_path = "/".to_string();
            for segment in parents {
                source.register_child_of_directory(
                    &current_directory_path,
                    segment,
                    DirectoryEntryType::Directory,
                );
                current_directory_path = child_path(&current_directory_path, segment);
            }
            source.register_child_of_directory(
                &current_directory_path,
                file_name,
                DirectoryEntryType::File,
            );
        }

        for raw_directory_path in &input.directories {
            let normalized_directory_path = normalize_to_posix(raw_directory_path);
            let directory_segments = split_posix_path(&normalized_directory_path);
            source.register_directory(&normalized_directory_path);
            let mut ancestor_directory_path = "/".to_string();
            for segment in &directory_segments {
                source.register_child_of_directory(
                    &ancestor_directory_path,
                    segment,
                    DirectoryEntryType::Directory,
                );
                ancestor_directory_path = child_path(&ancestor_directory_path, segment);
            }
        }

        source
    }

    /// Convenience constructor from `(path, content)` pairs.
    pub fn from_files<I, K, V>(files: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        Self::new(MemoryProjectSourceInput {
            root_dir: None,
            files: files
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
            directories: Vec::new(),
        })
    }

    fn register_directory(
        &mut self,
        normalized_directory_path: &str,
    ) -> &mut Vec<(String, DirectoryEntryType)> {
        self.directories_by_normalized_path
            .entry(normalized_directory_path.to_string())
            .or_default()
    }

    fn register_child_of_directory(
        &mut self,
        normalized_directory_path: &str,
        child_name: &str,
        child_kind: DirectoryEntryType,
    ) {
        let entries = self.register_directory(normalized_directory_path);
        if let Some((_, existing)) = entries.iter_mut().find(|(name, _)| name == child_name) {
            if *existing == DirectoryEntryType::File && child_kind == DirectoryEntryType::Directory
            {
                panic!(
                    "MemoryProjectSource: path \"{}\" registered as both a file and a directory.",
                    crate::path::join2(normalized_directory_path, child_name)
                );
            }
            *existing = child_kind;
            return;
        }
        entries.push((child_name.to_string(), child_kind));
    }

    fn root_suffix(&self) -> String {
        match &self.root_dir {
            None => String::new(),
            Some(root) => format!(" (root: {root})"),
        }
    }
}

fn child_path(directory: &str, segment: &str) -> String {
    if directory == "/" {
        format!("/{segment}")
    } else {
        format!("{directory}/{segment}")
    }
}

impl ProjectSource for MemoryProjectSource {
    fn kind(&self) -> ProjectSourceKind {
        ProjectSourceKind::Memory
    }

    fn read_directory(&self, directory_path: &str) -> DiscoverResult<Vec<ProjectSourceEntry>> {
        let normalized = normalize_to_posix(directory_path);
        match self.directories_by_normalized_path.get(&normalized) {
            None => Err(DiscoverError::Source(format!(
                "MemoryProjectSource: directory \"{directory_path}\" does not exist{}.",
                self.root_suffix()
            ))),
            Some(entries) => Ok(entries
                .iter()
                .map(|(name, kind)| ProjectSourceEntry {
                    name: name.clone(),
                    kind: *kind,
                })
                .collect()),
        }
    }

    fn read_text_file(&self, file_path: &str) -> DiscoverResult<String> {
        let normalized = normalize_to_posix(file_path);
        match self.files_by_normalized_path.get(&normalized) {
            None => Err(DiscoverError::Source(format!(
                "MemoryProjectSource: file \"{file_path}\" does not exist{}.",
                self.root_suffix()
            ))),
            Some(content) => Ok(content.clone()),
        }
    }

    fn stat(&self, target_path: &str) -> ProjectSourceEntryKind {
        let normalized = normalize_to_posix(target_path);
        if self.files_by_normalized_path.contains_key(&normalized) {
            return ProjectSourceEntryKind::File;
        }
        if self
            .directories_by_normalized_path
            .contains_key(&normalized)
        {
            return ProjectSourceEntryKind::Directory;
        }
        ProjectSourceEntryKind::Missing
    }
}

fn normalize_to_posix(path: &str) -> String {
    let with_posix_separators = if std::path::MAIN_SEPARATOR == '/' {
        path.to_string()
    } else {
        path.replace(std::path::MAIN_SEPARATOR, "/")
    };
    if with_posix_separators.is_empty() {
        return "/".to_string();
    }
    // Strip a Windows drive letter (`C:`) if present — the in-memory source treats all paths as
    // POSIX-rooted for determinism across platforms.
    let drive_stripped = {
        let bytes = with_posix_separators.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            &with_posix_separators[2..]
        } else {
            with_posix_separators.as_str()
        }
    };
    let with_leading_slash = if drive_stripped.starts_with('/') {
        drive_stripped.to_string()
    } else {
        format!("/{drive_stripped}")
    };
    let normalized = crate::path::normalize(&with_leading_slash);
    let trimmed = normalized.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

fn split_posix_path(normalized_path: &str) -> Vec<String> {
    normalized_path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_registered_files_and_inferred_directories() {
        let source = MemoryProjectSource::from_files([
            ("/app/agent/instructions.md", "# hello"),
            ("/app/agent/tools/weather.ts", "export default {};"),
        ]);
        assert_eq!(
            source.stat("/app/agent/instructions.md"),
            ProjectSourceEntryKind::File
        );
        assert_eq!(
            source.stat("/app/agent/tools"),
            ProjectSourceEntryKind::Directory
        );
        assert_eq!(
            source.stat("/app/agent/tools/weather.ts"),
            ProjectSourceEntryKind::File
        );
        assert_eq!(source.stat("/app"), ProjectSourceEntryKind::Directory);
        assert_eq!(source.stat("/missing"), ProjectSourceEntryKind::Missing);
    }

    #[test]
    fn returns_entries_with_working_predicates() {
        let source = MemoryProjectSource::from_files([
            ("/app/agent/agent.ts", "export default {};"),
            ("/app/agent/tools/a.ts", ""),
            ("/app/agent/tools/b.ts", ""),
        ]);
        let entries = source.read_directory("/app/agent").unwrap();
        let agent_entry = entries
            .iter()
            .find(|entry| entry.name == "agent.ts")
            .unwrap();
        let tools_entry = entries.iter().find(|entry| entry.name == "tools").unwrap();
        assert!(agent_entry.is_file());
        assert!(!agent_entry.is_directory());
        assert!(tools_entry.is_directory());
        assert!(!tools_entry.is_file());
    }

    #[test]
    fn reads_file_contents_by_absolute_path() {
        let source = MemoryProjectSource::from_files([(
            "/app/package.json",
            "{ \"name\": \"memory-app\" }",
        )]);
        assert_eq!(
            source.read_text_file("/app/package.json").unwrap(),
            "{ \"name\": \"memory-app\" }"
        );
    }

    #[test]
    fn throws_descriptive_errors_for_missing_paths() {
        let source = MemoryProjectSource::new(MemoryProjectSourceInput {
            root_dir: Some("/app".into()),
            files: vec![("/app/a.md".into(), String::new())],
            directories: vec![],
        });
        let error = source
            .read_text_file("/app/missing.md")
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not exist"), "{error}");
        assert!(error.ends_with("(root: /app)."), "{error}");
        let error = source
            .read_directory("/app/missing")
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not exist"), "{error}");
    }

    #[test]
    fn registers_explicit_empty_directories() {
        let source = MemoryProjectSource::new(MemoryProjectSourceInput {
            root_dir: None,
            files: vec![("/app/agent/instructions.md".into(), String::new())],
            directories: vec!["/app/agent/connections".into()],
        });
        assert_eq!(
            source.stat("/app/agent/connections"),
            ProjectSourceEntryKind::Directory
        );
        assert_eq!(
            source.read_directory("/app/agent/connections").unwrap(),
            vec![]
        );
        let agent_entries = source.read_directory("/app/agent").unwrap();
        let connections = agent_entries
            .iter()
            .find(|entry| entry.name == "connections")
            .unwrap();
        assert!(connections.is_directory());
    }
}
