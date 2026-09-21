//! Force-guarded text file writes (eve `setup/scaffold/files.ts`).
//!
//! eve's `pathExists` is [`crate::path_exists::path_exists`]; this module ports
//! only the write-guard, which is scaffold-specific.

use std::path::{Path, PathBuf};

use crate::{SetupError, SetupResult};

/// `setup/scaffold/files.ts`'s `WriteFileExistsError`: [`write_text_file`]
/// refused to overwrite an existing file because `force` was not set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteFileExistsError {
    pub path: PathBuf,
}

impl std::fmt::Display for WriteFileExistsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Refusing to overwrite {} (pass --force to override).",
            self.path.display()
        )
    }
}

impl std::error::Error for WriteFileExistsError {}

impl From<WriteFileExistsError> for SetupError {
    fn from(error: WriteFileExistsError) -> Self {
        SetupError::message(error.to_string())
    }
}

/// Options for [`write_text_file`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteFileOptions {
    pub force: bool,
}

/// Writes `content` to `path`, creating parent directories as needed. Refuses
/// to clobber an existing file unless `options.force` is set.
pub async fn write_text_file(
    path: &Path,
    content: &str,
    options: WriteFileOptions,
) -> SetupResult<()> {
    if !options.force && crate::path_exists::path_exists(path).await {
        return Err(WriteFileExistsError {
            path: path.to_path_buf(),
        }
        .into());
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| SetupError::io(format!("create {}", parent.display()), error))?;
    }
    tokio::fs::write(path, content)
        .await
        .map_err(|error| SetupError::io(format!("write {}", path.display()), error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn writes_a_new_file_and_creates_parents() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a/b/c.txt");
        write_text_file(&path, "hello", WriteFileOptions::default())
            .await
            .expect("write");
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "hello");
    }

    #[tokio::test]
    async fn refuses_to_overwrite_without_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.txt");
        std::fs::write(&path, "old").expect("seed");
        let error = write_text_file(&path, "new", WriteFileOptions::default())
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("Refusing to overwrite"));
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "old");
    }

    #[tokio::test]
    async fn overwrites_with_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.txt");
        std::fs::write(&path, "old").expect("seed");
        write_text_file(&path, "new", WriteFileOptions { force: true })
            .await
            .expect("write");
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "new");
    }
}
