//! Path jailing for the process backend: every file I/O primitive goes through a `cap_std::fs::Dir`
//! rooted at the session's scratch directory, so a `..`-laden or symlink-based escape attempt
//! cannot reach outside it even if [`Jail::relativize`]'s own defense-in-depth check somehow
//! missed it.

use std::path::{Component, Path, PathBuf};

use adam_definitions::BoxError;
use cap_std::ambient_authority;
use cap_std::fs::Dir;

/// A sandbox session's real, on-disk root directory, opened through `cap-std` so every
/// subsequent file operation is contained to it.
pub struct Jail {
    pub dir: Dir,
    pub root_path: PathBuf,
}

impl Jail {
    /// Creates `root_path` if missing and opens it as the jail root.
    pub fn open(root_path: &Path) -> Result<Self, BoxError> {
        std::fs::create_dir_all(root_path)?;
        let dir = Dir::open_ambient_dir(root_path, ambient_authority())?;
        Ok(Self {
            dir,
            root_path: root_path.to_path_buf(),
        })
    }

    /// Converts a logical, already-resolved sandbox path (`/workspace/foo`, a bare `foo`, or an
    /// unrelated absolute path a model tried to escape with) into a path relative to the jail
    /// root, safe to hand to [`Jail::dir`]'s methods.
    ///
    /// Strips a leading `/workspace` (the logical anchor every backend resolves relative paths
    /// against) or a leading `/` (anything else absolute is treated as jail-root-relative, not
    /// as a real host path — the process backend never touches paths outside its jail). Rejects
    /// `..` components explicitly so the error message names the offending path; `cap_std::fs::Dir`
    /// independently refuses the escape regardless; this is belt-and-suspenders.
    pub fn relativize(&self, logical: &str) -> Result<PathBuf, BoxError> {
        let stripped = logical
            .strip_prefix("/workspace/")
            .or_else(|| logical.strip_prefix("/workspace"))
            .or_else(|| logical.strip_prefix('/'))
            .unwrap_or(logical);

        let mut relative = PathBuf::new();
        for component in Path::new(stripped).components() {
            match component {
                Component::Normal(part) => relative.push(part),
                Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
                Component::ParentDir => {
                    return Err(
                        format!("sandbox path escapes the workspace jail: \"{logical}\"").into(),
                    );
                }
            }
        }
        Ok(relative)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_workspace_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        assert_eq!(
            jail.relativize("/workspace/foo/bar.txt").unwrap(),
            PathBuf::from("foo/bar.txt")
        );
        assert_eq!(
            jail.relativize("foo.txt").unwrap(),
            PathBuf::from("foo.txt")
        );
        assert_eq!(
            jail.relativize("/etc/passwd").unwrap(),
            PathBuf::from("etc/passwd")
        );
    }

    #[test]
    fn rejects_parent_dir_escapes() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        assert!(jail.relativize("/workspace/../../etc/passwd").is_err());
        assert!(jail.relativize("../escape.txt").is_err());
    }

    #[test]
    fn collapses_dot_and_root_components() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        assert_eq!(
            jail.relativize("/workspace/./a/./b").unwrap(),
            PathBuf::from("a/b")
        );
    }
}
