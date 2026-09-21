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

    /// `Jail::relativize` only rejects lexical `..`; a symlink escape doesn't need one (a link
    /// named `escape` whose target is `/etc/passwd` relativizes to the innocuous `escape`). The
    /// real defense is `cap_std::fs::Dir`, which this exercises directly the way the process
    /// backend's own file operations do (`backend.rs`'s `jail.dir.open(...)`).
    #[test]
    #[cfg(unix)]
    fn cap_std_refuses_to_follow_a_symlink_that_escapes_the_jail() {
        let outside = tempfile::tempdir().unwrap();
        let secret_path = outside.path().join("secret.txt");
        std::fs::write(&secret_path, b"outside-the-jail").unwrap();

        let root = tempfile::tempdir().unwrap();
        let jail = Jail::open(root.path()).unwrap();
        std::os::unix::fs::symlink(&secret_path, root.path().join("escape")).unwrap();

        let relative = jail.relativize("/workspace/escape").unwrap();
        assert_eq!(relative, PathBuf::from("escape"), "no lexical .. involved");
        let opened = jail.dir.open(&relative);
        assert!(
            opened.is_err(),
            "cap_std::fs::Dir must refuse to follow a symlink pointing outside the jail root"
        );
    }

    /// Same escape attempt, but nested a directory deep, and via `create` (the write path) so a
    /// regression here can't leak a write instead of a read.
    #[test]
    #[cfg(unix)]
    fn cap_std_refuses_to_write_through_a_nested_symlink_escape() {
        let outside = tempfile::tempdir().unwrap();

        let root = tempfile::tempdir().unwrap();
        let jail = Jail::open(root.path()).unwrap();
        jail.dir.create_dir_all("sub").unwrap();
        std::os::unix::fs::symlink(outside.path(), root.path().join("sub/escape")).unwrap();

        let relative = jail.relativize("/workspace/sub/escape/pwned.txt").unwrap();
        let created = jail.dir.create(&relative);
        assert!(
            created.is_err(),
            "cap_std::fs::Dir must refuse to create a file through a symlinked directory that escapes the jail"
        );
        assert!(!outside.path().join("pwned.txt").exists());
    }
}
