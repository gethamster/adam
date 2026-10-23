//! Path jailing for the shell backend: every file I/O primitive goes through a
//! `cap_std::fs::Dir` rooted at the session's scratch directory (`adam-sandbox-process`'s
//! `jail.rs` sibling module), plus a second helper, [`Jail::resolve_from`], that the bash
//! interpreter itself needs: `brush-core` has no virtual-filesystem abstraction (its `Shell`
//! tracks a real `std::path::PathBuf` working directory and touches the real filesystem
//! directly for every builtin, redirection and glob — confirmed by reading `brush-core` 0.5's
//! source, see the crate-level doc comment), so jailing the *interpreter's own* notion of `cd`
//! and path arguments requires resolving a candidate path against an arbitrary current
//! directory (not just the jail root) and rejecting anything that would land outside it,
//! entirely in terms of real, absolute `std::path::PathBuf`s.

use std::collections::VecDeque;
use std::ffi::OsString;
use std::io;
use std::path::{Component, Path, PathBuf};

use adam_definitions::BoxError;
use cap_std::ambient_authority;
use cap_std::fs::Dir;

/// A sandbox session's real, on-disk root directory, opened through `cap-std` so every
/// file-surface operation
/// ([`InternalSandboxSession::read_file`](adam_definitions::sandbox::InternalSandboxSession::read_file)
/// and friends) is contained to it, plus the real path of that root for the interpreter's own
/// working-directory tracking.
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
    /// root, safe to hand to [`Jail::dir`]'s methods. The existing `/workspace` root alias is
    /// recognized only at a complete component; names such as `/workspaceevil` remain distinct.
    pub fn relativize(&self, logical: &str) -> Result<PathBuf, BoxError> {
        let stripped = logical_absolute_relative(logical).unwrap_or_else(|| logical.into());

        let mut relative = PathBuf::new();
        for component in stripped.components() {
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

    /// Resolves `arg` (as the bash interpreter would: relative to `cwd`, or jail-root-relative
    /// if it starts with `/`) into a real, absolute path guaranteed to stay within
    /// [`Jail::root_path`], for callers (the jailed `cd` builtin, the hand-rolled coreutils)
    /// that need a real `std::path::PathBuf` to hand to `brush_core::Shell::set_working_dir` or
    /// to `std::fs`. Lexically normalizes (no symlink follow, matching `cd`'s own default
    /// non-physical mode) and rejects any `..` that would climb above the root.
    ///
    /// # Errors
    ///
    /// Returns an error whose message is safe to show the model (used verbatim as the jailed
    /// `cd` builtin's stderr line) when `arg` would resolve outside the jail.
    pub fn resolve_from(&self, cwd: &Path, arg: &str) -> Result<PathBuf, BoxError> {
        let candidate: PathBuf = if let Some(rest) = logical_absolute_relative(arg) {
            self.root_path.join(rest)
        } else {
            cwd.join(arg)
        };

        let mut normalized = PathBuf::new();
        for component in candidate.components() {
            match component {
                Component::Normal(part) => normalized.push(part),
                Component::CurDir => {}
                Component::RootDir | Component::Prefix(_) => normalized.push(component.as_os_str()),
                Component::ParentDir => {
                    if !normalized.pop() {
                        return Err(
                            format!("path \"{arg}\" would escape the sandbox workspace").into()
                        );
                    }
                }
            }
        }

        if normalized != self.root_path && !normalized.starts_with(&self.root_path) {
            return Err(format!("path \"{arg}\" would escape the sandbox workspace").into());
        }
        Ok(normalized)
    }

    /// Resolves links component by component through the capability directory. The returned
    /// absolute path is logical to this jail, so it can be passed back to a managed coreutil
    /// or sandbox file API; it never exposes the physical scratch directory. Missing suffixes
    /// remain valid write destinations. Invalid UTF-8 and attempts to leave the jail fail.
    pub fn canonicalize_from(&self, cwd: &Path, arg: &str) -> io::Result<String> {
        let relative = self.canonical_relative_from(cwd, arg)?;
        let path = relative.to_str().ok_or_else(invalid_path_encoding)?;
        Ok(if path.is_empty() {
            "/workspace".into()
        } else {
            format!("/workspace/{path}")
        })
    }

    pub(crate) fn canonical_relative_from(&self, cwd: &Path, arg: &str) -> io::Result<PathBuf> {
        if arg.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty path"));
        }
        let relative = match logical_absolute_relative(arg) {
            Some(absolute) => absolute,
            None => cwd
                .strip_prefix(&self.root_path)
                .map_err(|_| path_escape())?
                .join(arg),
        };
        let mut pending = path_parts(&relative)?;
        let mut resolved = PathBuf::new();
        let mut links = 0;
        while let Some(part) = pending.pop_front() {
            match part {
                PathPart::Parent => {
                    if !resolved.pop() {
                        return Err(path_escape());
                    }
                }
                PathPart::Name(name) => {
                    let candidate = resolved.join(name);
                    match self.dir.symlink_metadata(&candidate) {
                        Ok(metadata) if metadata.file_type().is_symlink() => {
                            links += 1;
                            let mut target_parts = link_parts(&self.dir, &candidate, links)?;
                            target_parts.append(&mut pending);
                            pending = target_parts;
                        }
                        Ok(_) => resolved = candidate,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            resolved = candidate;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
        }
        Ok(resolved)
    }

    /// Canonicalizes the parent while preserving the final link itself for readlink/ln.
    pub(crate) fn link_operand_from(&self, cwd: &Path, arg: &str) -> io::Result<PathBuf> {
        if arg.ends_with('/')
            || arg.ends_with("/.")
            || logical_absolute_relative(arg).is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a link, not a directory traversal",
            ));
        }
        let operand = Path::new(arg);
        let name = operand
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "expected a link name"))?;
        let parent = operand.parent().unwrap_or(Path::new("."));
        let parent = if parent.as_os_str().is_empty() {
            "."
        } else {
            parent.to_str().ok_or_else(invalid_path_encoding)?
        };
        Ok(self.canonical_relative_from(cwd, parent)?.join(name))
    }
}

/// Map existing `/workspace` aliases only at a complete component, retaining parent parts.
/// Removing leading separators before component operations cannot construct a host path.
pub(crate) fn logical_absolute_relative(arg: &str) -> Option<PathBuf> {
    arg.strip_prefix('/')?;
    let path = Path::new(arg.trim_start_matches('/'));
    Some(path.strip_prefix("workspace").unwrap_or(path).to_path_buf())
}

fn link_parts(dir: &Dir, candidate: &Path, links: usize) -> io::Result<VecDeque<PathPart>> {
    if links > 64 {
        return Err(io::Error::other("too many symbolic links (maximum 64)"));
    }
    // Unlike read_link_contents, this rejects physical absolute targets. Decode strictly
    // before continuation could accidentally address a replacement-character filename.
    let target = dir.read_link(candidate)?;
    target.to_str().ok_or_else(invalid_path_encoding)?;
    path_parts(&target)
}

enum PathPart {
    Parent,
    Name(OsString),
}

fn path_parts(path: &Path) -> io::Result<VecDeque<PathPart>> {
    path.components()
        .filter_map(|component| match component {
            Component::CurDir => None,
            Component::ParentDir => Some(Ok(PathPart::Parent)),
            Component::Normal(name) => Some(Ok(PathPart::Name(name.into()))),
            Component::RootDir | Component::Prefix(_) => Some(Err(path_escape())),
        })
        .collect()
}

fn path_escape() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "path escapes the sandbox workspace",
    )
}

fn invalid_path_encoding() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "canonical path is not valid UTF-8",
    )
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
    }

    #[test]
    fn rejects_parent_dir_escapes_in_relativize() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        assert!(jail.relativize("/workspace/../../etc/passwd").is_err());
    }

    #[test]
    fn resolve_from_keeps_relative_paths_under_cwd() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        let root = jail.root_path.clone();
        let resolved = jail.resolve_from(&root, "sub/dir").unwrap();
        assert_eq!(resolved, root.join("sub/dir"));
    }

    #[test]
    fn resolve_from_treats_absolute_as_jail_root_relative() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        let root = jail.root_path.clone();
        let resolved = jail.resolve_from(&root, "/etc/passwd").unwrap();
        assert_eq!(resolved, root.join("etc/passwd"));
    }

    #[test]
    fn resolve_from_rejects_escaping_dot_dot() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        let root = jail.root_path.clone();
        assert!(jail.resolve_from(&root, "../../etc/passwd").is_err());
        assert!(jail.resolve_from(&root, "sub/../../escape").is_err());
    }

    #[test]
    fn resolve_from_allows_dot_dot_that_stays_inside() {
        let dir = tempfile::tempdir().unwrap();
        let jail = Jail::open(dir.path()).unwrap();
        let root = jail.root_path.clone();
        let resolved = jail.resolve_from(&root.join("a/b"), "../c").unwrap();
        assert_eq!(resolved, root.join("a/c"));
    }

    /// `resolve_from` (and `coreutils::support::resolve_arg`, its shell-builtin sibling) is
    /// lexical-only by design, matching `cd`'s own non-physical mode: it never follows a
    /// symlink, so a link named `escape` whose target is outside the jail still "resolves"
    /// (lexically) to a path under the jail root. That is fine for `cd`'s own working-directory
    /// bookkeeping, but every coreutil that actually touches file content (`cat`, `cp`, `rm`,
    /// `mv`, ...) discards that lexical path and performs the real I/O through
    /// `cap_std::fs::Dir` instead (`coreutils::support::open_jail_dir`), which independently
    /// refuses to follow the symlink. This test exercises that real containment directly, the
    /// way every coreutil does.
    #[test]
    #[cfg(unix)]
    fn cap_std_refuses_to_follow_a_symlink_that_escapes_the_jail() {
        let outside = tempfile::tempdir().unwrap();
        let secret_path = outside.path().join("secret.txt");
        std::fs::write(&secret_path, b"outside-the-jail").unwrap();

        let root = tempfile::tempdir().unwrap();
        let jail = Jail::open(root.path()).unwrap();
        std::os::unix::fs::symlink(&secret_path, root.path().join("escape")).unwrap();

        // `resolve_from` lexically "succeeds" (no `..` involved) and even lands the absolute
        // path outside the jail once the symlink is followed by the OS -- exactly why no
        // coreutil is allowed to use this path for real I/O.
        let root_path = jail.root_path.clone();
        let resolved = jail.resolve_from(&root_path, "escape").unwrap();
        assert_eq!(resolved, root_path.join("escape"));

        let relative = jail.relativize("/workspace/escape").unwrap();
        let opened = jail.dir.open(&relative);
        assert!(
            opened.is_err(),
            "cap_std::fs::Dir must refuse to follow a symlink pointing outside the jail root"
        );
    }
}
