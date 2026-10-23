//! Shared jailing helpers used by every hand-rolled coreutil builtin in this module.
//!
//! `brush_core::builtins::Registration::execute_func` is a plain `fn` pointer (not a closure),
//! so a builtin cannot simply capture the session's [`crate::jail::Jail`] by reference the way
//! [`crate::interpreter::ShellInterpreter`] does. Instead, the interpreter stashes the jail
//! root's real path in a **readonly** shell variable at construction time
//! ([`JAIL_ROOT_VAR`]); every coreutil in this module reads it back through
//! [`jail_root`]/[`resolve_arg`] and re-derives a fresh `cap_std::fs::Dir` for the actual I/O.
//! Readonly is enforced by `brush-core` itself (`ErrorKind::ReadonlyVariable`), so a script
//! cannot `export`/`unset`/reassign its way to a wider root — the one bypass that would matter
//! for a jail expressed this way.

use std::path::{Component, Path, PathBuf};

use brush_core::{Error, ExecutionContext, ExecutionResult, ShellExtensions};
use cap_std::ambient_authority;
use cap_std::fs::Dir;

/// The readonly shell variable the jail root is published under. Double-underscore-prefixed and
/// namespaced so an authored script is exceedingly unlikely to collide with it by accident; a
/// deliberate collision attempt is rejected by brush-core's readonly enforcement regardless.
pub const JAIL_ROOT_VAR: &str = "__ADAM_SANDBOX_JAIL_ROOT";

/// Reads the session's jail root back out of the shell environment.
pub fn jail_root<SE: ShellExtensions>(shell: &brush_core::Shell<SE>) -> Result<PathBuf, Error> {
    shell
        .env_str(JAIL_ROOT_VAR)
        .map(|value| PathBuf::from(value.into_owned()))
        .ok_or_else(|| {
            std::io::Error::other(
                "adam sandbox jail root variable is unset; this shell was not built by \
             adam-sandbox-shell's ShellInterpreter",
            )
            .into()
        })
}

/// Resolves `arg` (relative to the shell's current working directory, or jail-root-relative if
/// it starts with `/`, exactly like [`crate::jail::Jail::resolve_from`]) and returns both the
/// real absolute path and its path relative to the jail root (suitable for `cap_std::fs::Dir`).
///
/// Returns a user-facing `Err` (not a hard [`Error`]) when `arg` would escape the jail, so
/// callers can print it to the command's own stderr and return a normal non-zero exit code, the
/// way a real coreutil reports "No such file or directory" rather than crashing the shell.
pub fn resolve_arg<SE: ShellExtensions>(
    shell: &brush_core::Shell<SE>,
    arg: &str,
) -> Result<(PathBuf, PathBuf), Error> {
    let root = jail_root(shell)?;
    let cwd = shell.working_dir().to_path_buf();

    let candidate: PathBuf = if let Some(rest) = crate::jail::logical_absolute_relative(arg) {
        root.join(rest)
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
                    return Err(jail_escape_error(arg));
                }
            }
        }
    }

    if normalized != root && !normalized.starts_with(&root) {
        return Err(jail_escape_error(arg));
    }

    let relative = normalized
        .strip_prefix(&root)
        .unwrap_or(Path::new(""))
        .to_path_buf();
    Ok((normalized, relative))
}

fn jail_escape_error(arg: &str) -> Error {
    std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        format!("path \"{arg}\" would escape the sandbox workspace"),
    )
    .into()
}

/// Opens a fresh `cap_std::fs::Dir` rooted at `root`. Re-opened per call (cheap: an `openat` of
/// the root) rather than cached, since a coreutil builtin has no long-lived state to cache it in.
pub fn open_jail_dir(root: &Path) -> std::io::Result<Dir> {
    Dir::open_ambient_dir(root, ambient_authority())
}

/// Writes `message` to the command's stderr (bash convention: `<argv0>: <message>`) and returns
/// exit code 1, the shape almost every coreutil failure takes.
pub fn fail<SE: ShellExtensions>(
    context: &ExecutionContext<'_, SE>,
    message: impl std::fmt::Display,
) -> Result<ExecutionResult, Error> {
    use std::io::Write as _;
    let _ = writeln!(context.stderr(), "{}: {message}", context.command_name);
    Ok(ExecutionResult::new(1))
}

/// Maps a path-resolution/IO error the way real coreutils do: print a `command: message` line to
/// stderr and exit 1, rather than aborting the whole shell with a hard [`Error`].
pub fn fail_io<SE: ShellExtensions>(
    context: &ExecutionContext<'_, SE>,
    path: &str,
    error: &std::io::Error,
) -> Result<ExecutionResult, Error> {
    fail(context, format_args!("{path}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use brush_core::ShellVariable;

    async fn shell_with_root(root: &Path) -> brush_core::Shell {
        let mut var = ShellVariable::new(root.to_string_lossy().to_string());
        var.set_readonly();
        brush_core::Shell::builder()
            .working_dir(root.to_path_buf())
            .var(JAIL_ROOT_VAR, var)
            .build()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn resolve_arg_stays_inside_root() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let shell = shell_with_root(&root).await;
        let (abs, rel) = resolve_arg(&shell, "sub/file.txt").unwrap();
        assert_eq!(abs, root.join("sub/file.txt"));
        assert_eq!(rel, PathBuf::from("sub/file.txt"));
    }

    #[tokio::test]
    async fn resolve_arg_rejects_escape() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let shell = shell_with_root(&root).await;
        assert!(resolve_arg(&shell, "../../etc/passwd").is_err());
    }
}
