//! Typed Pi file operations over retained policy-root capabilities.

mod files;
mod globs;
mod io;
mod patterns;
mod search;

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use adam_definitions::context::CancelToken;
use adam_definitions::sandbox_filesystem::{SandboxFileOps, SandboxFileSystem, SandboxPathPolicy};
use adam_definitions::{BoxError, BoxFuture};
use cap_std::fs::Dir;

use crate::jail::Jail;

pub(crate) struct ShellFileSystem {
    jail: Arc<Jail>,
}

impl ShellFileSystem {
    pub(crate) fn new(jail: Arc<Jail>) -> Self {
        Self { jail }
    }
}

impl SandboxFileSystem for ShellFileSystem {
    fn restrict(
        &self,
        policy: SandboxPathPolicy,
        abort: Vec<CancelToken>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxFileOps>, BoxError>> {
        let jail = self.jail.clone();
        Box::pin(async move {
            check_abort(&abort)?;
            let workspace = open_root(&jail, &policy.workspace, &abort)?;
            let readable = policy
                .readable_roots
                .iter()
                .map(|path| open_root(&jail, path, &abort))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(ScopedFiles {
                jail,
                workspace,
                readable,
                abort,
            }) as Arc<dyn SandboxFileOps>)
        })
    }
}

/// Retained directory identity is the authority. Renaming a root never grants access to a
/// replacement directory; final I/O does not reopen the remembered root in the broad jail.
struct PolicyRoot {
    logical: String,
    dir: Dir,
}

struct ScopedFiles {
    jail: Arc<Jail>,
    workspace: PolicyRoot,
    readable: Vec<PolicyRoot>,
    abort: Vec<CancelToken>,
}

struct Resolved<'a> {
    root: &'a PolicyRoot,
    relative: PathBuf,
    canonical: String,
}

fn check_abort(tokens: &[CancelToken]) -> Result<(), BoxError> {
    if tokens.iter().any(CancelToken::is_cancelled) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "sandbox file operation was cancelled",
        )
        .into());
    }
    Ok(())
}

fn open_root(jail: &Jail, path: &str, abort: &[CancelToken]) -> Result<PolicyRoot, BoxError> {
    if !path.starts_with('/')
        || path.contains('\0')
        || Path::new(path)
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return Err("sandbox policy roots must be canonical absolute directories".into());
    }
    let logical = jail.canonicalize_from(&jail.root_path, path)?;
    if logical != path.trim_end_matches('/') {
        return Err(
            "sandbox policy roots must be canonical directories without symlink aliases".into(),
        );
    }
    let relative = jail.relativize(&logical)?;
    let mut dir = jail.dir.try_clone()?;
    for component in relative.components() {
        check_abort(abort)?;
        let Component::Normal(name) = component else {
            return Err("sandbox policy root contains an invalid component".into());
        };
        // No-follow EACH component, not just the final basename: a root swap during
        // acquisition cannot turn a lexical approved root into broader directory authority.
        let parent = dir.into_std_file();
        dir = Dir::from_std_file(cap_primitives::fs::open_dir_nofollow(
            &parent,
            Path::new(name),
        )?);
    }
    Ok(PolicyRoot { logical, dir })
}

impl ScopedFiles {
    fn cloned(&self) -> Result<Self, BoxError> {
        fn clone_root(root: &PolicyRoot) -> Result<PolicyRoot, BoxError> {
            Ok(PolicyRoot {
                logical: root.logical.clone(),
                dir: root.dir.try_clone()?,
            })
        }
        Ok(Self {
            jail: self.jail.clone(),
            workspace: clone_root(&self.workspace)?,
            readable: self
                .readable
                .iter()
                .map(clone_root)
                .collect::<Result<_, _>>()?,
            abort: self.abort.clone(),
        })
    }

    fn blocking<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Self) -> Result<T, BoxError> + Send + 'static,
    ) -> BoxFuture<'static, Result<T, BoxError>> {
        let scoped = self.cloned();
        Box::pin(async move {
            let scoped = scoped?;
            let dropped = CancelToken::new();
            struct CancelOnDrop(CancelToken);
            impl Drop for CancelOnDrop {
                fn drop(&mut self) {
                    self.0.cancel();
                }
            }
            let _guard = CancelOnDrop(dropped.clone());
            let abort = scoped
                .abort
                .iter()
                .cloned()
                .chain(std::iter::once(dropped))
                .collect();
            let scoped = Self { abort, ..scoped };
            tokio::task::spawn_blocking(move || operation(scoped))
                .await
                .map_err(|error| -> BoxError {
                    format!("native file operation failed: {error}").into()
                })?
        })
    }

    fn check(&self) -> Result<(), BoxError> {
        check_abort(&self.abort)
    }

    fn resolve(&self, input: &str, writing: bool) -> Result<Resolved<'_>, BoxError> {
        self.check()?;
        if input.is_empty() || input.contains('\0') {
            return Err("sandbox path must not be empty or contain NUL".into());
        }
        let operand = if input.starts_with('/') {
            input.to_owned()
        } else {
            format!("{}/{input}", self.workspace.logical)
        };
        // Preserve ParentDir order until AFTER symlinks are resolved, and reject raw invalid
        // UTF-8 before any path becomes an I/O operand (no replacement-character conversion).
        let canonical = self
            .jail
            .canonicalize_from(&self.jail.root_path, &operand)?;
        let root = if writing {
            inside(&self.workspace.logical, &canonical).then_some(&self.workspace)
        } else {
            std::iter::once(&self.workspace)
                .chain(self.readable.iter())
                .filter(|root| inside(&root.logical, &canonical))
                .max_by_key(|root| root.logical.len())
        }
        .ok_or_else(|| -> BoxError {
            if writing {
                format!("Pi path escapes the workspace: {input}").into()
            } else {
                format!("Pi path escapes the readable roots: {input}").into()
            }
        })?;
        let relative = Path::new(&canonical)
            .strip_prefix(&root.logical)?
            .to_path_buf();
        Ok(Resolved {
            root,
            relative,
            canonical,
        })
    }
}

fn inside(root: &str, path: &str) -> bool {
    path == root
        || path
            .strip_prefix(root)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

fn nonempty(path: &Path) -> &Path {
    if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    }
}
