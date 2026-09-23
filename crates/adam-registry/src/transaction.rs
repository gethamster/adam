//! Port of `cli/commands/registry-install-transaction.ts`: snapshot/rollback around one item
//! install so a failed dependency-install or file-write leaves the app root untouched.

use std::path::{Path, PathBuf};

use crate::io::Io;
use crate::item::RegistryItem;

/// A file's prior contents, or `None` when it did not exist.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub path: PathBuf,
    pub contents: Option<Vec<u8>>,
}

/// Well-known files snapshotted on every install, adam's analog of eve's `PROJECT_INSTALL_FILES`.
/// No pnpm/npm/yarn/bun lockfiles or `.env.example`/`.env.local`: those aren't part of adam's
/// dependency-install story (`cargo build` resolves `Cargo.lock` itself; there is no
/// package-manager lockfile family and no env-file convention baked into the registry).
pub const PROJECT_INSTALL_FILES: &[&str] = &["Cargo.toml", "Cargo.lock"];

fn registry_targets(app_root: &Path, item: &RegistryItem) -> Vec<PathBuf> {
    item.files
        .iter()
        .filter(|file| !file.target.is_empty())
        .filter_map(|file| {
            let absolute = app_root.join(&file.target);
            let relative = pathdiff(&absolute, app_root)?;
            // Traversal-escape guard: the resolved target must stay inside app_root.
            if relative
                .components()
                .next()
                .is_some_and(|component| component == std::path::Component::ParentDir)
            {
                None
            } else {
                Some(relative)
            }
        })
        .collect()
}

/// Best-effort `path.relative`-alike: lexically strips the `base` prefix from `path` after
/// join-normalizing both, without touching the filesystem.
fn pathdiff(path: &Path, base: &Path) -> Option<PathBuf> {
    fn normalize(path: &Path) -> PathBuf {
        let mut out = PathBuf::new();
        for component in path.components() {
            match component {
                std::path::Component::ParentDir => {
                    if !out.pop() {
                        out.push("..");
                    }
                }
                std::path::Component::CurDir => {}
                other => out.push(other.as_os_str()),
            }
        }
        out
    }
    let path = normalize(path);
    let base = normalize(base);
    path.strip_prefix(&base).map(Path::to_path_buf).ok()
}

async fn snapshot_file(io: &dyn Io, path: PathBuf) -> std::io::Result<Snapshot> {
    let contents = io.read_file(&path).await?;
    Ok(Snapshot { path, contents })
}

/// Snapshots the well-known project-install files union the item's `files[].target` paths
/// (`snapshotRegistryInstall`).
pub async fn snapshot_registry_install(
    io: &dyn Io,
    app_root: &Path,
    item: &RegistryItem,
) -> std::io::Result<Vec<Snapshot>> {
    let mut paths: Vec<PathBuf> = PROJECT_INSTALL_FILES.iter().map(PathBuf::from).collect();
    for target in registry_targets(app_root, item) {
        if !paths.contains(&target) {
            paths.push(target);
        }
    }
    let mut snapshots = Vec::with_capacity(paths.len());
    for path in paths {
        snapshots.push(snapshot_file(io, app_root.join(&path)).await?);
    }
    Ok(snapshots)
}

/// Result of [`rollback_registry_install`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RollbackResult {
    pub restored: bool,
    pub changed: Vec<String>,
}

/// Restores every snapshot, tracking any path that could not be restored (`rollbackRegistryInstall`).
pub async fn rollback_registry_install(
    io: &dyn Io,
    app_root: &Path,
    snapshots: &[Snapshot],
) -> RollbackResult {
    let mut changed = Vec::new();
    for snapshot in snapshots {
        let result = match &snapshot.contents {
            None => io.remove_file(&snapshot.path).await,
            Some(contents) => io.write_file(&snapshot.path, contents).await,
        };
        if result.is_err() {
            let relative = pathdiff(&snapshot.path, app_root)
                .unwrap_or_else(|| snapshot.path.clone())
                .display()
                .to_string();
            changed.push(relative);
        }
    }
    RollbackResult {
        restored: changed.is_empty(),
        changed,
    }
}

/// The one failure mode surfaced by a transaction. Simplified from eve's two-variant
/// `RegistryInstallFailureCode` (`pnpm_build_policy` | `dependency_install`): cargo dependency
/// resolution has no separate build-script-policy failure mode, so only `DependencyInstall`
/// remains. `PnpmBuildPolicy` is intentionally not ported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistryInstallFailureCode {
    DependencyInstall,
}

impl RegistryInstallFailureCode {
    pub fn message(self) -> &'static str {
        match self {
            RegistryInstallFailureCode::DependencyInstall => {
                "Dependency installation failed. Retry the adam add command in a terminal for details."
            }
        }
    }
}

/// Error surfaced by [`install_registry_item_transaction`] on a failed install.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct RegistryInstallTransactionError {
    pub message: String,
    pub code: RegistryInstallFailureCode,
    pub rollback: RollbackResult,
    #[source]
    pub source: crate::error::RegistryError,
}

/// Runs `install`, snapshotting first and rolling back on failure (`installRegistryItemTransaction`).
pub async fn install_registry_item_transaction<F, Fut>(
    io: &dyn Io,
    app_root: &Path,
    item: &RegistryItem,
    install: F,
) -> Result<(), Box<RegistryInstallTransactionError>>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), crate::error::RegistryError>>,
{
    let snapshot = snapshot_registry_install(io, app_root, item)
        .await
        .map_err(|error| {
            Box::new(RegistryInstallTransactionError {
                message: error.to_string(),
                code: RegistryInstallFailureCode::DependencyInstall,
                rollback: RollbackResult {
                    restored: true,
                    changed: vec![],
                },
                source: crate::error::RegistryError::Io(error),
            })
        })?;
    match install().await {
        Ok(()) => Ok(()),
        Err(error) => {
            let rollback = rollback_registry_install(io, app_root, &snapshot).await;
            let code = RegistryInstallFailureCode::DependencyInstall;
            Err(Box::new(RegistryInstallTransactionError {
                message: code.message().to_string(),
                code,
                rollback,
                source: error,
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FakeIo;

    fn item_with_target(target: &str) -> RegistryItem {
        RegistryItem {
            name: "x".into(),
            item_type: "registry:tool".into(),
            title: None,
            description: None,
            dependencies: vec![],
            registry_dependencies: vec![],
            files: vec![crate::item::RegistryItemFile {
                path: None,
                content: None,
                target: target.to_string(),
                file_type: None,
            }],
            env_vars: Default::default(),
            docs: None,
            meta: None,
        }
    }

    #[tokio::test]
    async fn snapshots_project_files_and_item_targets() {
        let io = FakeIo::new();
        let app_root = Path::new("/app");
        io.seed_file(app_root.join("Cargo.toml"), b"existing".to_vec());
        let item = item_with_target("tools/billing_refund.rs");
        let snapshot = snapshot_registry_install(&io, app_root, &item)
            .await
            .unwrap();
        let cargo_toml = snapshot
            .iter()
            .find(|s| s.path == app_root.join("Cargo.toml"))
            .unwrap();
        assert_eq!(cargo_toml.contents.as_deref(), Some(&b"existing"[..]));
        let target = snapshot
            .iter()
            .find(|s| s.path == app_root.join("tools/billing_refund.rs"))
            .unwrap();
        assert_eq!(target.contents, None);
    }

    #[tokio::test]
    async fn ignores_targets_that_escape_the_app_root() {
        let io = FakeIo::new();
        let app_root = Path::new("/app");
        let item = item_with_target("../../etc/passwd");
        let snapshot = snapshot_registry_install(&io, app_root, &item)
            .await
            .unwrap();
        assert_eq!(snapshot.len(), PROJECT_INSTALL_FILES.len());
    }

    #[tokio::test]
    async fn rolls_back_on_a_failed_install() {
        let io = FakeIo::new();
        let app_root = Path::new("/app");
        io.seed_file(app_root.join("Cargo.toml"), b"original".to_vec());
        let item = item_with_target("tools/billing_refund.rs");

        let result = install_registry_item_transaction(&io, app_root, &item, || async {
            io.write_file(&app_root.join("Cargo.toml"), b"mutated")
                .await
                .unwrap();
            io.write_file(&app_root.join("tools/billing_refund.rs"), b"new tool")
                .await
                .unwrap();
            Err(crate::error::RegistryError::message(
                "dependency install failed",
            ))
        })
        .await;

        assert!(result.is_err());
        assert!(result.unwrap_err().rollback.restored);
        let files = io.files();
        assert_eq!(
            files.get(&app_root.join("Cargo.toml")).map(Vec::as_slice),
            Some(&b"original"[..])
        );
        assert!(!files.contains_key(&app_root.join("tools/billing_refund.rs")));
    }
}
