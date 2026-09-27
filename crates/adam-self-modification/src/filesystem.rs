//! The local (dev) sandbox filesystem layout (`self-modification/filesystem.ts`).
//!
//! eve composes a `just-bash` `MountableFs` from a `ReadWriteFs` over `agent/` and three
//! `OverlayFs` read-only mounts. adam's dependency-free shell backend (`adam-sandbox-shell`) has
//! no overlay/mount filesystem — decision 10 deliberately scoped it to a jailed real directory —
//! and this crate may not depend on it in any case (check-deps keeps the self-modification slice
//! off the backend crates). So the layout is *data* here: [`self_modification_filesystem_layout`]
//! describes the four mounts, [`create_self_modification_filesystem`] creates the host
//! directories eve creates, and [`SelfModificationFilesystemLayout::mount_command`] materializes
//! the layout inside a session with the same `ln -s` mechanism the deployed path already uses for
//! `/source`. A backend that grows a real mount table can consume the same data instead.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::BoxFuture;
use adam_definitions::sandbox::{SandboxReadTextFileOptions, SandboxSession};
use adam_tools::shell_quote;

use crate::git::SandboxSessionSurface;

/// Where the authored agent directory is mounted in every mode.
pub const SOURCE_MOUNT: &str = "/source";
pub const TRACES_MOUNT: &str = "/traces";
pub const LOGS_MOUNT: &str = "/logs";
/// eve's `/eve-docs`.
pub const DOCS_MOUNT: &str = "/adam-docs";

/// eve's `.eve/traces/v1`.
pub const TRACES_ROOT: &str = ".adam/traces/v1";
/// eve's `.eve/logs`.
pub const LOGS_ROOT: &str = ".adam/logs";
/// eve reads its docs from `node_modules/eve/docs`; a Rust agent crate has no `node_modules`, so
/// `adam dev` materializes the framework docs here.
pub const DOCS_ROOT: &str = ".adam/docs";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelfModificationMount {
    pub mount_point: &'static str,
    pub host_path: PathBuf,
    pub read_only: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelfModificationFilesystemLayout {
    pub mounts: Vec<SelfModificationMount>,
}

impl SelfModificationFilesystemLayout {
    pub fn get(&self, mount_point: &str) -> Option<&SelfModificationMount> {
        self.mounts
            .iter()
            .find(|mount| mount.mount_point == mount_point)
    }

    /// The shell command that materializes the layout inside a session: every mount point becomes
    /// a symlink to its host directory. Read-only mounts are enforced by the backend's own
    /// filesystem permissions, exactly as eve's `OverlayFs { readOnly: true }` is.
    pub fn mount_command(&self) -> String {
        let mut parts = Vec::new();
        for mount in &self.mounts {
            let host = shell_quote(&mount.host_path.to_string_lossy());
            let point = shell_quote(mount.mount_point);
            parts.push(format!("mkdir -p {host}"));
            parts.push(format!("rm -rf {point}"));
            parts.push(format!("ln -s {host} {point}"));
        }
        parts.join(" && ")
    }
}

/// The four mounts eve composes, as data.
pub fn self_modification_filesystem_layout(app_root: &Path) -> SelfModificationFilesystemLayout {
    SelfModificationFilesystemLayout {
        mounts: vec![
            SelfModificationMount {
                mount_point: SOURCE_MOUNT,
                host_path: app_root.join("agent"),
                read_only: false,
            },
            SelfModificationMount {
                mount_point: TRACES_MOUNT,
                host_path: app_root.join(TRACES_ROOT),
                read_only: true,
            },
            SelfModificationMount {
                mount_point: LOGS_MOUNT,
                host_path: app_root.join(LOGS_ROOT),
                read_only: true,
            },
            SelfModificationMount {
                mount_point: DOCS_MOUNT,
                host_path: app_root.join(DOCS_ROOT),
                read_only: true,
            },
        ],
    }
}

/// Creates the host directories the layout mounts (eve's `mkdir` preamble) and returns it. Empty
/// trace and log directories are mounted rather than omitted, so `/traces` and `/logs` always
/// exist for the model.
pub async fn create_self_modification_filesystem(
    app_root: &Path,
) -> std::io::Result<SelfModificationFilesystemLayout> {
    let layout = self_modification_filesystem_layout(app_root);
    for mount in &layout.mounts {
        tokio::fs::create_dir_all(&mount.host_path).await?;
    }
    Ok(layout)
}

/// eve's `Pick<SandboxSession, "resolvePath" | "readTextFile" | "writeTextFile">`: the file
/// surface `edit_file` and `search_registry` program against.
pub trait SourceFileSandbox: Send + Sync {
    fn resolve_path(&self, path: &str) -> String;
    fn read_text_file(&self, path: &str) -> BoxFuture<'_, Result<Option<String>, BoxError>>;
    fn write_text_file(&self, path: &str, content: String) -> BoxFuture<'_, Result<(), BoxError>>;
}

impl SourceFileSandbox for SandboxSessionSurface {
    fn resolve_path(&self, path: &str) -> String {
        SandboxSession::resolve_path(self.session().as_ref(), path)
    }

    fn read_text_file(&self, path: &str) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        SandboxSession::read_text_file(
            self.session().as_ref(),
            SandboxReadTextFileOptions {
                path: path.to_string(),
                ..Default::default()
            },
        )
    }

    fn write_text_file(&self, path: &str, content: String) -> BoxFuture<'_, Result<(), BoxError>> {
        SandboxSession::write_text_file(self.session().as_ref(), path, content)
    }
}

impl SourceFileSandbox for Arc<dyn SandboxSession> {
    fn resolve_path(&self, path: &str) -> String {
        SandboxSession::resolve_path(self.as_ref(), path)
    }

    fn read_text_file(&self, path: &str) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        SandboxSession::read_text_file(
            self.as_ref(),
            SandboxReadTextFileOptions {
                path: path.to_string(),
                ..Default::default()
            },
        )
    }

    fn write_text_file(&self, path: &str, content: String) -> BoxFuture<'_, Result<(), BoxError>> {
        SandboxSession::write_text_file(self.as_ref(), path, content)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Covers both cases of eve's retired `self-modification/sandbox.integration.test.ts`
    /// (removed in commit `aceb298c`, "fix(eve): scope local self-modification to dev host
    /// facilities (#3590)"): "mounts authored source read-write and traces, logs, and eve docs
    /// read-only" and "mounts empty trace and log directories when nothing has been captured".
    /// eve asserts read-only enforcement by attempting a write through its in-memory `just-bash`
    /// filesystem; adam has no such layer to assert against here — the mounts are ordinary
    /// symlinks and read-only enforcement is delegated to the backend's real filesystem
    /// permissions (decision 10), so this test only asserts the layout itself.
    #[tokio::test]
    async fn mounts_authored_source_read_write_and_traces_logs_and_docs_read_only() {
        let app_root = tempfile::tempdir().unwrap();
        let layout = create_self_modification_filesystem(app_root.path())
            .await
            .unwrap();

        let source = layout.get(SOURCE_MOUNT).unwrap();
        assert_eq!(source.host_path, app_root.path().join("agent"));
        assert!(!source.read_only);
        for mount_point in [TRACES_MOUNT, LOGS_MOUNT, DOCS_MOUNT] {
            let mount = layout.get(mount_point).unwrap();
            assert!(mount.read_only, "{mount_point} must be read-only");
            assert!(
                mount.host_path.is_dir(),
                "{mount_point} must be created even when nothing has been captured"
            );
        }
    }

    #[test]
    fn materializes_every_mount_point_as_a_symlink() {
        let layout = self_modification_filesystem_layout(Path::new("/app"));
        let command = layout.mount_command();
        assert!(
            command.contains("ln -s '/app/agent' '/source'"),
            "{command}"
        );
        assert!(
            command.contains("ln -s '/app/.adam/traces/v1' '/traces'"),
            "{command}"
        );
        assert!(
            command.contains("ln -s '/app/.adam/logs' '/logs'"),
            "{command}"
        );
        assert!(
            command.contains("ln -s '/app/.adam/docs' '/adam-docs'"),
            "{command}"
        );
    }
}
