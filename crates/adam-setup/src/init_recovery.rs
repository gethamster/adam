//! Cleanup semantics for a failed `adam init` (eve `cli/commands/init-recovery.ts`).
//!
//! A fresh scaffold target gets a `failure_policy` from
//! [`crate::scaffold::resolve_init_target`]-equivalent target resolution in
//! `adam-cli`: `Clear` for a directory that already had some environment-only
//! entries (`.git`, `.gitignore`, ...) worth preserving, `Remove` for a
//! directory `adam init` created outright. Adding an agent to an *existing*
//! crate never deletes anything, so its policy is `Preserve`.

use std::path::Path;

/// How `adam init` cleans up its target directory when scaffolding or
/// dependency installation fails (eve's `InitFailurePolicy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitFailurePolicy {
    /// Remove everything except `preserved_entries` (the directory pre-existed
    /// with only environment-only entries in it).
    Clear,
    /// Leave the target alone; the caller already had a project there.
    Preserve,
    /// Remove the whole target directory (`adam init` created it fresh).
    Remove,
}

/// Cleans up a failed fresh-init target. Returns whether cleanup succeeded.
///
/// `policy` is never [`InitFailurePolicy::Preserve`] here, the same way
/// eve's `cleanupFreshInitTarget` types it as `Exclude<InitFailurePolicy,
/// "preserve">` — a `Preserve` target is never handed to this function.
pub async fn cleanup_fresh_init_target(
    project_path: &Path,
    policy: InitFailurePolicy,
    preserved_entries: &[String],
) -> bool {
    debug_assert!(!matches!(policy, InitFailurePolicy::Preserve));
    let outcome: std::io::Result<()> = async {
        match policy {
            InitFailurePolicy::Remove => match tokio::fs::remove_dir_all(project_path).await {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            },
            InitFailurePolicy::Clear => {
                let preserved: std::collections::HashSet<&str> =
                    preserved_entries.iter().map(String::as_str).collect();
                let mut entries = tokio::fs::read_dir(project_path).await?;
                while let Some(entry) = entries.next_entry().await? {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if preserved.contains(name.as_ref()) {
                        continue;
                    }
                    let entry_path = entry.path();
                    let file_type = entry.file_type().await?;
                    let removal = if file_type.is_dir() {
                        tokio::fs::remove_dir_all(&entry_path).await
                    } else {
                        tokio::fs::remove_file(&entry_path).await
                    };
                    match removal {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(())
            }
            InitFailurePolicy::Preserve => Ok(()),
        }
    }
    .await;
    outcome.is_ok()
}

/// A note appended to a failure message when an ancestor Cargo workspace's
/// manifest may have been mutated before the failure (eve's
/// `workspaceFailureNote`).
pub fn workspace_failure_note(workspace_member: bool) -> &'static str {
    if workspace_member {
        "\n\nShared workspace files may have changed. Review your workspace changes before committing."
    } else {
        ""
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn write(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.unwrap();
        }
        tokio::fs::write(path, contents).await.unwrap();
    }

    #[tokio::test]
    async fn remove_deletes_the_whole_target_directory() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("fresh-agent");
        write(&target.join("Cargo.toml"), "[package]").await;
        assert!(cleanup_fresh_init_target(&target, InitFailurePolicy::Remove, &[]).await);
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn remove_on_a_missing_directory_still_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("never-created");
        assert!(cleanup_fresh_init_target(&target, InitFailurePolicy::Remove, &[]).await);
    }

    #[tokio::test]
    async fn clear_removes_everything_except_preserved_entries() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("agent");
        write(&target.join("Cargo.toml"), "[package]").await;
        write(&target.join("agent/agent.rs"), "adam::agent! {}").await;
        write(&target.join(".gitignore"), "target\n").await;
        assert!(
            cleanup_fresh_init_target(
                &target,
                InitFailurePolicy::Clear,
                &[".gitignore".to_string()],
            )
            .await
        );
        assert!(target.join(".gitignore").exists());
        assert!(!target.join("Cargo.toml").exists());
        assert!(!target.join("agent").exists());
    }

    #[test]
    fn workspace_failure_note_only_appears_for_a_workspace_member() {
        assert_eq!(workspace_failure_note(false), "");
        assert!(workspace_failure_note(true).contains("Shared workspace files"));
    }
}
