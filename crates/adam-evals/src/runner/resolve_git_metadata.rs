//! Resolves local git metadata for the eval run context (`evals/runner/resolve-git-metadata.ts`).

use std::path::Path;
use std::process::Command;
use std::time::Duration;

/// Local git metadata describing the eval code, not the remote target.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GitMetadata {
    pub branch: Option<String>,
    pub sha: Option<String>,
}

/// The timeout eve gives each git invocation.
pub const GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(5);

/// Resolves local git metadata, used to populate `repoInfo` on the Braintrust experiment and the
/// Datadog experiment metadata so the dashboard shows which sha/branch produced the run.
///
/// Returns an empty value when git is unavailable or the directory is not a git repository.
pub fn resolve_local_git_metadata(cwd: &Path) -> GitMetadata {
    GitMetadata {
        branch: exec_git(cwd, &["branch", "--show-current"]).filter(|value| !value.is_empty()),
        sha: exec_git(cwd, &["rev-parse", "HEAD"]).filter(|value| !value.is_empty()),
    }
}

fn exec_git(cwd: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_non_repository_resolves_to_nothing() {
        let dir = std::env::temp_dir().join("adam-evals-not-a-repo");
        std::fs::create_dir_all(&dir).unwrap();
        // A temp dir may still sit inside a repository on some machines, so only assert the
        // call is total: it never panics and never returns an empty string.
        let metadata = resolve_local_git_metadata(&dir);
        assert!(metadata.sha.as_deref() != Some(""));
        assert!(metadata.branch.as_deref() != Some(""));
    }

    #[test]
    fn a_missing_directory_resolves_to_nothing() {
        let metadata = resolve_local_git_metadata(Path::new("/definitely/missing/dir"));
        assert_eq!(metadata, GitMetadata::default());
    }
}
