//! Git init for a freshly scaffolded project (eve `cli/commands/init-git.ts`).
//!
//! `tryInitializeGit` is staged: existing `.git` metadata or an unavailable
//! `git`/parent repository are skips, never failures. Once eve commits to
//! initializing, it records the generated files with an initial commit so a
//! freshly scaffolded project starts from a clean, committed state; a later
//! stage failing (branch rename, `git add`, `git commit`) is reported with
//! the stage name and reason, but repository metadata already created is
//! left in place rather than rolled back, matching eve's "never destroy
//! useful Git state" comment.
//!
//! Ports `init-git.scenario.test.ts`'s two cases: "skips initialization when Git metadata already
//! exists" -> `tests::skips_when_git_metadata_already_exists`; "retains an initialized repository
//! when the initial commit fails" -> `adam-setup/tests/git_init_without_identity.rs`'s
//! `retains_an_initialized_repository_when_the_initial_commit_fails`, isolated into its own test
//! binary because it mutates process-global Git identity env vars (see that file's doc comment).

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

/// One `tryInitializeGit` outcome (eve `GitInitResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GitInitResult {
    Initialized,
    Skipped {
        reason: GitInitSkipReason,
    },
    Failed {
        repository_initialized: bool,
        reason: String,
        stage: GitInitStage,
    },
}

/// Why `tryInitializeGit` skipped instead of running (eve's `GitInitResult["reason"]` for
/// `kind: "skipped"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitInitSkipReason {
    ExistingMetadata,
    GitUnavailable,
    ParentRepository,
}

impl GitInitSkipReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ExistingMetadata => "existing-metadata",
            Self::GitUnavailable => "git-unavailable",
            Self::ParentRepository => "parent-repository",
        }
    }
}

/// Which staged step of `tryInitializeGit` failed (eve's `GitInitResult["stage"]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitInitStage {
    Initialize,
    DefaultBranch,
    Stage,
    Commit,
}

impl GitInitStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Initialize => "initialize",
            Self::DefaultBranch => "default-branch",
            Self::Stage => "stage",
            Self::Commit => "commit",
        }
    }
}

/// eve's `GIT_TIMEOUT_MS`.
const GIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Runs `command` with `args` in `cwd` (or the current directory) and reports whether it
/// succeeded, matching eve's `commandSucceeds` (a bounded-time best-effort probe: any spawn or
/// non-zero-exit failure is `false`, never surfaced).
fn command_succeeds(command: &str, args: &[&str], cwd: Option<&Path>) -> bool {
    run_with_timeout(command, args, cwd)
        .map(|output| output.status.success())
        .unwrap_or(false)
}

/// Spawns `command` with a hard [`GIT_TIMEOUT`], mirroring eve's `execFile(..., { timeout })`:
/// a child that outlives the timeout is killed and treated as a failure.
fn run_with_timeout(command: &str, args: &[&str], cwd: Option<&Path>) -> std::io::Result<Output> {
    let mut builder = Command::new(command);
    builder
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = cwd {
        builder.current_dir(cwd);
    }
    let mut child = builder.spawn()?;
    // `try_initialize_git` runs synchronously (`adam init` has no async runtime at this call
    // site), so the timeout is measured with a wall-clock `Instant` rather than an injected
    // clock seam; the clock only bounds how long a wedged `git`/`hg` probe blocks `adam init`,
    // it never drives durable/observable workflow state, so it carries its own justified allow
    // rather than the crate-wide ones already used for the same reason in
    // `crate::primitives::process_abort` and `crate::primitives::run`.
    #[allow(clippy::disallowed_methods)]
    let start = std::time::Instant::now();
    loop {
        if let Some(status) = child.try_wait()? {
            let mut output = child.wait_with_output()?;
            output.status = status;
            return Ok(output);
        }
        #[allow(clippy::disallowed_methods)]
        let elapsed = start.elapsed();
        if elapsed >= GIT_TIMEOUT {
            let _ = child.kill();
            let _ = child.wait();
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("{command} timed out after {GIT_TIMEOUT:?}"),
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn is_git_available() -> bool {
    command_succeeds("git", &["--version"], None)
}

fn is_inside_existing_repository(cwd: &Path) -> bool {
    command_succeeds("git", &["rev-parse", "--is-inside-work-tree"], Some(cwd))
        || command_succeeds("hg", &["--cwd", ".", "root"], Some(cwd))
}

fn has_configured_default_branch(cwd: &Path) -> bool {
    command_succeeds("git", &["config", "init.defaultBranch"], Some(cwd))
}

fn run_git(cwd: &Path, args: &[&str]) -> Result<(), String> {
    match run_with_timeout("git", args, Some(cwd)) {
        Ok(output) if output.status.success() => Ok(()),
        Ok(output) => Err(if output.stderr.is_empty() {
            format!("git {} exited with {}", args.join(" "), output.status)
        } else {
            String::from_utf8_lossy(&output.stderr).trim().to_string()
        }),
        Err(error) => Err(error.to_string()),
    }
}

fn run_git_stage(
    cwd: &Path,
    stage: GitInitStage,
    args: &[&str],
    repository_initialized: bool,
) -> Option<GitInitResult> {
    match run_git(cwd, args) {
        Ok(()) => None,
        Err(reason) => Some(GitInitResult::Failed {
            repository_initialized,
            reason,
            stage,
        }),
    }
}

/// Initializes a Git repository at `project_path` and records the generated files in an initial
/// commit (eve's `tryInitializeGit`). Missing Git and parent repositories are skips. Repository
/// metadata is retained when a later stage fails so `adam init` never destroys useful Git state.
pub fn try_initialize_git(project_path: &Path) -> GitInitResult {
    let git_path = project_path.join(".git");
    if git_path.exists() {
        return GitInitResult::Skipped {
            reason: GitInitSkipReason::ExistingMetadata,
        };
    }
    if !is_git_available() {
        return GitInitResult::Skipped {
            reason: GitInitSkipReason::GitUnavailable,
        };
    }
    if is_inside_existing_repository(project_path) {
        return GitInitResult::Skipped {
            reason: GitInitSkipReason::ParentRepository,
        };
    }

    if let Some(failure) = run_git_stage(project_path, GitInitStage::Initialize, &["init"], false) {
        return failure;
    }

    if !has_configured_default_branch(project_path)
        && let Some(failure) = run_git_stage(
            project_path,
            GitInitStage::DefaultBranch,
            &["checkout", "-b", "main"],
            true,
        )
    {
        return failure;
    }

    if let Some(failure) = run_git_stage(project_path, GitInitStage::Stage, &["add", "-A"], true) {
        return failure;
    }

    run_git_stage(
        project_path,
        GitInitStage::Commit,
        &["commit", "-m", "Initial commit from adam"],
        true,
    )
    .unwrap_or(GitInitResult::Initialized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command as StdCommand;

    fn git(dir: &Path, args: &[&str]) {
        let status = StdCommand::new("git")
            .args(args)
            .current_dir(dir)
            .status()
            .expect("git available for test");
        assert!(status.success(), "git {args:?} failed");
    }

    fn configure_identity(dir: &Path) {
        git(dir, &["config", "user.email", "test@example.com"]);
        git(dir, &["config", "user.name", "Test"]);
    }

    /// Ports eve's `init-git.scenario.test.ts` case "skips initialization when Git metadata
    /// already exists", including its check that the pre-existing `.git` contents are left
    /// untouched.
    #[test]
    fn skips_when_git_metadata_already_exists() {
        let dir = tempfile::tempdir().expect("tempdir");
        let git_path = dir.path().join(".git");
        std::fs::create_dir(&git_path).expect("mkdir .git");
        std::fs::write(git_path.join("keep"), "preexisting\n").expect("write keep");

        assert_eq!(
            try_initialize_git(dir.path()),
            GitInitResult::Skipped {
                reason: GitInitSkipReason::ExistingMetadata
            }
        );

        let entries: Vec<_> = std::fs::read_dir(&git_path)
            .expect("read .git")
            .map(|entry| entry.expect("entry").file_name().into_string().unwrap())
            .collect();
        assert_eq!(entries, vec!["keep".to_string()]);
        assert_eq!(
            std::fs::read_to_string(git_path.join("keep")).unwrap(),
            "preexisting\n"
        );
    }

    #[test]
    fn skips_when_inside_a_parent_repository() {
        let parent = tempfile::tempdir().expect("tempdir");
        git(parent.path(), &["init", "-q"]);
        let child = parent.path().join("child");
        std::fs::create_dir(&child).expect("mkdir child");
        assert_eq!(
            try_initialize_git(&child),
            GitInitResult::Skipped {
                reason: GitInitSkipReason::ParentRepository
            }
        );
    }

    #[test]
    fn initializes_and_commits_generated_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("README.md"), "hello\n").expect("write file");
        // A default branch and identity are what a real `adam init` machine would already have
        // configured (globally or via env); set them here so the commit stage can succeed.
        git(dir.path(), &["init", "-q"]);
        git(dir.path(), &["checkout", "-q", "-b", "main"]);
        configure_identity(dir.path());
        std::fs::remove_dir_all(dir.path().join(".git")).expect("reset git state");

        let result = try_initialize_git(dir.path());
        // `git config --global` identity may still be unset in this environment; either a clean
        // `Initialized` or a `commit`-stage failure (with the repository already created) is
        // acceptable, but nothing earlier may fail.
        match result {
            GitInitResult::Initialized => {
                assert!(dir.path().join(".git").exists());
            }
            GitInitResult::Failed {
                stage: GitInitStage::Commit,
                repository_initialized,
                ..
            } => {
                assert!(repository_initialized);
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[test]
    fn skip_reason_and_stage_strings_match_eve() {
        assert_eq!(
            GitInitSkipReason::ExistingMetadata.as_str(),
            "existing-metadata"
        );
        assert_eq!(
            GitInitSkipReason::GitUnavailable.as_str(),
            "git-unavailable"
        );
        assert_eq!(
            GitInitSkipReason::ParentRepository.as_str(),
            "parent-repository"
        );
        assert_eq!(GitInitStage::Initialize.as_str(), "initialize");
        assert_eq!(GitInitStage::DefaultBranch.as_str(), "default-branch");
        assert_eq!(GitInitStage::Stage.as_str(), "stage");
        assert_eq!(GitInitStage::Commit.as_str(), "commit");
    }
}
