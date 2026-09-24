//! Anonymous CLI telemetry identity (`cli/telemetry/identity.ts`).
//!
//! An installation id plus a per-installation salt; the project id is a salted SHA-256 of the
//! project's git remote (or `REPOSITORY_URL`, or the working directory), so no project name or
//! path ever leaves the machine.

use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use sha2::{Digest, Sha256};

const GIT_TIMEOUT: Duration = Duration::from_millis(1_000);

/// The persistent (or, in an ephemeral environment, in-memory) telemetry identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelemetryIdentity {
    pub installation_id: String,
    pub project_salt: String,
}

/// A fresh random identity.
pub fn create_telemetry_identity() -> TelemetryIdentity {
    TelemetryIdentity {
        installation_id: uuid::Uuid::new_v4().to_string(),
        project_salt: uuid::Uuid::new_v4().to_string(),
    }
}

/// CI runners and containers get a throwaway identity instead of persisting one.
pub fn is_ephemeral_telemetry_environment(env: &dyn Fn(&str) -> Option<String>) -> bool {
    env("CI").is_some_and(|value| !value.is_empty()) || Path::new("/.dockerenv").exists()
}

/// `sha256(projectSalt + value)`, hex-encoded.
pub fn hash_telemetry_project(identity: &TelemetryIdentity, value: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(identity.project_salt.as_bytes());
    hasher.update(value.as_bytes());
    hex::encode(hasher.finalize())
}

/// The salted project id for `cwd`: its git `origin` remote, else `repository_url`, else the
/// directory itself.
pub fn resolve_telemetry_project_id(
    identity: &TelemetryIdentity,
    cwd: &Path,
    repository_url: Option<String>,
) -> String {
    let source = git_remote(cwd)
        .or(repository_url)
        .unwrap_or_else(|| cwd.display().to_string());
    hash_telemetry_project(identity, &source)
}

fn git_remote(cwd: &Path) -> Option<String> {
    let child = Command::new("git")
        .args(["config", "--local", "--get", "remote.origin.url"])
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(child.wait_with_output());
    });
    let output = receiver.recv_timeout(GIT_TIMEOUT).ok()?.ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
    (!value.is_empty()).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> TelemetryIdentity {
        TelemetryIdentity {
            installation_id: "installation".into(),
            project_salt: "salt".into(),
        }
    }

    #[test]
    fn hashes_the_project_with_the_installation_salt() {
        let hash = hash_telemetry_project(&identity(), "git@example.com:acme/app.git");
        assert_eq!(hash.len(), 64);
        assert_eq!(
            hash,
            hash_telemetry_project(&identity(), "git@example.com:acme/app.git")
        );
    }

    #[test]
    fn falls_back_to_the_repository_url_then_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let with_url = resolve_telemetry_project_id(
            &identity(),
            dir.path(),
            Some("https://example.com/repo".into()),
        );
        assert_eq!(
            with_url,
            hash_telemetry_project(&identity(), "https://example.com/repo")
        );
        let without = resolve_telemetry_project_id(&identity(), dir.path(), None);
        assert_eq!(
            without,
            hash_telemetry_project(&identity(), &dir.path().display().to_string())
        );
    }

    #[test]
    fn treats_a_non_empty_ci_variable_as_ephemeral() {
        assert!(is_ephemeral_telemetry_environment(&|key| {
            (key == "CI").then(|| "true".to_string())
        }));
    }

    #[cfg(test)]
    mod eve_port_tests {
        //! Port of `cli/telemetry/identity.test.ts`.

        use std::process::Command;

        use super::*;

        /// "uses the repository environment variable before the working directory": a directory
        /// with no git remote falls back to the passed `repository_url` over its own path.
        #[test]
        fn uses_the_repository_environment_variable_before_the_working_directory() {
            let dir = tempfile::tempdir().unwrap();
            let project_id = resolve_telemetry_project_id(
                &identity(),
                dir.path(),
                Some("https://example.com/environment.git".into()),
            );
            assert_eq!(
                project_id,
                hash_telemetry_project(&identity(), "https://example.com/environment.git")
            );
        }

        /// "uses the working directory when no repository identifier is available": no git
        /// remote and no `repository_url` falls back to the working directory itself.
        #[test]
        fn uses_the_working_directory_when_no_repository_identifier_is_available() {
            let dir = tempfile::tempdir().unwrap();
            let project_id = resolve_telemetry_project_id(&identity(), dir.path(), None);
            assert_eq!(
                project_id,
                hash_telemetry_project(&identity(), &dir.path().display().to_string())
            );
        }

        /// "uses different hashes for different salts".
        #[test]
        fn uses_different_hashes_for_different_salts() {
            assert_ne!(
                hash_telemetry_project(&identity(), "project"),
                hash_telemetry_project(
                    &TelemetryIdentity {
                        project_salt: "other_salt".into(),
                        ..identity()
                    },
                    "project"
                )
            );
        }

        /// "uses the Git remote before environment and working-directory fallbacks":
        /// `git_remote` shells out for real, so this drives it against a real temp git repo with
        /// a configured `origin` remote, proving the remote wins over both `repository_url` and
        /// the directory path.
        #[test]
        fn uses_the_git_remote_before_environment_and_working_directory_fallbacks() {
            let dir = tempfile::tempdir().unwrap();
            let run = |args: &[&str]| {
                let status = Command::new("git")
                    .args(args)
                    .current_dir(dir.path())
                    .status()
                    .expect("run git");
                assert!(status.success(), "git {args:?} failed");
            };
            run(&["init", "--quiet"]);
            run(&[
                "remote",
                "add",
                "origin",
                "git@example.com:owner/project.git",
            ]);

            let project_id = resolve_telemetry_project_id(
                &identity(),
                dir.path(),
                Some("https://example.com/environment.git".into()),
            );

            assert_eq!(
                project_id,
                hash_telemetry_project(&identity(), "git@example.com:owner/project.git")
            );
            assert_ne!(project_id, "git@example.com:owner/project.git");
        }
    }
}
