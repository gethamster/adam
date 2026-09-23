//! `codegen` — the Rust emitter that replaces eve's TypeScript scaffold
//! (`setup/scaffold/update/{connections,channels}.ts`).
//!
//! eve's integration setups scaffold TypeScript (`agent/channels/slack.ts`,
//! `agent/connections/linear.ts`) directly against the filesystem, tracking
//! created/overwritten/skipped per file. adam emits Rust from `minijinja`
//! templates under `templates/`: [`connections::render_connection`] and
//! [`channels::render_channel`] are pure string renderers, and
//! [`write_rendered_file`] is the one idempotent filesystem operation both
//! integration `setup.rs` modules call, reporting an overwrite exactly as eve's
//! `reportOverwrittenFiles` does.

pub mod channels;
pub mod connections;

pub use channels::{ChannelCodegen, ChannelField, render_channel};
pub use connections::{
    ConnectionAuthCodegen, ConnectionCodegen, HeaderValueCodegen, render_connection,
};

use std::path::{Path, PathBuf};

use crate::SetupResult;
use crate::error::SetupError;

/// What writing one generated file actually did (eve's `ConnectionMutationAction` /
/// `ChannelMutationAction`, unified: both surfaces report the same three outcomes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    Created,
    /// The file existed and `force` was set, so it was replaced.
    Overwritten,
    /// The file existed and `force` was not set, so nothing was written.
    Skipped,
}

/// Result of [`write_rendered_file`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenFile {
    pub path: PathBuf,
    pub action: WriteOutcome,
}

/// Writes `contents` to `project_root/relative_path`, idempotently: a missing file is created, an
/// existing one is left alone unless `force` is set, in which case it is reported overwritten
/// (eve's `writeTextFile(filePath, contents, { force })` plus the created/overwritten/skipped
/// bookkeeping `ensureConnection`/`ensureChannel` return per file).
pub fn write_rendered_file(
    project_root: &Path,
    relative_path: &str,
    contents: &str,
    force: bool,
) -> SetupResult<WrittenFile> {
    let path = project_root.join(relative_path);
    let existed = path
        .try_exists()
        .map_err(|error| SetupError::io(format!("checking {}", path.display()), error))?;
    if existed && !force {
        return Ok(WrittenFile {
            path,
            action: WriteOutcome::Skipped,
        });
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| SetupError::io(format!("creating {}", parent.display()), error))?;
    }
    std::fs::write(&path, contents)
        .map_err(|error| SetupError::io(format!("writing {}", path.display()), error))?;
    Ok(WrittenFile {
        path,
        action: if existed {
            WriteOutcome::Overwritten
        } else {
            WriteOutcome::Created
        },
    })
}

/// Reports every overwritten file in `results` through a setup log (eve
/// `reportOverwrittenFiles`, generalized from one file list to whichever files
/// [`write_rendered_file`] reported overwritten).
pub fn report_overwritten(log: &dyn crate::prompter::PrompterLog, results: &[WrittenFile]) {
    let overwritten: Vec<String> = results
        .iter()
        .filter(|result| result.action == WriteOutcome::Overwritten)
        .map(|result| result.path.display().to_string())
        .collect();
    crate::integrations::shared::scaffold::report_overwritten_files(log, &overwritten);
}

/// Adds `crate_name` to `app_root/Cargo.toml`'s `[dependencies]` when it is missing, from the same
/// source as the crate's `adam` dependency (a git tag, or a sibling path in a local checkout). A
/// scaffolded channel module names its provider crate (`adam_channel_slack::..`), so the agent
/// crate has to depend on it for the module to compile. Returns whether the manifest changed; a
/// missing manifest is left alone.
pub fn ensure_provider_dependency(app_root: &Path, crate_name: &str) -> SetupResult<bool> {
    let manifest = app_root.join("Cargo.toml");
    let source = match std::fs::read_to_string(&manifest) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(SetupError::io(
                format!("reading {}", manifest.display()),
                error,
            ));
        }
    };
    let updated = adam_registry::dependency_edit::add_dependencies(
        &source,
        &[adam_registry::dependency_edit::DependencySpec::parse(
            crate_name,
        )],
    )
    .map_err(|error| SetupError::message(format!("editing {}: {error}", manifest.display())))?;
    if updated == source {
        return Ok(false);
    }
    std::fs::write(&manifest, updated)
        .map_err(|error| SetupError::io(format!("writing {}", manifest.display()), error))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_a_missing_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let result =
            write_rendered_file(dir.path(), "agent/connections/linear.rs", "content", false)
                .expect("writes");
        assert_eq!(result.action, WriteOutcome::Created);
        assert_eq!(
            std::fs::read_to_string(&result.path).expect("read"),
            "content"
        );
    }

    #[test]
    fn skips_an_existing_file_without_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_rendered_file(dir.path(), "agent/connections/linear.rs", "one", false)
            .expect("writes");
        let result = write_rendered_file(dir.path(), "agent/connections/linear.rs", "two", false)
            .expect("writes");
        assert_eq!(result.action, WriteOutcome::Skipped);
        assert_eq!(
            std::fs::read_to_string(&result.path).expect("read"),
            "one",
            "a skipped write must not touch the file"
        );
    }

    #[test]
    fn overwrites_an_existing_file_with_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_rendered_file(dir.path(), "agent/connections/linear.rs", "one", false)
            .expect("writes");
        let result = write_rendered_file(dir.path(), "agent/connections/linear.rs", "two", true)
            .expect("writes");
        assert_eq!(result.action, WriteOutcome::Overwritten);
        assert_eq!(std::fs::read_to_string(&result.path).expect("read"), "two");
    }

    #[test]
    fn creates_parent_directories() {
        let dir = tempfile::tempdir().expect("tempdir");
        let result = write_rendered_file(dir.path(), "agent/channels/slack.rs", "content", false)
            .expect("writes");
        assert!(result.path.parent().expect("parent").is_dir());
    }

    #[test]
    fn reports_only_the_overwritten_files() {
        struct RecordingLog(std::sync::Mutex<Vec<String>>);
        impl crate::prompter::PrompterLog for RecordingLog {
            fn message(&self, _text: &str) {}
            fn info(&self, _text: &str) {}
            fn success(&self, _text: &str) {}
            fn warning(&self, text: &str) {
                self.0.lock().unwrap().push(text.to_string());
            }
            fn error(&self, _text: &str) {}
            fn command_output(&self, _text: &str) {}
        }

        let log = RecordingLog(std::sync::Mutex::new(Vec::new()));
        let results = vec![
            WrittenFile {
                path: PathBuf::from("agent/connections/linear.rs"),
                action: WriteOutcome::Created,
            },
            WrittenFile {
                path: PathBuf::from("agent/channels/slack.rs"),
                action: WriteOutcome::Overwritten,
            },
        ];
        report_overwritten(&log, &results);
        let warnings = log.0.lock().unwrap();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("agent/channels/slack.rs"));
    }

    #[test]
    fn adds_a_provider_dependency_from_the_adam_source_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("Cargo.toml");
        std::fs::write(
            &manifest,
            "[package]\nname = \"a\"\n\n[dependencies]\nadam = { path = \"/checkout/crates/adam\" }\n",
        )
        .expect("write");
        assert!(ensure_provider_dependency(dir.path(), "adam-channel-slack").expect("adds"));
        let written = std::fs::read_to_string(&manifest).expect("read");
        assert!(
            written.contains(
                "adam-channel-slack = { path = \"/checkout/crates/adam-channel-slack\" }"
            ),
            "{written}"
        );
        assert!(!ensure_provider_dependency(dir.path(), "adam-channel-slack").expect("no-op"));
    }

    #[test]
    fn a_missing_manifest_is_left_alone() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(!ensure_provider_dependency(dir.path(), "adam-channel-slack").expect("no-op"));
    }
}
