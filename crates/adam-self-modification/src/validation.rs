//! Proposal validation: `cargo check --offline` inside the toolchain-equipped sandbox template.
//!
//! eve has no file for this. Its deployed flow validates a proposal only structurally (the
//! change-set rules in [`crate::proposal`]) and leaves type checking to the repository's own CI
//! after the draft pull request opens. adam's plan pulls that forward: an agent crate is compiled
//! Rust, so a proposal that does not compile is worthless, and the sandbox template already
//! carries a toolchain. The outcome shapes mirror eve's other terminal outcomes — a completed
//! result, or a failure carrying a model-safe message — so the publish tool can report it the
//! same way.
//!
//! The command runs in the same isolated environment the registry installer uses: no ambient
//! environment, a fixed `PATH`, `--offline` and `--locked`, so validation can neither reach the
//! network nor rewrite the lockfile the proposal is about to publish.

use adam_tools::shell_quote;
use serde::{Deserialize, Serialize};

use crate::SelfModificationError;
use crate::git::CommandSandbox;
use crate::git_workspace::{PreparedSelfModificationWorkspace, application_root};

/// `PATH` the validation command runs with.
pub const SAFE_PATH: &str = "/usr/local/cargo/bin:/usr/local/bin:/usr/bin:/bin";
/// `CARGO_HOME` inside the toolchain template.
pub const CARGO_HOME: &str = "/usr/local/cargo";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiagnosticLevel {
    Error,
    Warning,
    Note,
    Help,
}

impl DiagnosticLevel {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "error" | "error: internal compiler error" => Some(DiagnosticLevel::Error),
            "warning" => Some(DiagnosticLevel::Warning),
            "note" => Some(DiagnosticLevel::Note),
            "help" => Some(DiagnosticLevel::Help),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationDiagnostic {
    pub level: DiagnosticLevel,
    pub message: String,
    /// Repository-relative path of the primary span, when the diagnostic has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u64>,
}

/// The result of one validation run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SelfModificationValidation {
    /// `cargo check` succeeded. Warnings are reported but do not block publication.
    Passed { warnings: Vec<ValidationDiagnostic> },
    /// `cargo check` failed. The errors are the model's only feedback: raw child output is never
    /// relayed, exactly as the registry installer refuses to relay it.
    Failed {
        exit_code: i32,
        errors: Vec<ValidationDiagnostic>,
        message: String,
    },
}

impl SelfModificationValidation {
    pub fn passed(&self) -> bool {
        matches!(self, SelfModificationValidation::Passed { .. })
    }
}

/// The command the validation step runs, exposed so the sandbox template can be probed with the
/// same argv.
pub fn validation_command(application_root: &str) -> String {
    let manifest = shell_quote(&format!("{application_root}/Cargo.toml"));
    let check = format!(
        "cargo check --offline --locked --all-targets --message-format=json --manifest-path {manifest}"
    );
    format!(
        "env -i HOME=/tmp/adam-selfmod-home PATH={SAFE_PATH} CARGO_HOME={CARGO_HOME} CARGO_NET_OFFLINE=true CI=1 sh -c {}",
        shell_quote(&format!("cd {} && {check}", shell_quote(application_root)))
    )
}

/// Runs `cargo check --offline` over the proposal checkout.
pub async fn validate_self_modification_workspace(
    sandbox: &dyn CommandSandbox,
    workspace: &PreparedSelfModificationWorkspace,
) -> Result<SelfModificationValidation, SelfModificationError> {
    let root = application_root(&workspace.repository_path, &workspace.directory);
    let result = sandbox
        .run(validation_command(&root))
        .await
        .map_err(|error| SelfModificationError::new(error.to_string()))?;
    let diagnostics = parse_cargo_diagnostics(&result.stdout);
    if result.exit_code == 0 {
        return Ok(SelfModificationValidation::Passed {
            warnings: diagnostics
                .into_iter()
                .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Warning)
                .collect(),
        });
    }
    let errors: Vec<ValidationDiagnostic> = diagnostics
        .into_iter()
        .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
        .collect();
    let message = if errors.is_empty() {
        "The proposal did not pass `cargo check --offline`. No compiler diagnostics were reported; re-read the changed files and try again.".to_string()
    } else {
        format!(
            "The proposal did not pass `cargo check --offline`: {}.",
            errors
                .iter()
                .map(|diagnostic| match (&diagnostic.path, diagnostic.line) {
                    (Some(path), Some(line)) => format!("{path}:{line}: {}", diagnostic.message),
                    (Some(path), None) => format!("{path}: {}", diagnostic.message),
                    _ => diagnostic.message.clone(),
                })
                .collect::<Vec<_>>()
                .join("; ")
        )
    };
    Ok(SelfModificationValidation::Failed {
        exit_code: result.exit_code,
        errors,
        message,
    })
}

/// Reads cargo's `--message-format=json` stream. Unreadable lines are skipped rather than failing
/// the run: cargo owns the format and may carry fields this version predates.
pub fn parse_cargo_diagnostics(output: &str) -> Vec<ValidationDiagnostic> {
    let mut diagnostics = Vec::new();
    for line in output.lines() {
        let line = line.trim();
        if !line.starts_with('{') {
            continue;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if value.get("reason").and_then(|reason| reason.as_str()) != Some("compiler-message") {
            continue;
        }
        let Some(message) = value.get("message") else {
            continue;
        };
        let Some(level) = message
            .get("level")
            .and_then(|level| level.as_str())
            .and_then(DiagnosticLevel::parse)
        else {
            continue;
        };
        let text = message
            .get("message")
            .and_then(|text| text.as_str())
            .unwrap_or_default()
            .to_string();
        let primary = message
            .get("spans")
            .and_then(|spans| spans.as_array())
            .and_then(|spans| {
                spans.iter().find(|span| {
                    span.get("is_primary").and_then(|value| value.as_bool()) == Some(true)
                })
            });
        diagnostics.push(ValidationDiagnostic {
            level,
            message: text,
            path: primary
                .and_then(|span| span.get("file_name"))
                .and_then(|value| value.as_str())
                .map(str::to_string),
            line: primary
                .and_then(|span| span.get("line_start"))
                .and_then(serde_json::Value::as_u64),
        });
    }
    diagnostics
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git::test_support::{FakeSandbox, ok};
    use crate::proposal::test_support::workspace;
    use adam_definitions::sandbox::SandboxCommandResult;

    const ERROR_LINE: &str = r#"{"reason":"compiler-message","message":{"level":"error","message":"cannot find value `x` in this scope","spans":[{"is_primary":true,"file_name":"agent/tools/weather.rs","line_start":12}]}}"#;
    const WARNING_LINE: &str = r#"{"reason":"compiler-message","message":{"level":"warning","message":"unused variable: `y`","spans":[{"is_primary":true,"file_name":"agent/tools/weather.rs","line_start":4}]}}"#;

    #[test]
    fn runs_cargo_check_offline_in_an_isolated_environment() {
        let command = validation_command("/workspace/repository/apps/weather");
        assert!(
            command.contains("cargo check --offline --locked"),
            "{command}"
        );
        assert!(command.contains("env -i"), "{command}");
        assert!(command.contains("CARGO_NET_OFFLINE=true"), "{command}");
        // The whole `sh -c` argument is single-quoted once more, so the inner quotes are escaped.
        assert!(command.contains("--manifest-path"), "{command}");
        assert!(
            command.contains("/workspace/repository/apps/weather/Cargo.toml"),
            "{command}"
        );
    }

    #[tokio::test]
    async fn passes_a_proposal_that_compiles() {
        let sandbox = FakeSandbox::new(|_| ok(WARNING_LINE));
        let validation = validate_self_modification_workspace(&sandbox, &workspace())
            .await
            .unwrap();
        assert!(validation.passed());
        let SelfModificationValidation::Passed { warnings } = validation else {
            unreachable!()
        };
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].message, "unused variable: `y`");
    }

    #[tokio::test]
    async fn reports_compiler_errors_without_relaying_raw_output() {
        let sandbox = FakeSandbox::new(|_| SandboxCommandResult {
            exit_code: 101,
            stdout: format!("{WARNING_LINE}\n{ERROR_LINE}\n"),
            stderr: "secret-child-output".to_string(),
        });
        let validation = validate_self_modification_workspace(&sandbox, &workspace())
            .await
            .unwrap();
        let SelfModificationValidation::Failed {
            exit_code,
            errors,
            message,
        } = validation
        else {
            panic!("expected a failed validation");
        };
        assert_eq!(exit_code, 101);
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].path.as_deref(), Some("agent/tools/weather.rs"));
        assert_eq!(errors[0].line, Some(12));
        assert!(message.contains("agent/tools/weather.rs:12"), "{message}");
        assert!(!message.contains("secret-child-output"), "{message}");
    }

    #[tokio::test]
    async fn reports_a_failure_with_no_diagnostics() {
        let sandbox = FakeSandbox::new(|_| SandboxCommandResult {
            exit_code: 1,
            stdout: "not json\n".to_string(),
            stderr: String::new(),
        });
        let validation = validate_self_modification_workspace(&sandbox, &workspace())
            .await
            .unwrap();
        let SelfModificationValidation::Failed {
            errors, message, ..
        } = validation
        else {
            panic!("expected a failed validation");
        };
        assert!(errors.is_empty());
        assert!(message.contains("No compiler diagnostics"), "{message}");
    }

    #[test]
    fn skips_unreadable_cargo_lines() {
        assert!(parse_cargo_diagnostics("not json\n{broken\n").is_empty());
        assert_eq!(
            parse_cargo_diagnostics(&format!(
                "{}\n{ERROR_LINE}",
                r#"{"reason":"compiler-artifact"}"#
            ))
            .len(),
            1
        );
    }
}
