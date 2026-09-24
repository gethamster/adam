//! Ports of eve's `cli/commands/set.test.ts` (`cli/commands/set.ts`).
//!
//! eve mocks `changeAgentModelSettings` via an injected `SetCommandDependencies` and inspects the
//! mock's call args plus a captured logger. adam's [`adam_cli::set::run`] has no such seam — it
//! calls [`adam_cli::set::change_agent_model_settings`] directly and prints straight to
//! stdout/stderr — so every case here spawns the real `adam set` binary and asserts its
//! process-level stdout/stderr/exit code instead (a stronger check than eve's mock, but the same
//! behavior). This lives here rather than as a `#[cfg(test)]` module inside `src/set.rs` because
//! `CARGO_BIN_EXE_adam` is only defined for this crate's integration-test targets, not for its own
//! unit tests.
//!
//! eve's "reports source-change rejections as command failures" drives its mock with an
//! already-rejected outcome for an arbitrary `"unknown/model"` slug. adam's real
//! `validate_model_slug` (`src/init.rs`) accepts any `provider/model` shaped string — it only
//! rejects a slug with no `/` at all, or one starting with `chatgpt/` — so `"unknown/model"` would
//! not actually be rejected here; this uses `not-a-real-model` (no `/`) to reach the same
//! `Rejected` branch instead.

use std::path::Path;
use std::process::{Command, Output};

fn adam(cwd: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.current_dir(cwd);
    command.stdin(std::process::Stdio::null());
    command
}

fn run(cwd: &Path, args: &[&str]) -> Output {
    adam(cwd).args(args).output().expect("run adam")
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// A minimal adam project with no authored `reasoning` field, never built.
fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"weather\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("agent")).unwrap();
    std::fs::write(
        dir.path().join("agent/agent.rs"),
        "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n",
    )
    .unwrap();
    dir
}

/// Like [`project`], but the agent already authors a `reasoning` field — so a model-only change
/// or a reasoning removal has something to prove it left the model alone / removed the field.
fn project_with_reasoning() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"weather\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("agent")).unwrap();
    std::fs::write(
        dir.path().join("agent/agent.rs"),
        "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n    reasoning: \"low\",\n}\n",
    )
    .unwrap();
    dir
}

/// eve "updates the model and reasoning through one shared source change".
#[test]
fn updates_the_model_and_reasoning_through_one_shared_source_change() {
    let project = project();
    let output = run(
        project.path(),
        &[
            "set",
            "--model",
            "openai/gpt-5.6-sol",
            "--reasoning",
            "high",
        ],
    );
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        text(&output).contains(
            "Model settings updated: model openai/gpt-5.6-sol, reasoning high. Live on your next prompt."
        ),
        "{}",
        text(&output)
    );
    let agent = std::fs::read_to_string(project.path().join("agent/agent.rs")).unwrap();
    assert!(agent.contains("gpt-5.6-sol"), "{agent}");
    assert!(agent.contains("reasoning: \"high\""), "{agent}");
}

/// eve "updates reasoning without changing the model".
#[test]
fn updates_reasoning_without_changing_the_model() {
    let project = project();
    let output = run(project.path(), &["set", "--reasoning", "low"]);
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        text(&output).contains("Model settings updated: reasoning low. Live on your next prompt."),
        "{}",
        text(&output)
    );
    let agent = std::fs::read_to_string(project.path().join("agent/agent.rs")).unwrap();
    assert!(agent.contains("anthropic/claude-sonnet-5"), "{agent}");
    assert!(agent.contains("reasoning: \"low\""), "{agent}");
}

/// eve "updates the model without changing reasoning".
#[test]
fn updates_the_model_without_changing_reasoning() {
    let project = project_with_reasoning();
    let output = run(project.path(), &["set", "--model", "openai/gpt-5.6-sol"]);
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        text(&output).contains("Model changed to openai/gpt-5.6-sol. Live on your next prompt."),
        "{}",
        text(&output)
    );
    let agent = std::fs::read_to_string(project.path().join("agent/agent.rs")).unwrap();
    assert!(agent.contains("gpt-5.6-sol"), "{agent}");
    assert!(agent.contains("reasoning: \"low\""), "{agent}");
}

/// eve "removes authored reasoning for the provider default".
#[test]
fn removes_authored_reasoning_for_the_provider_default() {
    let project = project_with_reasoning();
    let output = run(project.path(), &["set", "--reasoning", "provider-default"]);
    assert!(output.status.success(), "{}", text(&output));
    let agent = std::fs::read_to_string(project.path().join("agent/agent.rs")).unwrap();
    assert!(agent.contains("anthropic/claude-sonnet-5"), "{agent}");
    assert!(!agent.contains("reasoning"), "{agent}");
}

/// eve "requires at least one setting".
#[test]
fn requires_at_least_one_setting() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["set"]);
    assert_eq!(output.status.code(), Some(1), "{}", text(&output));
    assert!(output.stdout.is_empty(), "{}", text(&output));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim_end(),
        "Pass --model, --reasoning, or both."
    );
}

/// eve "reports source-change rejections as command failures" (see the module doc for why this
/// uses `not-a-real-model` rather than eve's `"unknown/model"`).
#[test]
fn reports_source_change_rejections_as_command_failures() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["set", "--model", "not-a-real-model"]);
    assert_eq!(output.status.code(), Some(1), "{}", text(&output));
    assert!(output.stdout.is_empty(), "{}", text(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("isn't a provider/model id"),
        "{}",
        text(&output)
    );
}

/// eve "formats source-change errors": a directory discovery cannot resolve into a project
/// reaches [`adam_cli::set::run`]'s `Err(error)` branch, not the `Rejected` outcome above.
#[test]
fn formats_source_change_errors() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["set", "--reasoning", "high"]);
    assert_eq!(output.status.code(), Some(1), "{}", text(&output));
    assert!(output.stdout.is_empty(), "{}", text(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("Couldn't update model settings: "),
        "{}",
        text(&output)
    );
}
