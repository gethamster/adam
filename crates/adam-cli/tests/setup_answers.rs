//! Non-interactive `--answer key=<JSON value>` smoke tests for `adam init`, `adam link` and
//! `adam integration setup` (eve `cli/commands/setup-answers.ts`, `setup-headless.ts`,
//! `link.ts`/`vercel-non-interactive.ts`, `integration-setup.ts`). Every run here has no tty:
//! `Command::output` gives the child a null stdin.

use std::path::Path;
use std::process::{Command, Output};

fn adam() -> Command {
    Command::new(env!("CARGO_BIN_EXE_adam"))
}

fn adam_checkout() -> &'static str {
    concat!(env!("CARGO_MANIFEST_DIR"), "/../..")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// The last stderr line, parsed as the headless NDJSON event.
fn blocked_event(output: &Output) -> serde_json::Value {
    let text = stderr(output);
    let line = text.lines().last().unwrap_or_default();
    serde_json::from_str(line).unwrap_or_else(|_| panic!("not an NDJSON event: {text}"))
}

/// A directory holding something other than environment-only entries, so `adam init` (no
/// target) must ask where to initialize.
fn non_empty_directory() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("README.md"), "notes\n").unwrap();
    dir
}

fn agent_project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"support\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nadam = \"0\"\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("agent")).unwrap();
    std::fs::write(dir.path().join("agent/agent.rs"), "adam::agent! {}\n").unwrap();
    dir
}

fn init_in(dir: &Path) -> Command {
    let mut command = adam();
    command
        .current_dir(dir)
        .arg("init")
        .arg("--adam-path")
        .arg(adam_checkout());
    command
}

#[test]
fn init_answers_every_question_without_a_tty() {
    let dir = non_empty_directory();
    let output = init_in(dir.path())
        .arg("--non-interactive")
        .arg("--answer")
        .arg(r#"init-target="subdirectory""#)
        .arg("--answer")
        .arg(r#"init-target-name="smoke-agent""#)
        .arg("--model")
        .arg("anthropic/claude-sonnet-5")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let project = dir.path().join("smoke-agent");
    assert!(
        project.join("agent/agent.rs").exists(),
        "{}",
        stdout(&output)
    );
    assert!(project.join("Cargo.toml").exists());
    // The non-empty directory itself is untouched.
    assert_eq!(
        std::fs::read_to_string(dir.path().join("README.md")).unwrap(),
        "notes\n"
    );
    assert!(!dir.path().join("Cargo.toml").exists());
}

#[test]
fn init_answers_are_validated_before_anything_is_written() {
    let dir = non_empty_directory();

    // eve `parseSetupAnswer`: values are JSON, so a bare string is refused by the parser.
    let output = init_in(dir.path())
        .args(["--non-interactive", "--answer", "init-target=subdirectory"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("must be JSON"),
        "{}",
        stderr(&output)
    );

    // A key init never asks is refused, naming the keys it does ask.
    let output = init_in(dir.path())
        .args([
            "--non-interactive",
            "--answer",
            r#"init-traget="subdirectory""#,
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains(
            "Unknown setup answer \"init-traget\" for `adam init`; expected one of: init-target, init-target-name."
        ),
        "{}",
        stderr(&output)
    );

    // `--answer` without `--non-interactive` is refused, as eve's registry commands do.
    let output = init_in(dir.path())
        .args(["--answer", r#"init-target="subdirectory""#])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("--answer requires --non-interactive."));

    // An option id the select does not offer is an `invalid_answer` block (exit 2).
    let output = init_in(dir.path())
        .args([
            "--non-interactive",
            "--answer",
            r#"init-target="elsewhere""#,
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    let event = blocked_event(&output);
    assert_eq!(event["type"], "blocked");
    assert_eq!(event["status"], "input_required");
    assert_eq!(event["question"]["key"], "init-target");
    assert_eq!(event["issue"]["code"], "invalid_answer");

    // A required question left unanswered blocks with the question to answer next.
    let output = init_in(dir.path())
        .args([
            "--non-interactive",
            "--answer",
            r#"init-target="subdirectory""#,
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    let event = blocked_event(&output);
    assert_eq!(event["question"]["key"], "init-target-name");
    assert_eq!(event["question"]["kind"], "text");

    // Nothing was scaffolded by any of the refused runs.
    let entries: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
    assert_eq!(entries.len(), 1);
}

#[test]
fn init_without_answers_still_refuses_a_non_empty_directory_headlessly() {
    let dir = non_empty_directory();
    let output = init_in(dir.path()).arg("--yes").output().unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("without an interactive terminal"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn link_binds_a_named_deployment_without_a_tty() {
    let project = agent_project();
    let output = adam()
        .current_dir(project.path())
        .args([
            "link",
            "--non-interactive",
            "--target",
            "ssh",
            "--project",
            "support",
            "--answer",
            r#"deploy.ssh.host="deploy@example.com""#,
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(stdout(&output).contains("Project linked."));
    let manifest: toml::Value =
        toml::from_str(&std::fs::read_to_string(project.path().join("adam.toml")).unwrap())
            .unwrap();
    assert_eq!(manifest["deploy"]["target"].as_str(), Some("ssh"));
    assert_eq!(manifest["deploy"]["name"].as_str(), Some("support"));
    assert_eq!(
        manifest["deploy"]["host"].as_str(),
        Some("deploy@example.com")
    );
}

#[test]
fn link_refusals_match_eve() {
    // Outside an agent.
    let empty = tempfile::tempdir().unwrap();
    let output = adam()
        .current_dir(empty.path())
        .args(["link", "--non-interactive", "--project", "x"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("No adam agent in this directory."));

    let project = agent_project();
    // Without a tty and without --non-interactive.
    let output = adam()
        .current_dir(project.path())
        .arg("link")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        stderr(&output).contains("needs an interactive terminal"),
        "{}",
        stderr(&output)
    );

    // --non-interactive requires --project.
    let output = adam()
        .current_dir(project.path())
        .args(["link", "--non-interactive", "--target", "docker"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("requires `--project <name>`"));

    // A required link question with no answer blocks (exit 2) and names its key.
    let output = adam()
        .current_dir(project.path())
        .args([
            "link",
            "--non-interactive",
            "--target",
            "ssh",
            "--project",
            "support",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    assert_eq!(blocked_event(&output)["question"]["key"], "deploy.ssh.host");
    assert!(!project.path().join("adam.toml").exists());
}

#[test]
fn integration_setup_web_runs_headlessly_and_reports_completion() {
    let project = agent_project();
    let output = adam()
        .current_dir(project.path())
        .args(["integration", "setup", "web", "--non-interactive"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let last = stdout(&output)
        .lines()
        .last()
        .unwrap_or_default()
        .to_string();
    let event: serde_json::Value = serde_json::from_str(&last).expect("completed event");
    assert_eq!(
        event,
        serde_json::json!({ "type": "completed", "version": 1, "item": "web" })
    );
    assert!(project.path().join("web/Cargo.toml").exists());
}

/// Ports eve `integration-setup.test.ts` "serializes structured missing input
/// in headless JSON mode": a required question with no `--answer` blocks with
/// exit 2 and names the question, instead of failing generically.
#[test]
fn integration_setup_blocks_with_the_missing_question_in_headless_json_mode() {
    let project = agent_project();
    let output = adam()
        .current_dir(project.path())
        .args(["integration", "setup", "github", "--non-interactive"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stdout(&output));
    let event = blocked_event(&output);
    assert_eq!(event["type"], "blocked");
    assert_eq!(event["status"], "input_required");
    assert_eq!(event["question"]["key"], "github-events");
}

/// Ports eve `integration-setup.test.ts` "leaves blocked event ownership to
/// the parent setup process": a parent that spawned this run as its own
/// registry-setup child (`EVE_SETUP_PROTOCOL` set) gets the same blocked
/// outcome as the registry-setup wire's `result` message on stdout, instead
/// of the plain headless `blocked` event on stderr.
#[test]
fn integration_setup_hands_a_blocked_result_to_a_driving_parent_process() {
    let project = agent_project();
    let output = adam()
        .current_dir(project.path())
        .env("EVE_SETUP_PROTOCOL", "2")
        .args(["integration", "setup", "github", "--non-interactive"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(stderr(&output), "");
    let last = stdout(&output)
        .lines()
        .last()
        .unwrap_or_default()
        .to_string();
    let event: serde_json::Value = serde_json::from_str(&last).expect("result event");
    assert_eq!(event["type"], "result");
    assert_eq!(event["outcome"]["kind"], "blocked");
    assert_eq!(event["outcome"]["blocker"]["status"], "input_required");
    assert_eq!(
        event["outcome"]["blocker"]["question"]["key"],
        "github-events"
    );
}
