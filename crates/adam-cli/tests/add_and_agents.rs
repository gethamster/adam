//! No-tty smoke tests for `adam add <item>` running an item's declared setups (eve
//! `registry.ts` `runAddCommand`, `registry-declared-setups.ts`, `setup-headless.ts`) and for
//! `adam init --agents <names>` (eve `init-agent-workspace.ts`). Every run gets a null stdin
//! from `Command::output`, and runs in a temp directory.
//!
//! The official registry is a local HTTP server named by `ADAM_DEV_OFFICIAL_REGISTRY_URL`, so
//! its items are official (eve only runs setup metadata from official items).

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::{Value, json};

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

/// Every stdout/stderr line that parses as a JSON object.
fn events(text: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(Value::is_object)
        .collect()
}

/// Serves `items` (path under `/r/` → manifest) until the test process exits; returns the
/// registry base URL.
fn serve_registry(items: Vec<(&'static str, Value)>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/r", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 || header == "\r\n" {
                    break;
                }
            }
            let path = request_line.split_whitespace().nth(1).unwrap_or_default();
            let body = items
                .iter()
                .find(|(name, _)| path == format!("/r/{name}.json"))
                .map(|(_, manifest)| manifest.to_string());
            let response = match body {
                Some(body) => format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                ),
                None => "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    .to_string(),
            };
            let _ = stream.write_all(response.as_bytes());
        }
    });
    base
}

fn setup_item(name: &str, kind: &str) -> Value {
    json!({
        "name": name,
        "type": "registry:item",
        "files": [],
        "meta": {"adam": {"setup": [
            {"package": "adam-cli", "bin": "adam", "args": ["integration", "setup", kind]}
        ]}}
    })
}

fn registry() -> String {
    serve_registry(vec![
        ("channel/web", setup_item("channel/web", "web")),
        ("memory/file", setup_item("memory/file", "file-memory")),
    ])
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

fn add_in(dir: &Path, registry: &str) -> Command {
    let mut command = adam();
    command
        .current_dir(dir)
        .env("ADAM_DEV_OFFICIAL_REGISTRY_URL", registry)
        .arg("add");
    command
}

#[test]
fn add_runs_the_declared_setup_headlessly_and_reports_completion() {
    let registry = registry();
    let dir = agent_project();
    let output = add_in(dir.path(), &registry)
        .args(["channel/web", "--non-interactive"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let lines = events(&stdout(&output));
    assert_eq!(
        lines.first(),
        Some(&json!({"version": 1, "type": "progress", "message": "Installed channel/web"})),
        "{}",
        stdout(&output)
    );
    assert_eq!(
        lines.last(),
        Some(&json!({
            "version": 1,
            "type": "completed",
            "item": "channel/web",
            "completedItems": ["channel/web"],
            // Web Chat only serves once deployed (eve "surfaces required deployment").
            "deploymentRequired": true,
            "next": {"command": "adam", "args": ["deploy"]},
        })),
        "{}",
        stdout(&output)
    );
    // The in-process `integration setup web` scaffolded the Web Chat crate.
    assert!(dir.path().join("web/Cargo.toml").exists());
}

#[test]
fn add_reports_a_blocked_setup_with_its_resume_command_and_exits_2() {
    let registry = registry();
    let dir = agent_project();
    let output = add_in(dir.path(), &registry)
        .args(["memory/file", "--non-interactive", "--answer", "mode=\"x\""])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    let blocked = events(&stderr(&output)).pop().expect("blocked event");
    assert_eq!(blocked["type"], json!("blocked"));
    assert_eq!(blocked["item"], json!("memory/file"));
    assert_eq!(blocked["installed"], json!(true));
    assert_eq!(blocked["status"], json!("prerequisite_required"));
    assert_eq!(blocked["prerequisite"]["command"], json!("adam link"));
    assert_eq!(
        blocked["next"],
        json!({
            "command": "adam",
            "args": ["add", "memory/file", "--non-interactive", "--skip-install", "--answer", "mode=\"x\""]
        })
    );
    // The resume command runs the setup again without reinstalling, and blocks the same way.
    let output = add_in(dir.path(), &registry)
        .args(["memory/file", "--non-interactive", "--skip-install"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
    assert!(events(&stdout(&output)).is_empty(), "{}", stdout(&output));
}

#[test]
fn add_with_yes_runs_setup_without_a_tty() {
    let registry = registry();
    let dir = agent_project();
    let output = add_in(dir.path(), &registry)
        .args(["channel/web", "-y"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(stdout(&output).contains("Installed channel/web"));
    assert!(dir.path().join("web/Cargo.toml").exists());
}

#[test]
fn add_without_a_tty_skips_setup_and_prints_the_resume_command() {
    let registry = registry();
    let dir = agent_project();
    let output = add_in(dir.path(), &registry)
        .arg("channel/web")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        stdout(&output).contains(
            "Setup skipped. Run `adam add channel/web --skip-install` when you're ready."
        ),
        "{}",
        stdout(&output)
    );
    assert!(!dir.path().join("web").exists());
}

#[test]
fn add_refusals_match_eve() {
    let registry = registry();
    let dir = agent_project();
    for (args, message) in [
        (
            vec!["channel/web", "--answer", "mode=\"x\""],
            "--answer requires --non-interactive.",
        ),
        (
            vec!["channel/web", "--skip-install", "--overwrite"],
            "--overwrite cannot be used with --skip-install.",
        ),
        (
            vec!["channel/web", "--skip-install", "--skip-setup"],
            "--skip-install cannot be used with --skip-setup.",
        ),
        (
            vec!["@acme/web", "--skip-install"],
            "Setup flows are currently supported only for official adam registry items.",
        ),
    ] {
        let output = add_in(dir.path(), &registry).args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        assert!(
            stderr(&output).contains(message),
            "{args:?}: {}",
            stderr(&output)
        );
    }
    assert!(!dir.path().join("web").exists());
}

// --- adam init --agents ---

#[test]
fn init_agents_creates_a_workspace_and_init_adds_agents_to_it() {
    let parent = tempfile::tempdir().unwrap();
    let output = adam()
        .current_dir(parent.path())
        .args([
            "init",
            "operations",
            "--agents",
            "foreman,researcher",
            "--non-interactive",
        ])
        .arg("--adam-path")
        .arg(adam_checkout())
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let root = parent.path().join("operations");
    assert!(root.join("agents/foreman/agent/agent.rs").exists());
    assert!(root.join("agents/foreman/agent/instructions.md").exists());
    assert!(root.join("agents/researcher/agent/agent.rs").exists());
    assert!(!root.join("agent").exists());

    // eve "adds only agent files to an existing workspace".
    let manifest = std::fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let output = adam()
        .current_dir(&root)
        .args(["init", "billing"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(stdout(&output).contains("billing"), "{}", stdout(&output));
    assert!(root.join("agents/billing/agent/agent.rs").exists());
    assert_eq!(
        std::fs::read_to_string(root.join("Cargo.toml")).unwrap(),
        manifest
    );

    // eve "reports a target conflict when a workspace agent already exists".
    let output = adam()
        .current_dir(&root)
        .args(["init", "--agents", "billing"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("Cannot create agent \"billing\" because"),
        "{}",
        stderr(&output)
    );

    // No name and no terminal: refuse, naming the command to run.
    let output = adam().current_dir(&root).arg("init").output().unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains(
            "This directory is an adam agent workspace. Pass an agent name, for example: adam init billing."
        ),
        "{}",
        stderr(&output)
    );

    // eve "does not add a root agent when a path target is an eve workspace".
    let output = adam()
        .current_dir(parent.path())
        .args(["init", "operations"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("An adam project already exists"),
        "{}",
        stderr(&output)
    );
    assert!(!root.join("agent").exists());
}

#[test]
fn init_agents_refusals_happen_before_anything_is_written() {
    let parent = tempfile::tempdir().unwrap();
    for (args, message) in [
        (
            vec!["init", "ops", "--agents", "a,,b"],
            "--agents requires a comma-separated list of at least one agent name.",
        ),
        (
            vec!["init", "ops", "--agents", "a,a"],
            "Agent name \"a\" is repeated.",
        ),
        (
            vec!["init", "ops", "--agents", "Billing"],
            "Agent \"Billing\" is invalid.",
        ),
        (
            vec!["init", "ops", "--agents", "a", "--channel-web"],
            "--channel-web cannot be combined with --agents.",
        ),
    ] {
        let output = adam()
            .current_dir(parent.path())
            .args(&args)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?}");
        assert!(
            stderr(&output).contains(message),
            "{args:?}: {}",
            stderr(&output)
        );
        assert!(!parent.path().join("ops").exists(), "{args:?}");
    }
}

/// eve `cli/agent-command.ts` through the real CLI: agent-scoped commands at a workspace root
/// select a member with `--agent`, and every refusal happens before cargo runs.
#[test]
fn agent_selection_in_a_workspace_refuses_before_building() {
    let parent = tempfile::tempdir().unwrap();
    let output = adam()
        .current_dir(parent.path())
        .args([
            "init",
            "ops",
            "--agents",
            "research,support",
            "--non-interactive",
        ])
        .arg("--adam-path")
        .arg(adam_checkout())
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let root = parent.path().join("ops");
    for (args, message) in [
        (
            vec!["build", "--agent", "missing"],
            "Unknown agent \"missing\". Available agents: research, support.",
        ),
        (
            vec!["info"],
            "This command requires a specific agent. Pass --agent <name>. Available agents: research, support.",
        ),
        (
            vec!["start", "--agent", "nope"],
            "Unknown agent \"nope\". Available agents: research, support.",
        ),
        (
            vec!["eval", "--agent", "support", "--url", "http://127.0.0.1:9"],
            "--agent cannot be combined with a remote URL target.",
        ),
        (
            vec!["logs", "ls", "--agent", "missing"],
            "Unknown agent \"missing\".",
        ),
    ] {
        let output = adam().current_dir(&root).args(&args).output().unwrap();
        assert!(!output.status.success(), "{args:?}");
        assert!(
            stderr(&output).contains(message),
            "{args:?}: {}",
            stderr(&output)
        );
    }

    // Inside a member, `--agent` may only name that member.
    let output = adam()
        .current_dir(root.join("agents/support"))
        .args(["info", "--agent", "research"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output)
            .contains("--agent can only select a member of the enclosing agents/ workspace."),
        "{}",
        stderr(&output)
    );

    // A standalone project refuses `--agent`.
    let project = agent_project();
    let output = adam()
        .current_dir(project.path())
        .args(["build", "--agent", "support"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output)
            .contains("--agent can only select a member of the enclosing agents/ workspace."),
        "{}",
        stderr(&output)
    );
}
