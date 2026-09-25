//! The `init` and `extension init` setup-stage telemetry hooks, end to end through the `adam`
//! binary (eve's `runCli` passes `telemetry.trackSetupStep` / `trackSetupTerminal` into
//! `runInitCommand` and `runExtensionInitCommand`).
//!
//! `EVE_TELEMETRY_DEBUG=1` prints the batch the run would deliver to stderr, which is how these
//! tests observe it. `HOME` points at a scratch directory so the telemetry preference and
//! identity never touch the real user configuration.
//!
//! Also ports the command-level cases of eve `cli/commands/extension-init.integration.test.ts`
//! that have no seam for a dependency-injected fake in adam's single-binary CLI (see
//! `adam-extension/src/init.rs`'s module doc): "scaffolds an extension package and prints next
//! steps without starting eve dev" and "scaffolds an extension for a coding agent with a named
//! target" (`scaffolds_an_extension_package_and_prints_next_steps_without_starting_adam_dev`,
//! which exercises both, since adam's coding-agent gate only applies with no target), and "hands
//! a coding agent the extension setup guide when the target is omitted"
//! (`hands_a_coding_agent_the_extension_setup_guide_when_the_target_is_omitted`). The remaining
//! two eve cases are ported elsewhere: "rejects an existing project with package.json" by
//! `adam-extension/src/init.rs`'s `refuses_to_scaffold_into_a_non_empty_directory`, and "honors
//! EVE_INIT_PACKAGE_SPEC for the dev dependency while keeping a wildcard peer" — adam's
//! `ADAM_LOCAL_PATH`/`--adam-path` is the equivalent override, exercised by
//! `adam_path_scaffolds_path_dependencies_and_files_end_with_a_newline` and
//! `published_dependencies_by_default`.
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

fn adam(cwd: &Path, home: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.current_dir(cwd);
    for marker in adam_setup::primitives::CODING_AGENT_ENV_MARKERS {
        command.env_remove(marker);
    }
    for key in [
        "EVE_TELEMETRY_DISABLED",
        "EVE_TELEMETRY_ENDPOINT",
        "EVE_TELEMETRY_DEBUG",
        "XDG_CONFIG_HOME",
        "APPDATA",
    ] {
        command.env_remove(key);
    }
    command
        .env("HOME", home)
        .env("ADAM_LOCAL_PATH", CHECKOUT)
        .stdin(std::process::Stdio::null());
    command
}

/// Runs with `EVE_TELEMETRY_DEBUG=1` and returns the printed batch's `(key, value)` pairs.
fn debug_batch(command: &mut Command) -> (Output, Vec<(String, String)>) {
    let output = command
        .env("EVE_TELEMETRY_DEBUG", "1")
        .output()
        .expect("run adam");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let line = stderr
        .lines()
        .find_map(|line| line.strip_prefix("[adam telemetry] "))
        .unwrap_or_else(|| panic!("no telemetry batch on stderr:\n{stderr}"));
    let events: Vec<Value> = serde_json::from_str(line).expect("batch is JSON");
    let pairs = events
        .iter()
        .map(|event| {
            (
                event["key"].as_str().unwrap_or_default().to_string(),
                event["value"].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect();
    (output, pairs)
}

/// The setup events only, in order.
fn setup_events(pairs: &[(String, String)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .filter(|(key, _)| key.starts_with("setup_"))
        .cloned()
        .collect()
}

fn pair(key: &str, value: &str) -> (String, String) {
    (key.to_string(), value.to_string())
}

#[test]
fn records_a_target_conflict_as_the_resolve_target_failure() {
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    std::fs::write(project.path().join("notes.txt"), "keep me\n").unwrap();
    let (output, pairs) = debug_batch(adam(project.path(), home.path()).args(["init", "."]));
    assert!(!output.status.success());
    assert_eq!(
        setup_events(&pairs),
        vec![
            pair("setup_flow", "init"),
            pair("setup_step", "resolve_target"),
            pair("setup_flow", "init"),
            pair("setup_terminal_step", "resolve_target"),
            pair("setup_terminal_result", "error"),
            pair("setup_failure_code", "target_conflict"),
        ]
    );
    assert!(pairs.contains(&pair("command", "init")));
    assert!(pairs.contains(&pair("outcome", "error")));
}

#[test]
fn records_an_invalid_target_name_as_target_invalid() {
    let home = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let (_, pairs) = debug_batch(adam(parent.path(), home.path()).args(["init", "My Agent"]));
    assert!(pairs.contains(&pair("setup_failure_code", "target_invalid")));
}

#[test]
fn records_the_install_stage_and_its_bounded_failure_code() {
    let home = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let broken = tempfile::tempdir().unwrap();
    let (output, pairs) = debug_batch(
        adam(parent.path(), home.path())
            .args(["init", "my-agent", "--adam-path"])
            .arg(broken.path()),
    );
    assert!(!output.status.success());
    assert_eq!(
        setup_events(&pairs),
        vec![
            pair("setup_flow", "init"),
            pair("setup_step", "resolve_target"),
            pair("setup_flow", "init"),
            pair("setup_step", "scaffold"),
            pair("setup_flow", "init"),
            pair("setup_step", "install_dependencies"),
            pair("setup_flow", "init"),
            pair("setup_terminal_step", "install_dependencies"),
            pair("setup_terminal_result", "error"),
            pair("setup_failure_code", "dependency_installation"),
        ]
    );
}

#[test]
fn records_an_invalid_model_refusal_as_a_resolve_target_error() {
    let home = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let (_, pairs) = debug_batch(adam(parent.path(), home.path()).args([
        "init",
        "my-agent",
        "--model",
        "not a model",
    ]));
    let setup = setup_events(&pairs);
    assert!(
        setup.contains(&pair("setup_terminal_step", "resolve_target")),
        "{setup:?}"
    );
    assert!(setup.contains(&pair("setup_terminal_result", "error")));
}

/// Ports eve `cli/commands/extension-init.integration.test.ts`'s "scaffolds an extension package
/// and prints next steps without starting eve dev" and "scaffolds an extension for a coding agent
/// with a named target": adam's `runExtensionInitCommand` equivalent only branches on a
/// coding-agent launch when the target is omitted (see the sibling
/// `hands_a_coding_agent_the_extension_setup_guide_when_the_target_is_omitted` test), so both eve
/// cases exercise the same ordinary scaffold path here — with and without a coding-agent marker
/// in the child environment.
#[test]
fn scaffolds_an_extension_package_and_prints_next_steps_without_starting_adam_dev() {
    for coding_agent in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let parent = tempfile::tempdir().unwrap();
        let mut command = adam(parent.path(), home.path());
        command
            .args(["extension", "init", "my-crm", "--adam-path"])
            .arg(CHECKOUT);
        if coding_agent {
            command.env("CLAUDECODE", "1");
        }
        let output = command.output().expect("run adam");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("created extension at"), "{stdout}");
        assert!(stdout.contains("What we set up:"), "{stdout}");
        assert!(stdout.contains("extension/extension.rs"), "{stdout}");
        assert!(stdout.contains("adam extension build"), "{stdout}");
        assert!(stdout.contains("agent/extensions/my-crm.rs"), "{stdout}");
        assert!(!stdout.contains("adam dev"), "{stdout}");
        assert!(parent.path().join("my-crm/extension/extension.rs").exists());
    }
}

/// Ports eve `cli/commands/extension-init.integration.test.ts`'s "hands a coding agent the
/// extension setup guide when the target is omitted": a coding-agent launch with no target name
/// prints the setup guide instead of scaffolding anything.
#[test]
fn hands_a_coding_agent_the_extension_setup_guide_when_the_target_is_omitted() {
    let home = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let output = adam(parent.path(), home.path())
        .args(["extension", "init"])
        .env("CLAUDECODE", "1")
        .output()
        .expect("run adam");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("adam extension init <name>"), "{stdout}");
    assert!(stdout.contains("does not start `adam dev`"), "{stdout}");
    assert!(stdout.contains("adam extension build"), "{stdout}");
    let entries: Vec<_> = std::fs::read_dir(parent.path()).unwrap().collect();
    assert!(entries.is_empty(), "{entries:?}");
}

#[test]
fn records_the_extension_init_stages() {
    let home = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let (output, pairs) = debug_batch(
        adam(parent.path(), home.path())
            .args(["extension", "init", "my-extension", "--adam-path"])
            .arg(CHECKOUT),
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        setup_events(&pairs),
        vec![
            pair("setup_flow", "extension_init"),
            pair("setup_step", "resolve_target"),
            pair("setup_flow", "extension_init"),
            pair("setup_step", "scaffold"),
            pair("setup_flow", "extension_init"),
            pair("setup_step", "handoff"),
            pair("setup_flow", "extension_init"),
            pair("setup_terminal_step", "handoff"),
            pair("setup_terminal_result", "completed"),
        ]
    );
}

/// adam ships no collector: without `EVE_TELEMETRY_ENDPOINT` a run neither delivers nor creates
/// an installation identity, setup stages included.
#[test]
fn stays_off_without_an_endpoint() {
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    std::fs::write(project.path().join("notes.txt"), "keep me\n").unwrap();
    let output = adam(project.path(), home.path())
        .args(["init", "."])
        .output()
        .expect("run adam");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("[adam telemetry]"), "{stderr}");
    assert!(!stderr.contains("anonymous CLI telemetry"), "{stderr}");
    let mut written = Vec::new();
    for entry in walk(home.path()) {
        written.push(entry);
    }
    assert!(written.is_empty(), "{written:?}");
}

fn walk(root: &Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(root) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(walk(&path));
        } else {
            files.push(path);
        }
    }
    files
}
