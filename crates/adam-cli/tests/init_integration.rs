//! Ports of eve's `cli/commands/init.integration.test.ts`: `adam init` end to end against a real
//! filesystem, with dependency installation (`cargo fetch`) resolved against this checkout
//! through `--adam-path`.
//!
//! eve injects `runInitCommand`'s dependencies (package-manager install, git, the dev-server
//! spawn, coding-agent detection); adam runs the `adam` binary, where "no terminal" is stdin from
//! `/dev/null` (so init never spawns `adam dev`), a coding agent is a `CLAUDECODE` marker, and an
//! install failure is an `--adam-path` that holds no adam checkout. Cases that exercise npm/pnpm/
//! yarn/bun specifics (lockfiles, `pnpm-workspace.yaml`, node engines, `packageManager`, npm log
//! filtering, `EVE_INIT_PACKAGE_SPEC`) or eve's live progress row and TUI handoff have no adam
//! counterpart: adam scaffolds one cargo package and installs with `cargo fetch`.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const DEFAULT_MODEL: &str = adam_setup::models::DEFAULT_AGENT_MODEL_ID;

fn adam(cwd: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.current_dir(cwd);
    for marker in adam_setup::primitives::CODING_AGENT_ENV_MARKERS {
        command.env_remove(marker);
    }
    command.env("ADAM_LOCAL_PATH", CHECKOUT);
    command.stdin(std::process::Stdio::null());
    command
}

fn init(cwd: &Path, args: &[&str]) -> Output {
    adam(cwd)
        .arg("init")
        .args(args)
        .output()
        .expect("run adam init")
}

fn agent_init(cwd: &Path, args: &[&str]) -> Output {
    adam(cwd)
        .env("CLAUDECODE", "1")
        .arg("init")
        .args(args)
        .output()
        .expect("run adam init")
}

/// stdout then stderr, with ANSI styling removed (eve's `stripAnsi`).
fn text(output: &Output) -> String {
    let raw = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let mut plain = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            // CSI: skip to the final byte.
            if chars.next() == Some('[') {
                for next in chars.by_ref() {
                    if next.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
            continue;
        }
        plain.push(ch);
    }
    plain
}

fn succeeded(output: &Output) -> String {
    assert!(output.status.success(), "{}", text(output));
    text(output)
}

fn failed(output: &Output) -> String {
    assert!(!output.status.success(), "{}", text(output));
    text(output)
}

fn read(path: impl AsRef<Path>) -> String {
    std::fs::read_to_string(path.as_ref())
        .unwrap_or_else(|error| panic!("{}: {error}", path.as_ref().display()))
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A host cargo package with no agent yet (eve's `createHostProject`).
fn host_project(parent: &Path) -> PathBuf {
    let root = parent.join("host-app");
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"host-app\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\n",
    )
    .unwrap();
    std::fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();
    root.canonicalize().unwrap()
}

/// A scratch directory that is not an adam checkout, so `cargo fetch` cannot resolve adam.
fn broken_checkout() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

#[test]
fn returns_after_scaffolding_without_opening_the_tui_in_a_noninteractive_terminal() {
    let parent = tempfile::tempdir().unwrap();
    let output = succeeded(&init(parent.path(), &["agent"]));
    let project = parent.path().join("agent");
    assert!(project.join("agent/agent.rs").is_file());
    // Without a terminal the dev server is handed off as text, never spawned.
    assert!(output.contains("adam dev"), "{output}");
}

#[test]
fn creates_an_agent_workspace_from_comma_separated_names() {
    let parent = tempfile::tempdir().unwrap();
    succeeded(&init(
        parent.path(),
        &["operations", "--agents", "foreman,researcher"],
    ));
    let project = parent.path().join("operations");
    assert!(project.join("agents/foreman/agent/agent.rs").is_file());
    assert!(project.join("agents/researcher/agent/agent.rs").is_file());
    assert!(!project.join("agent").exists());
}

fn workspace(parent: &Path) -> PathBuf {
    succeeded(&init(parent, &["workspace", "--agents", "support"]));
    parent.join("workspace")
}

#[test]
fn adds_only_agent_files_to_an_existing_workspace() {
    let parent = tempfile::tempdir().unwrap();
    let root = workspace(parent.path());
    let manifest = read(root.join("Cargo.toml"));
    succeeded(&init(&root, &["billing"]));
    assert!(root.join("agents/billing/agent/agent.rs").is_file());
    assert_eq!(read(root.join("Cargo.toml")), manifest);
}

#[test]
fn reports_a_target_conflict_when_a_workspace_agent_already_exists() {
    let parent = tempfile::tempdir().unwrap();
    let root = workspace(parent.path());
    let output = failed(&init(&root, &["support"]));
    assert!(
        output.contains("Cannot create agent \"support\""),
        "{output}"
    );
}

#[test]
fn does_not_add_a_root_agent_when_a_path_target_is_an_adam_workspace() {
    let parent = tempfile::tempdir().unwrap();
    let root = workspace(parent.path());
    let output = failed(&init(parent.path(), &["workspace"]));
    assert!(
        output.contains("An adam project already exists"),
        "{output}"
    );
    assert!(!root.join("agent").exists());
}

#[test]
fn creates_the_base_agent_with_the_runtime_default_model() {
    let parent = tempfile::tempdir().unwrap();
    let output = succeeded(&init(parent.path(), &["my-agent"]));
    let project = parent.path().join("my-agent");
    assert!(read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(
        project.join(".git").is_dir(),
        "init should create the git repository"
    );
    assert!(!project.join("app").exists());
    assert!(output.contains("Created an adam agent in"), "{output}");
    assert!(output.contains(&project.display().to_string()), "{output}");
}

#[test]
fn creates_a_new_agent_with_model_settings_selected_by_init_options() {
    let parent = tempfile::tempdir().unwrap();
    let output = succeeded(&agent_init(
        parent.path(),
        &[
            "my-agent",
            "--model",
            "openai/gpt-5.5",
            "--reasoning",
            "high",
        ],
    ));
    let project = parent.path().join("my-agent").canonicalize().unwrap();
    let agent = read(project.join("agent/agent.rs"));
    assert!(agent.contains("gpt-5.5"), "{agent}");
    assert!(agent.contains("reasoning: \"high\""), "{agent}");
    assert!(output.contains("Model openai/gpt-5.5"), "{output}");
    assert!(
        !output.contains("openai/gpt-5.5 (adam default)"),
        "{output}"
    );
    assert!(
        output.contains(&format!(
            "Instructions {}",
            project.join("agent/instructions.md").display()
        )),
        "{output}"
    );
}

#[test]
fn omits_authored_reasoning_when_init_uses_the_provider_default() {
    let parent = tempfile::tempdir().unwrap();
    succeeded(&init(
        parent.path(),
        &["my-agent", "--reasoning", "provider-default"],
    ));
    let agent = read(parent.path().join("my-agent/agent/agent.rs"));
    assert!(!agent.contains("reasoning:"), "{agent}");
}

#[test]
fn rejects_an_invalid_model_before_creating_the_project() {
    let parent = tempfile::tempdir().unwrap();
    failed(&init(
        parent.path(),
        &["my-agent", "--model", "not a model"],
    ));
    assert!(!parent.path().join("my-agent").exists());
}

#[test]
fn adds_adam_to_the_current_existing_project_when_target_is_omitted_or_dot() {
    for target in [None, Some(".")] {
        let parent = tempfile::tempdir().unwrap();
        let root = host_project(parent.path());
        let args: Vec<&str> = target.into_iter().collect();
        succeeded(&init(&root, &args));
        assert!(root.join("agent/agent.rs").is_file(), "target {target:?}");
    }
}

#[test]
fn adds_adam_to_an_existing_project_addressed_by_a_relative_path() {
    let parent = tempfile::tempdir().unwrap();
    let root = host_project(parent.path());
    succeeded(&init(parent.path(), &["host-app"]));
    assert!(root.join("agent/agent.rs").is_file());
}

#[test]
fn adds_an_agent_to_an_existing_project_with_model_settings_selected_by_init_options() {
    let parent = tempfile::tempdir().unwrap();
    let root = host_project(parent.path());
    succeeded(&init(
        &root,
        &[".", "--model", "openai/gpt-5.5", "--reasoning", "high"],
    ));
    let agent = read(root.join("agent/agent.rs"));
    assert!(agent.contains("gpt-5.5"), "{agent}");
    assert!(agent.contains("reasoning: \"high\""), "{agent}");
}

#[test]
fn scaffolds_the_current_empty_directory() {
    for target in [None, Some("."), Some("./")] {
        let parent = tempfile::tempdir().unwrap();
        let project = parent.path().join("current-agent");
        std::fs::create_dir(&project).unwrap();
        let args: Vec<&str> = target.into_iter().collect();
        let output = succeeded(&init(&project, &args));
        assert!(
            read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL),
            "target {target:?}"
        );
        assert!(
            read(project.join("Cargo.toml")).contains("name = \"current-agent\""),
            "target {target:?}"
        );
        assert!(project.join(".git").is_dir(), "target {target:?}");
        assert!(output.contains(&project.display().to_string()), "{output}");
    }
}

#[test]
fn reports_a_target_conflict_for_arbitrary_non_empty_current_directories() {
    let parent = tempfile::tempdir().unwrap();
    let project = parent.path().join("notes");
    std::fs::create_dir(&project).unwrap();
    std::fs::write(project.join("notes.md"), "keep me\n").unwrap();
    let output = failed(&init(&project, &["."]));
    assert!(
        output.contains("Cannot initialize an agent in the non-empty directory"),
        "{output}"
    );
    assert_eq!(read(project.join("notes.md")), "keep me\n");
    assert!(!project.join("Cargo.toml").exists());
    assert!(!project.join("agent").exists());
}

#[test]
fn rejects_invalid_target_path_before_scaffolding() {
    let parent = tempfile::tempdir().unwrap();
    failed(&init(parent.path(), &["My Agent"]));
    assert!(!parent.path().join("My Agent").exists());
}

#[test]
fn preserves_a_preexisting_git_only_directory_while_scaffolding_it() {
    let parent = tempfile::tempdir().unwrap();
    let project = parent.path().join("host-app");
    std::fs::create_dir_all(project.join(".git")).unwrap();
    std::fs::write(project.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    succeeded(&init(&project, &["."]));
    assert_eq!(read(project.join(".git/HEAD")), "ref: refs/heads/main\n");
    assert!(project.join("agent").is_dir());
}

#[test]
fn uses_a_preexisting_empty_named_directory_for_a_fresh_project() {
    let parent = tempfile::tempdir().unwrap();
    let project = parent.path().join("host-app");
    std::fs::create_dir(&project).unwrap();
    succeeded(&init(&project, &["."]));
    assert!(project.join("agent/agent.rs").is_file());
    assert!(project.join(".git").is_dir());
}

#[test]
fn restores_a_preexisting_empty_named_directory_when_installation_fails() {
    let parent = tempfile::tempdir().unwrap();
    let project = parent.path().join("host-app");
    std::fs::create_dir(&project).unwrap();
    let broken = broken_checkout();
    let output = adam(&project)
        .args(["init", ".", "--adam-path"])
        .arg(broken.path())
        .output()
        .unwrap();
    let output = failed(&output);
    assert!(output.contains("restored"), "{output}");
    assert!(entries(&project).is_empty(), "{:?}", entries(&project));
}

#[test]
fn reports_agent_file_conflicts_before_writing_anything() {
    let parent = tempfile::tempdir().unwrap();
    let root = host_project(parent.path());
    std::fs::create_dir(root.join("agent")).unwrap();
    std::fs::write(root.join("agent/instructions.md"), "existing\n").unwrap();
    let output = failed(&init(&root, &["."]));
    assert!(
        output.contains(&format!(
            "An adam project already exists at \"{}\"",
            root.display()
        )),
        "{output}"
    );
    assert!(!root.join("agent/agent.rs").exists());
    assert_eq!(read(root.join("agent/instructions.md")), "existing\n");
}

#[test]
fn refuses_channel_web_when_targeting_an_existing_project() {
    let parent = tempfile::tempdir().unwrap();
    let root = host_project(parent.path());
    let output = failed(&init(&root, &[".", "--channel-web"]));
    assert!(output.contains("adam integration setup web"), "{output}");
    assert!(!root.join("agent").exists());
}

#[test]
fn scaffolds_the_current_directory_for_a_coding_agent_that_omits_the_target() {
    let parent = tempfile::tempdir().unwrap();
    let project = parent.path().join("agent-bare");
    std::fs::create_dir(&project).unwrap();
    let output = succeeded(&agent_init(&project, &[]));
    assert!(read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(project.join(".git").is_dir());
    assert!(output.contains(&project.display().to_string()), "{output}");
}

#[test]
fn scaffolds_and_initializes_git_for_a_coding_agent_but_does_not_spawn_the_dev_server() {
    let parent = tempfile::tempdir().unwrap();
    let output = succeeded(&agent_init(parent.path(), &["my-agent"]));
    let project = parent.path().join("my-agent").canonicalize().unwrap();
    assert!(read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(project.join(".git").is_dir());
    assert!(
        output.contains(&format!("Model {DEFAULT_MODEL} (adam default)")),
        "{output}"
    );
    assert!(
        output.contains(&format!(
            "Instructions {}",
            project.join("agent/instructions.md").display()
        )),
        "{output}"
    );
    assert!(output.contains("adam dev --no-ui"), "{output}");
}

#[test]
fn stops_before_git_and_dev_when_dependency_installation_fails_replaying_its_output() {
    let parent = tempfile::tempdir().unwrap();
    let broken = broken_checkout();
    let output = adam(parent.path())
        .args(["init", "my-agent", "--adam-path"])
        .arg(broken.path())
        .output()
        .unwrap();
    let output = failed(&output);
    assert!(
        output.contains("Failed to install dependencies"),
        "{output}"
    );
    // cargo's own error is replayed.
    assert!(output.contains("error"), "{output}");
    assert!(!parent.path().join("my-agent").exists());
}

#[test]
fn preserves_an_existing_host_after_install_failure_and_prints_the_retry_command() {
    let parent = tempfile::tempdir().unwrap();
    let root = host_project(parent.path());
    let broken = broken_checkout();
    let output = adam(&root)
        .args(["init", ".", "--adam-path"])
        .arg(broken.path())
        .output()
        .unwrap();
    let output = failed(&output);
    assert!(
        output.contains(&format!("run `cargo fetch` in \"{}\"", root.display())),
        "{output}"
    );
    assert!(root.join("agent/agent.rs").is_file());
    assert!(read(root.join("Cargo.toml")).contains("adam"));
    assert!(output.contains("Created agent/agent.rs"), "{output}");
}
