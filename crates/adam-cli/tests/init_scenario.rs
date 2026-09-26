//! Ports of eve's `test/scenarios/eve-init.scenario.test.ts`: the real `adam` binary with a fake
//! package manager on the environment. (A few tests below also happen to cover titles from eve's
//! larger `cli/commands/init.integration.test.ts`, already credited on that file's own
//! `docs/TEST-PARITY.md` row via `adam-cli/tests/init_integration.rs`.)
//!
//! eve puts a recording `pnpm`/`npm` first on `PATH`; adam's install step is `cargo fetch`, run
//! through the `CARGO` the environment names, so a recording `cargo` script stands in for it.
//!
//! As of the current eve checkout, `eve-init.scenario.test.ts` has 4 cases. 2 are ported here
//! (`creates_the_base_template_with_the_default_model_and_no_vercel_state`,
//! `rejects_path_like_names_without_writing_outside_the_current_directory`). eve-only (no adam
//! counterpart): "installs and runs a standalone pnpm scaffold under an inherited release-age
//! policy" (pnpm's minimum-release-age policy has no cargo equivalent) and "warns and continues
//! when a coding agent passes the compatibility yes flag" (adam's `init --yes` is a real option —
//! skip prompts and refuse — not eve's no-op compatibility flag, so there is no "warns but
//! continues" behavior to port).
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const DEFAULT_MODEL: &str = adam_setup::models::DEFAULT_AGENT_MODEL_ID;

/// eve's `createFakePnpmEnvironment`: a `cargo` that records its working directory and arguments.
struct FakeCargo {
    _dir: tempfile::TempDir,
    program: PathBuf,
    log: PathBuf,
}

impl FakeCargo {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let program = dir.path().join("cargo");
        let log = dir.path().join("calls.log");
        std::fs::write(
            &program,
            format!(
                "#!/bin/sh\nprintf '%s|%s\\n' \"$PWD\" \"$*\" >> '{}'\nexit 0\n",
                log.display()
            ),
        )
        .expect("script");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                .expect("chmod");
        }
        Self {
            _dir: dir,
            program,
            log,
        }
    }

    /// eve's `readCalls`: `(cwd, args)` per invocation.
    fn calls(&self) -> Vec<(PathBuf, String)> {
        std::fs::read_to_string(&self.log)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.split_once('|'))
            .map(|(cwd, args)| (PathBuf::from(cwd), args.to_string()))
            .collect()
    }
}

/// eve's `runEveBin` with a scrubbed environment (`withoutCodingAgentMarkers`); `agent` adds
/// `AI_AGENT` back.
fn run_adam(cwd: &Path, args: &[&str], cargo: Option<&FakeCargo>, agent: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.current_dir(cwd).args(args);
    for marker in adam_setup::primitives::CODING_AGENT_ENV_MARKERS {
        command.env_remove(marker);
    }
    if agent {
        command.env("AI_AGENT", "claude");
    }
    if let Some(cargo) = cargo {
        command.env("CARGO", &cargo.program);
    }
    command
        .env_remove("ADAM_LOCAL_PATH")
        .env("NO_COLOR", "1")
        .env("GIT_AUTHOR_NAME", "adam")
        .env("GIT_AUTHOR_EMAIL", "adam@example.com")
        .env("GIT_COMMITTER_NAME", "adam")
        .env("GIT_COMMITTER_EMAIL", "adam@example.com")
        .stdin(std::process::Stdio::null())
        .output()
        .expect("run adam")
}

fn stdout(output: &Output) -> String {
    adam_tui::terminal_text::strip_ansi(&String::from_utf8_lossy(&output.stdout))
}

fn succeeded(output: &Output) -> String {
    assert!(
        output.status.success(),
        "{}\n{}",
        stdout(output),
        String::from_utf8_lossy(&output.stderr)
    );
    stdout(output)
}

fn canonical(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).expect("canonical path")
}

fn fetch_call(project: &Path) -> (PathBuf, String) {
    (
        project.to_path_buf(),
        format!(
            "fetch --manifest-path {}",
            project.join("Cargo.toml").display()
        ),
    )
}

fn git(project: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(project)
        .args(args)
        .output()
        .expect("git");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn read(path: impl AsRef<Path>) -> String {
    std::fs::read_to_string(path.as_ref())
        .unwrap_or_else(|error| panic!("read {}: {error}", path.as_ref().display()))
}

/// "creates the base template with the default model and no Vercel state"
///
/// adam's README has no eve "Learn more" docs section and deploys through `adam deploy` rather
/// than a "Deploy on Vercel" section.
#[test]
fn creates_the_base_template_with_the_default_model_and_no_vercel_state() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let cargo = FakeCargo::new();
    let printed = succeeded(&run_adam(
        scratch.path(),
        &["init", "smoke-agent"],
        Some(&cargo),
        false,
    ));

    let project = canonical(&scratch.path().join("smoke-agent"));
    let readme = read(project.join("README.md"));
    assert!(readme.contains("# smoke-agent"), "{readme}");
    assert!(readme.contains("## Getting started"), "{readme}");
    assert!(readme.contains("adam dev"), "{readme}");
    assert!(readme.contains("## Deploy"), "{readme}");
    assert!(readme.contains("adam deploy"), "{readme}");
    assert!(read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(!project.join("app").exists());
    assert!(!project.join(".vercel").exists());
    assert!(!project.join("vercel.json").exists());
    assert_eq!(cargo.calls(), vec![fetch_call(&project)]);
    assert!(
        printed.contains(&format!(
            "Created an adam agent in {} in ",
            project.display()
        )),
        "{printed}"
    );
    assert!(printed.contains("Creating agent..."), "{printed}");
    assert!(printed.contains("Installing dependencies..."), "{printed}");
    assert!(printed.contains("Initializing Git..."), "{printed}");
    assert!(project.join(".git").exists());
    assert_eq!(
        git(&project, &["log", "-1", "--pretty=%s"]),
        "Initial commit from adam\n"
    );
    assert_eq!(git(&project, &["status", "--porcelain"]), "");
}

/// "adds Web Chat without Vercel configuration"
#[test]
fn adds_web_chat_without_vercel_configuration() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let cargo = FakeCargo::new();
    succeeded(&run_adam(
        scratch.path(),
        &["init", "web-agent", "--channel-web"],
        Some(&cargo),
        false,
    ));
    let project = canonical(&scratch.path().join("web-agent"));
    assert!(project.join("web/Cargo.toml").is_file());
    assert!(!project.join("vercel.json").exists());
    let calls = cargo.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].1.starts_with("fetch"), "{calls:?}");
}

/// "adds an agent to an existing pnpm project targeted as a directory"
///
/// adam's existing project is a cargo package; eve's pnpm lockfile and `engines.node` rewrite
/// have no counterpart.
#[test]
fn adds_an_agent_to_an_existing_project_targeted_as_a_directory() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let cargo = FakeCargo::new();
    std::fs::write(
        scratch.path().join("Cargo.toml"),
        "[package]\nname = \"host-app\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .expect("manifest");
    std::fs::create_dir_all(scratch.path().join("src")).expect("src");
    std::fs::write(scratch.path().join("src/main.rs"), "fn main() {}\n").expect("main");

    let printed = succeeded(&run_adam(
        scratch.path(),
        &["init", "."],
        Some(&cargo),
        false,
    ));
    assert!(printed.contains("Added an adam agent to "), "{printed}");
    assert!(read(scratch.path().join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(scratch.path().join("agent/instructions.md").is_file());
    let calls = cargo.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].1.starts_with("fetch"), "{calls:?}");
}

/// "scaffolds the current directory for a coding agent that omits the target"
#[test]
fn scaffolds_the_current_directory_for_a_coding_agent_that_omits_the_target() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let cargo = FakeCargo::new();
    let printed = succeeded(&run_adam(scratch.path(), &["init"], Some(&cargo), true));
    let project = canonical(scratch.path());
    assert!(read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(project.join(".git").exists());
    assert_eq!(cargo.calls(), vec![fetch_call(&project)]);
    assert!(printed.contains("Created an adam agent in "), "{printed}");
    assert!(printed.contains("adam dev --no-ui"), "{printed}");
}

/// "scaffolds the current empty directory when the target is omitted"
#[test]
fn scaffolds_the_current_empty_directory_when_the_target_is_omitted() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let cargo = FakeCargo::new();
    succeeded(&run_adam(scratch.path(), &["init"], Some(&cargo), false));
    let project = canonical(scratch.path());
    assert!(read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(project.join(".git").exists());
    assert_eq!(cargo.calls(), vec![fetch_call(&project)]);
}

/// "scaffolds for a coding agent but prints the dev command instead of starting the TUI"
#[test]
fn scaffolds_for_a_coding_agent_but_prints_the_dev_command_instead_of_starting_the_tui() {
    let scratch = tempfile::tempdir().expect("tempdir");
    let cargo = FakeCargo::new();
    let printed = succeeded(&run_adam(
        scratch.path(),
        &["init", "smoke-agent"],
        Some(&cargo),
        true,
    ));
    let project = canonical(&scratch.path().join("smoke-agent"));
    assert!(read(project.join("agent/agent.rs")).contains(DEFAULT_MODEL));
    assert!(project.join(".git").exists());
    // The only package-manager call is the install; the dev server is handed off as text.
    assert_eq!(cargo.calls(), vec![fetch_call(&project)]);
    assert!(printed.contains("adam dev --no-ui"), "{printed}");
}

/// "rejects path-like names without writing outside the current directory"
#[test]
fn rejects_path_like_names_without_writing_outside_the_current_directory() {
    let parent = tempfile::tempdir().expect("tempdir");
    let scratch = parent.path().join("scratch");
    std::fs::create_dir_all(&scratch).expect("scratch");
    let escaped = parent.path().join("scratch-escaped");

    let output = run_adam(&scratch, &["init", "../scratch-escaped"], None, false);
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("Project name can only contain"), "{error}");
    assert!(!escaped.exists());
}
