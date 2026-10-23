//! Ports of eve's `cli/commands/init.integration.test.ts`: `adam init` end to end against a real
//! filesystem, with dependency installation (`cargo fetch`) resolved against this checkout
//! through `--adam-path`.
//!
//! eve injects `runInitCommand`'s dependencies (package-manager install, git, the dev-server
//! spawn, coding-agent detection); adam runs the `adam` binary, where "no terminal" is stdin from
//! `/dev/null` (so init never spawns `adam dev`), a coding agent is a `CLAUDECODE` marker, and an
//! install failure is an `--adam-path` that holds no adam checkout.
//!
//! 37 of eve's 56 cases are ported (this file's tests, plus `adam-setup`'s own scaffold/workspace
//! tests for the cargo-workspace equivalents). The rest have no adam counterpart and are adapted:
//!
//! - npm/pnpm/yarn/bun package-manager selection, lockfile detection and `packageManager`/engines
//!   specifics, since adam has exactly one package manager (`cargo`): "uses an explicit init
//!   package spec for fresh project scaffolds", "uses an explicit init package spec when adding
//!   to an existing project", "scaffolds a fresh named project with the ancestor packageManager
//!   before npx", "adds an agent to an existing pnpm project directory", "replaces an open node
//!   engine range with the scaffolded major" (`rust-version` is a single version, not a range, so
//!   a compatible existing value is left untouched with no warning), "adds an agent to an existing
//!   project with the ancestor package manager", "derives the agent dev handoff command from the
//!   existing project's own manager", "hands off to pnpm dev without extra configuration",
//!   "scaffolds a fresh project owned by the invoking manager %s without package-manager pins",
//!   "scaffolds a fresh named project with the ancestor %s lockfile before the launcher",
//!   "scaffolds a fresh %s workspace member without nested root-only package fields", "drives an
//!   existing %s project with its own manager and no pnpm policy".
//! - Web Chat/Vercel specifics, since adam's Web Chat scaffold is pure template generation with no
//!   failure mode and no pnpm/npm configuration to branch on: "adds Web Chat under an unclaimed
//!   pnpm workspace directory without nested workspace policy", "adds Web Chat to an npm-owned
//!   fresh scaffold without pnpm configuration", "adds Web Chat without Vercel configuration and
//!   preserves the invoking eve dependency", "removes the staged project when Web Chat scaffolding
//!   fails".
//! - eve's live progress row and TUI first-chat handoff, DI-mocked in eve through
//!   `runInitCommand`'s injected dependencies; adam's black-box CLI test harness has no equivalent
//!   seam: "clears progress before ending init on %s", "hands init through model connection to
//!   first chat (connected=%s)", "keeps init inline with the shell command (%j)", "keeps %s output
//!   behind one native progress row".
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

/// A host cargo package whose manifest is authored in full, for cases that need to control a
/// declared `rust-version` or dependency the fixed [`host_project`] template does not vary.
fn host_project_with_manifest(parent: &Path, manifest: &str) -> PathBuf {
    let root = parent.join("host-app");
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("Cargo.toml"), manifest).unwrap();
    std::fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();
    root.canonicalize().unwrap()
}

/// A `cargo` stand-in on `CARGO`, for cases that need to control install output or exit status
/// without a real network fetch (eve's `createFakePnpmEnvironment`). Every invocation runs
/// `body`; a bare [`FakeCargo::new`] also answers a `cargo metadata` ancestor-workspace probe
/// with an empty, well-formed response so a scaffold under a real ancestor workspace does not
/// fail on an unrecognized probe.
struct FakeCargo {
    _dir: tempfile::TempDir,
    program: PathBuf,
}

impl FakeCargo {
    fn new() -> Self {
        Self::with_body(
            "if [ \"$1\" = metadata ]; then printf '%s' '{\"workspace_members\":[],\"packages\":[]}'; fi\nexit 0",
        )
    }

    fn with_body(body: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("cargo");
        std::fs::write(&program, format!("#!/bin/sh\n{body}\n")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        Self { _dir: dir, program }
    }
}

fn init_with_cargo(cwd: &Path, args: &[&str], cargo: &FakeCargo) -> Output {
    adam(cwd)
        .env("CARGO", &cargo.program)
        .arg("init")
        .args(args)
        .output()
        .expect("run adam init")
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

/// Eve #3596's parser forwarding and scaffold/install/Git contract. No-TTY execution here
/// only checks those stages; init::handoff's interactive=true tests prove spawn suppression.
#[cfg(unix)]
#[test]
fn source3596_non_interactive_flags_preserve_scaffold_install_and_git() {
    check_source3596_scaffold_install_and_git("-n");
}

#[cfg(unix)]
#[test]
fn source3596_existing_long_flag_preserves_scaffold_install_and_git() {
    check_source3596_scaffold_install_and_git("--non-interactive");
}

#[cfg(unix)]
fn check_source3596_scaffold_install_and_git(flag: &str) {
    let parent = tempfile::tempdir().unwrap();
    let install_log = parent.path().join("install.log");
    let git_config = parent.path().join("gitconfig");
    std::fs::write(&git_config, "").unwrap();
    let cargo = FakeCargo::with_body(
        "if [ \"$1\" = metadata ]; then printf '%s' '{\"workspace_members\":[],\"packages\":[]}'; else printf '%s\\n' \"$*\" >> \"$ADAM_TEST_INIT_INSTALL_LOG\"; fi\nexit 0",
    );
    let output = adam(parent.path())
        .env("CARGO", &cargo.program)
        .env("ADAM_TEST_INIT_INSTALL_LOG", &install_log)
        .env("EVE_TELEMETRY_DISABLED", "1")
        .env("GIT_CONFIG_GLOBAL", &git_config)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_CONFIG_COUNT")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .env("GIT_AUTHOR_NAME", "Fixture")
        .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "Fixture")
        .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
        .args([
            "init",
            "agent",
            flag,
            "--answer",
            "init-target=\"current-directory\"",
        ])
        .output()
        .expect("run source-derived init flags");
    let output = succeeded(&output);
    let project = parent.path().join("agent");
    assert!(project.join("agent/agent.rs").is_file());
    assert!(project.join("Cargo.toml").is_file());
    assert!(project.join(".git").is_dir());
    assert!(read(&install_log).contains("fetch"));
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

/// eve's "refuses an invalid host package.json before writing agent files": adam's cargo-native
/// equivalent is a `Cargo.toml` that does not parse as TOML.
#[test]
fn refuses_an_invalid_host_manifest_before_writing_agent_files() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("host-app");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("Cargo.toml"), "[package\nname = \"host-app\"\n").unwrap();
    let output = failed(&init(&root, &["."]));
    assert!(output.contains("is not valid TOML"), "{output}");
    assert!(!root.join("agent").exists());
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

#[test]
fn scaffolds_without_starting_development_when_non_interactive() {
    let parent = tempfile::tempdir().unwrap();
    let output = succeeded(&init(parent.path(), &["agent"]));
    // The exact headless hand-off text (eve's "pnpm exec eve dev --no-ui"), not just a loose
    // mention of `adam dev`.
    assert!(output.contains("adam dev --no-ui"), "{output}");
}

#[test]
fn does_not_offer_self_modification_when_launched_by_a_coding_agent() {
    let parent = tempfile::tempdir().unwrap();
    succeeded(&agent_init(parent.path(), &["my-agent"]));
}

#[test]
fn reports_a_recoverable_git_commit_failure_without_failing_init() {
    let parent = tempfile::tempdir().unwrap();
    // An empty author and committer email makes the commit fail even on hosts
    // where Git can infer an identity from the operating system.
    let home = tempfile::tempdir().unwrap();
    let mut command = adam(parent.path());
    command
        .env("HOME", home.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_CONFIG_GLOBAL")
        .env("GIT_AUTHOR_NAME", "")
        .env("GIT_AUTHOR_EMAIL", "")
        .env("GIT_COMMITTER_NAME", "")
        .env("GIT_COMMITTER_EMAIL", "")
        .arg("init")
        .arg("my-agent");
    let output = succeeded(&command.output().expect("run adam init"));

    let project = parent.path().join("my-agent");
    assert!(project.join(".git").is_dir());
    assert!(
        output.contains("Git initialization failed during commit:"),
        "{output}"
    );
    assert!(
        output.contains("the initial commit is optional"),
        "{output}"
    );
    assert!(
        output.contains("configure Git identity and run:"),
        "{output}"
    );
    assert!(
        output.contains("commit -m \"Initial commit from adam\""),
        "{output}"
    );
}

#[test]
fn overrides_an_incompatible_existing_rust_version_declaration_and_warns() {
    let parent = tempfile::tempdir().unwrap();
    let root = host_project_with_manifest(
        parent.path(),
        "[package]\nname = \"host-app\"\nversion = \"0.1.0\"\nedition = \"2024\"\nrust-version = \"1.50\"\n\n[dependencies]\n",
    );
    let output = succeeded(&init(&root, &["."]));
    assert!(
        read(root.join("Cargo.toml")).contains("rust-version = \"1.98\""),
        "{}",
        read(root.join("Cargo.toml"))
    );
    assert!(
        output.contains("Overrode Cargo.toml rust-version from \"1.50\" to \"1.98\""),
        "{output}"
    );
}

/// eve's "scaffolds a fresh pnpm workspace member without nested workspace policy": adam's
/// cargo-native equivalent is an ancestor `[workspace]` whose `members` glob already claims the
/// new crate, so no detached `[workspace]` stanza is written and the ancestor's `rust-version`
/// is reconciled instead.
#[test]
fn scaffolds_a_fresh_cargo_workspace_member_when_the_ancestor_already_claims_it() {
    let workspace_root = tempfile::tempdir().unwrap();
    std::fs::write(
        workspace_root.path().join("Cargo.toml"),
        "[workspace]\nmembers = [\"apps/*\"]\n",
    )
    .unwrap();
    let apps = workspace_root.path().join("apps");
    std::fs::create_dir_all(&apps).unwrap();
    let cargo = FakeCargo::new();

    succeeded(&init_with_cargo(&apps, &["my-agent"], &cargo));

    let project = apps.join("my-agent");
    let manifest = read(project.join("Cargo.toml"));
    assert!(!manifest.contains("[workspace]"), "{manifest}");
    let root_manifest = read(workspace_root.path().join("Cargo.toml"));
    assert!(root_manifest.contains("apps/*"), "{root_manifest}");
    assert!(root_manifest.contains("rust-version"), "{root_manifest}");
}

/// eve's "scaffolds under an unclaimed pnpm workspace directory by adding a package pattern":
/// the ancestor workspace exists but its glob does not reach the new directory, so a membership
/// pattern is added to the ancestor's own manifest instead of detaching the child.
#[test]
fn scaffolds_under_an_unclaimed_ancestor_cargo_workspace_by_adding_a_member_pattern() {
    let workspace_root = tempfile::tempdir().unwrap();
    std::fs::write(
        workspace_root.path().join("Cargo.toml"),
        "[workspace]\nmembers = [\"examples/*\"]\n",
    )
    .unwrap();
    let agents_dir = workspace_root.path().join("agents");
    std::fs::create_dir_all(&agents_dir).unwrap();
    let cargo = FakeCargo::new();

    succeeded(&init_with_cargo(&agents_dir, &["my-agent"], &cargo));

    let project = agents_dir.join("my-agent");
    let manifest = read(project.join("Cargo.toml"));
    assert!(!manifest.contains("[workspace]"), "{manifest}");
    let root_manifest = read(workspace_root.path().join("Cargo.toml"));
    assert!(root_manifest.contains("agents/*"), "{root_manifest}");
    assert!(root_manifest.contains("rust-version"), "{root_manifest}");
}

/// eve's "adds an agent to an existing pnpm workspace member without nested root-only policy":
/// adding to an existing crate that is already an ancestor-workspace member reconciles the
/// ancestor's `rust-version` rather than the member's own (which inherits it).
#[test]
fn adds_an_agent_to_an_existing_project_that_is_an_ancestor_workspace_member() {
    let workspace_root = tempfile::tempdir().unwrap();
    std::fs::write(
        workspace_root.path().join("Cargo.toml"),
        "[workspace]\nmembers = [\"apps/*\"]\n",
    )
    .unwrap();
    let project_root = workspace_root.path().join("apps/host-app");
    std::fs::create_dir_all(&project_root).unwrap();
    std::fs::write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"host-app\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\n",
    )
    .unwrap();
    let cargo = FakeCargo::new();

    succeeded(&init_with_cargo(&project_root, &["."], &cargo));

    assert!(!read(project_root.join("Cargo.toml")).contains("rust-version"));
    let root_manifest = read(workspace_root.path().join("Cargo.toml"));
    assert!(root_manifest.contains("rust-version"), "{root_manifest}");
}

#[test]
fn categorizes_a_missing_package_manager_without_collecting_process_output() {
    let parent = tempfile::tempdir().unwrap();
    let output = adam(parent.path())
        .env("CARGO", "/nonexistent/adam-test-cargo-binary")
        .arg("init")
        .arg("my-agent")
        .output()
        .expect("run adam init");
    let output = failed(&output);
    assert!(
        output.contains("was not found. Install it before running this step."),
        "{output}"
    );
    assert!(!parent.path().join("my-agent").exists());
}

/// eve's "replays only the actionable npm error, dropping silly/verbose/http/timing noise",
/// adapted to cargo's own progress noise (`Updating`/`Downloading`/`Compiling`/…).
#[test]
fn replays_only_the_actionable_cargo_error_dropping_noise() {
    let parent = tempfile::tempdir().unwrap();
    let cargo = FakeCargo::with_body(
        "echo '    Updating crates.io index'\n\
         echo '  Downloading crates ...'\n\
         echo 'error: failed to resolve dependency tree' >&2\n\
         exit 1",
    );

    let output = failed(&init_with_cargo(parent.path(), &["my-agent"], &cargo));

    assert!(
        output.contains("Failed to install dependencies"),
        "{output}"
    );
    assert!(
        output.contains("error: failed to resolve dependency tree"),
        "{output}"
    );
    assert!(!output.contains("Updating crates.io index"), "{output}");
    assert!(!output.contains("Downloading crates"), "{output}");
}

/// eve's "replays only the final npm detail lines when filtering leaves no error": with no
/// actionable line at all, the bounded noise tail itself is shown, truncated.
#[test]
fn replays_only_the_final_cargo_detail_lines_when_filtering_leaves_no_error() {
    let parent = tempfile::tempdir().unwrap();
    let cargo = FakeCargo::with_body(
        "i=0\nwhile [ $i -lt 25 ]; do echo \"Downloading crate $i\"; i=$((i+1)); done\nexit 1",
    );

    let output = failed(&init_with_cargo(parent.path(), &["my-agent"], &cargo));

    assert!(
        output.contains("Failed to install dependencies"),
        "{output}"
    );
    assert!(
        output.contains("Earlier install output omitted"),
        "{output}"
    );
    assert!(!output.contains("Downloading crate 0\n"), "{output}");
    assert!(output.contains("Downloading crate 24"), "{output}");
}

#[test]
fn streams_init_phases_and_package_manager_output_as_debug_logs() {
    let parent = tempfile::tempdir().unwrap();
    let cargo = FakeCargo::with_body("echo 'Progress: resolved 62, reused 62, done'\nexit 0");

    let output = succeeded(
        &adam(parent.path())
            .env("CARGO", &cargo.program)
            .env("EVE_LOG_LEVEL", "debug")
            .arg("init")
            .arg("my-agent")
            .output()
            .expect("run adam init"),
    );

    assert!(output.contains("[eve:init] creating agent"), "{output}");
    assert!(
        output.contains("[eve:init] installing dependencies with cargo"),
        "{output}"
    );
    assert!(
        output.contains("[eve:init] Progress: resolved 62, reused 62, done"),
        "{output}"
    );
    assert!(
        output.contains("[eve:init] initializing git repository"),
        "{output}"
    );
    assert!(
        output.contains("[eve:init] dependencies installed"),
        "{output}"
    );
}

#[test]
fn reports_a_failed_install_as_failed_under_debug() {
    let parent = tempfile::tempdir().unwrap();
    let cargo = FakeCargo::with_body("exit 1");

    let output = failed(
        &adam(parent.path())
            .env("CARGO", &cargo.program)
            .env("EVE_LOG_LEVEL", "debug")
            .arg("init")
            .arg("my-agent")
            .output()
            .expect("run adam init"),
    );

    assert!(
        output.contains("[eve:init] dependency installation failed"),
        "{output}"
    );
    assert!(
        !output.contains("[eve:init] dependencies installed"),
        "{output}"
    );
}
