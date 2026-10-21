//! Ports of eve's `test/scenarios/cli.scenario.test.ts` (`runCli`).
//!
//! eve drives `runCli` in-process with mocked hosts; adam runs the `adam` binary for command
//! surface cases and calls the library for the decisions eve observes through its mocks (the bare
//! command's dispatch, `start`'s forwarded listen options, `build`'s development environment).
//!
//! Not ported here: "prints compiled discovery metadata when run inside an eve app" needs a full
//! `cargo build` of an agent crate against this checkout, so it lives in `tests/cli_scenario_build.rs`
//! instead (see that file's module doc for the remaining three cases in this source, which have no
//! adam counterpart).
//! Adapted: "forwards the sandbox prewarm opt-out to the build host" (Vercel Sandbox snapshot
//! prewarming has no adam build step).
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::process::{Command, Output};

use adam_cli::agent_command::{BareCommand, bare_command};
use adam_cli::dev_environment::development_environment;
use adam_cli::start::{StartOptions, listen_args};
use adam_protocol::routes::{
    EVE_SESSION_ROUTE_PATH, EVE_SESSION_ROUTE_PATTERN, EVE_SESSION_STREAM_ROUTE_PATTERN,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn adam(cwd: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.current_dir(cwd).args(args);
    for marker in adam_setup::primitives::CODING_AGENT_ENV_MARKERS {
        command.env_remove(marker);
    }
    command
        .env("NO_COLOR", "1")
        .env("ADAM_TELEMETRY_DISABLED", "1")
        .stdin(std::process::Stdio::null())
        .output()
        .expect("run adam")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// eve's `createMinimalAppRoot`: an agent crate with a model and instructions, never built.
fn minimal_app_root() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    std::fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"weather\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .expect("manifest");
    std::fs::create_dir_all(root.join("src")).expect("src");
    std::fs::write(root.join("src/main.rs"), "fn main() {}\n").expect("main");
    std::fs::create_dir_all(root.join("agent")).expect("agent");
    std::fs::write(
        root.join("agent/agent.rs"),
        "adam::agent! {\n    model: \"openai/gpt-5.4\",\n}\n",
    )
    .expect("agent.rs");
    std::fs::write(
        root.join("agent/instructions.md"),
        "You are a precise assistant.\n",
    )
    .expect("instructions");
    dir
}

/// "prints the installed package version for --version"
#[test]
fn prints_the_installed_package_version_for_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = adam(dir.path(), &["--version"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(stdout(&output).trim_end(), VERSION);
}

/// "prints the installed package version when running a CLI command"
#[test]
fn prints_the_installed_package_version_when_running_a_cli_command() {
    let app = minimal_app_root();
    let output = adam(app.path(), &["info", "--no-build"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let printed = stdout(&output);
    assert!(printed.contains("eve"), "{printed}");
    assert!(printed.contains(&format!("v{VERSION}")), "{printed}");
}

/// "does not print the startup banner before JSON eval output"
///
/// eve's case mocks `eval --json`; adam's banner rule is the same for every JSON output, checked
/// on `info --json`, which needs no build.
#[test]
fn does_not_print_the_startup_banner_before_json_eval_output() {
    let app = minimal_app_root();
    let output = adam(app.path(), &["info", "--json", "--no-build"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let value: serde_json::Value =
        serde_json::from_str(&stdout(&output)).expect("stdout is exactly the JSON document");
    assert!(value.is_object());
}

/// "prints fixture information"
///
/// eve's Messaging section also lists its bundled workflow's `Workflow ID`/`Source Dir`; adam
/// compiles the workflow into the agent binary, so there is no workflow entry to name.
#[test]
fn prints_fixture_information() {
    let app = minimal_app_root();
    let output = adam(app.path(), &["info", "--no-build"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let printed = stdout(&output);
    assert!(!printed.contains("adam Info"), "{printed}");
    assert!(printed.contains("Application"), "{printed}");
    assert!(
        printed.contains(&format!("POST {EVE_SESSION_ROUTE_PATH}")),
        "{printed}"
    );
    assert!(
        printed.contains(&format!("POST {EVE_SESSION_ROUTE_PATTERN}")),
        "{printed}"
    );
    assert!(
        printed.contains(&format!("GET {EVE_SESSION_STREAM_ROUTE_PATTERN}")),
        "{printed}"
    );
}

/// "defaults to dev when no command is provided in an eve project"
#[test]
fn defaults_to_dev_when_no_command_is_provided_in_an_adam_project() {
    let app = minimal_app_root();
    assert_eq!(
        bare_command(&app.path().to_string_lossy()),
        BareCommand::Dev
    );
    let empty = tempfile::tempdir().expect("tempdir");
    assert_eq!(
        bare_command(&empty.path().to_string_lossy()),
        BareCommand::Init
    );
}

/// "throws on unsupported commands"
#[test]
fn throws_on_unsupported_commands() {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = adam(dir.path(), &["nope"]);
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("unrecognized subcommand 'nope'"),
        "{}",
        stderr(&output)
    );
}

fn rejected_port(port: &str) -> String {
    let dir = tempfile::tempdir().expect("tempdir");
    let output = adam(dir.path(), &["dev", "--port", port]);
    assert!(!output.status.success());
    stderr(&output)
}

/// "rejects non-numeric ports"
#[test]
fn rejects_non_numeric_ports() {
    let error = rejected_port("abc");
    assert!(
        error.contains("Expected a numeric port, received \"abc\"."),
        "{error}"
    );
}

/// "rejects negative ports"
#[test]
fn rejects_negative_ports() {
    let error = rejected_port("-1");
    assert!(
        error.contains("Expected a port between 0 and 65535, received \"-1\"."),
        "{error}"
    );
}

/// "rejects ports above 65535"
#[test]
fn rejects_ports_above_65535() {
    let error = rejected_port("70000");
    assert!(
        error.contains("Expected a port between 0 and 65535, received \"70000\"."),
        "{error}"
    );
}

/// "passes host and port to the production start host"
#[test]
fn passes_host_and_port_to_the_production_start_host() {
    let options = StartOptions {
        root: ".".into(),
        release: false,
        port: Some("0".into()),
        host: Some("127.0.0.1".into()),
        bind: None,
        no_build: false,
        no_schedules: false,
    };
    assert_eq!(
        listen_args(&options),
        vec!["--host", "127.0.0.1", "--port", "0"]
    );
}

/// Eve #5056: the CLI forwards the switch only when requested.
#[test]
fn passes_schedule_suppression_to_the_production_start_host() {
    let options = StartOptions {
        root: ".".into(),
        release: false,
        port: None,
        host: None,
        bind: None,
        no_build: true,
        no_schedules: true,
    };
    assert_eq!(listen_args(&options), vec!["--no-schedules"]);
}

/// "fails clearly when start runs before build output exists"
///
/// `adam start` builds first; its `--no-build` form is the one that expects prior build output.
#[test]
fn fails_clearly_when_start_runs_before_build_output_exists() {
    let app = minimal_app_root();
    let output = adam(app.path(), &["start", "--no-build"]);
    assert!(!output.status.success());
    let error = stderr(&output);
    assert!(error.contains("Missing adam build output at "), "{error}");
    assert!(
        error.contains("Run \"adam build\" before \"adam start --no-build\"."),
        "{error}"
    );
}

/// "loads development env files before running build"
#[test]
fn loads_development_env_files_before_running_build() {
    let app = minimal_app_root();
    let root = app.path();
    std::fs::write(
        root.join(".env"),
        "EVE_BUILD_DEFAULT_ONLY=from-env\nEVE_BUILD_SHARED=from-env\nEVE_BUILD_SHELL_ONLY=from-env",
    )
    .expect(".env");
    std::fs::write(
        root.join(".env.development"),
        "EVE_BUILD_DEVELOPMENT_ONLY=from-development\n",
    )
    .expect(".env.development");
    std::fs::write(
        root.join(".env.local"),
        "EVE_BUILD_LOCAL_ONLY=from-local\nEVE_BUILD_SHARED=from-local",
    )
    .expect(".env.local");
    std::fs::write(
        root.join(".env.development.local"),
        "EVE_BUILD_DEVELOPMENT_LOCAL_ONLY=from-development-local\n",
    )
    .expect(".env.development.local");

    // The shell's own `EVE_BUILD_SHELL_ONLY=from-shell` outranks every file.
    let loaded = development_environment(root, &|key| key == "EVE_BUILD_SHELL_ONLY");
    let pairs: Vec<(&str, &str)> = loaded
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("EVE_BUILD_DEFAULT_ONLY", "from-env"),
            ("EVE_BUILD_DEVELOPMENT_LOCAL_ONLY", "from-development-local"),
            ("EVE_BUILD_DEVELOPMENT_ONLY", "from-development"),
            ("EVE_BUILD_LOCAL_ONLY", "from-local"),
            ("EVE_BUILD_SHARED", "from-local"),
        ]
    );
}
