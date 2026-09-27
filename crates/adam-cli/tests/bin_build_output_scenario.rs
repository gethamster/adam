//! Port of eve's `test/scenarios/bin-build-output.scenario.test.ts` ("eve build output"): what
//! `adam build` prints to stdout and stderr, and its exit code, when the build succeeds or fails.
//!
//! eve bundles the app with rolldown in-process; adam's build is `cargo build` of the agent crate
//! followed by the built binary's `adam-compile` step. The real `adam` binary runs here with
//! `CARGO` pointing at a scripted `cargo` (as `init_scenario.rs` does): it reports a built
//! executable, or fails the way rustc does, and the reported executable is a script standing in
//! for the agent binary's `adam-compile`. What is under test is adam's routing: progress on stdout,
//! every failure on stderr with an empty stdout and exit code 1.
//!
//! eve's bundler errors map onto rustc errors: "prints bundled syntax errors to stderr when build
//! fails" is an unclosed delimiter, rendered by cargo on stderr. "prints authored-definition shape
//! errors to stderr when build fails" is the `adam-compile` step rejecting an export. The
//! discovery-failure case lives with the build script that reports it
//! (`adam-build/tests/build_failure_diagnostics.rs`).
//!
//! `prints_bundled_missing_import_errors_to_stderr_when_build_fails` below no longer ports a case
//! in this file: vercel/eve#3846 removed "prints bundled missing-import errors to stderr when
//! build fails" here as a duplicate of the equivalent case in
//! `production-build-isolation.scenario.test.ts` (a different row); it is kept as adam's own
//! regression coverage of the same rustc unresolved-import mapping.
//!
//! Adapted (no adam equivalent): "bundles authored workflow tools into the server and driver
//! output" inspects eve's generated JavaScript server bundle and its base64-embedded workflow
//! driver; adam links workflow tools into the agent binary.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// A temporary agent crate plus the scripted toolchain `adam build` runs.
struct App {
    dir: tempfile::TempDir,
}

impl App {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname = \"weather\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
        )
        .unwrap();
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();
        std::fs::create_dir_all(root.join("agent")).unwrap();
        std::fs::write(
            root.join("agent/instructions.md"),
            "You are a precise assistant.\n",
        )
        .unwrap();
        Self { dir }
    }

    fn root(&self) -> &Path {
        self.dir.path()
    }

    fn script(&self, name: &str, body: &str) -> PathBuf {
        let path = self.root().join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        path
    }

    /// The agent binary: `adam-compile <root>` prints the frozen manifest path, or `compile_error`
    /// on stderr with a failing exit.
    fn agent_binary(&self, compile_error: Option<&str>) -> PathBuf {
        let manifest = self
            .root()
            .join(".adam/compile/compiled-agent-manifest.json");
        let body = match compile_error {
            Some(error) => format!("printf '%s\\n' '{error}' >&2\nexit 1\n"),
            None => format!("printf '%s\\n' '{}'\n", manifest.display()),
        };
        self.script("weather-bin", &body)
    }

    /// A `cargo` whose `build` reports `executable` as the built bin target.
    fn succeeding_cargo(&self, executable: &Path) -> PathBuf {
        let artifact = serde_json::json!({
            "reason": "compiler-artifact",
            "target": { "kind": ["bin"], "name": "weather" },
            "executable": executable,
        });
        self.script(
            "cargo",
            &format!(
                "case \"$1\" in\n  build) printf '%s\\n' '{artifact}' ;;\n  metadata) printf '{{}}\\n' ;;\nesac\nexit 0\n"
            ),
        )
    }

    /// A `cargo` whose `build` renders `diagnostic` on stderr and fails as cargo does.
    fn failing_cargo(&self, diagnostic: &str) -> PathBuf {
        self.script(
            "cargo",
            &format!(
                "case \"$1\" in\n  build) printf '%s\\n' '{diagnostic}' >&2; exit 101 ;;\nesac\nexit 0\n"
            ),
        )
    }

    fn build(&self, cargo: &Path) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
        for marker in adam_setup::primitives::CODING_AGENT_ENV_MARKERS {
            command.env_remove(marker);
        }
        command
            .current_dir(self.root())
            .arg("build")
            .env("CARGO", cargo)
            .env("NO_COLOR", "1")
            .env("ADAM_TELEMETRY_DISABLED", "1")
            .stdin(std::process::Stdio::null())
            .output()
            .expect("run adam build")
    }
}

fn stdout(output: &Output) -> String {
    adam_tui::terminal_text::strip_ansi(&String::from_utf8_lossy(&output.stdout))
}

fn stderr(output: &Output) -> String {
    adam_tui::terminal_text::strip_ansi(&String::from_utf8_lossy(&output.stderr))
}

/// eve's failure assertions: exit code 1, nothing on stdout, `expected` on stderr, and no durable
/// diagnostics-artifact pointer.
fn assert_failed_with(output: &Output, expected: &str) {
    assert_eq!(output.status.code(), Some(1), "{}", stderr(output));
    assert_eq!(stdout(output), "");
    let stderr = stderr(output);
    assert!(stderr.contains(expected), "{stderr}");
    assert!(!stderr.contains("Diagnostics artifact:"), "{stderr}");
}

#[test]
fn prints_successful_build_output_to_stdout() {
    let app = App::new();
    let binary = app.agent_binary(None);
    let output = app.build(&app.succeeding_cargo(&binary));

    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(stderr(&output).trim(), "");
    let stdout = stdout(&output);
    assert!(stdout.contains("[BUILD] built output at"), "{stdout}");
    assert!(stdout.contains(&binary.display().to_string()), "{stdout}");
    assert!(stdout.contains("compiled manifest at"), "{stdout}");
}

#[test]
fn prints_bundled_missing_import_errors_to_stderr_when_build_fails() {
    let app = App::new();
    let output = app.build(&app.failing_cargo(
        "error[E0432]: unresolved import `crate::does_not_exist`\n --> agent/tools/bad.rs:1:5",
    ));
    assert_failed_with(&output, "unresolved import `crate::does_not_exist`");
    assert!(stderr(&output).contains("agent/tools/bad.rs"));
}

#[test]
fn prints_bundled_syntax_errors_to_stderr_when_build_fails() {
    let app = App::new();
    let output = app.build(&app.failing_cargo(
        "error: this file contains an unclosed delimiter\n --> agent/tools/bad.rs:5:3",
    ));
    assert_failed_with(&output, "this file contains an unclosed delimiter");
    assert!(stderr(&output).contains("agent/tools/bad.rs"));
}

#[test]
fn prints_authored_definition_shape_errors_to_stderr_when_build_fails() {
    let app = App::new();
    let binary = app.agent_binary(Some(
        "Expected the tool export \"default\" from \"tools/bad.rs\" to match the public eve shape.",
    ));
    let output = app.build(&app.succeeding_cargo(&binary));
    assert_failed_with(
        &output,
        "Expected the tool export \"default\" from \"tools/bad.rs\" to match the public eve shape.",
    );
}
