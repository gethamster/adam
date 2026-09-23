//! Port of eve's `test/scenarios/dev-command-url.scenario.test.ts` ("runCli dev URL support").
//!
//! eve drives `runCli` in-process with a mocked `runDevelopmentTui`. Here the argument surface
//! (`--url`, `-u`, a bare URL, and the flag conflicts) runs through the real `adam` binary, whose
//! terminal is not interactive, so it announces its target and returns without a UI; the TUI
//! attachment itself runs in-process through `dev::run` with a recording [`TuiBridge`].
//!
//! Not ported: "loads local development env files before connecting". eve loads the app's
//! `.env*` files into its process before handing a remote target to the TUI; `adam dev <url>`
//! passes the TUI the process environment as it is (adam's CLI never mutates its own
//! environment, and its dev env files reach only the worker processes it spawns).
#![allow(clippy::disallowed_methods)]

use std::process::{Command, Output};

use adam_cli::bridge::{PlainTerminalSetupBridge, TuiAttachOptions, TuiBridge};
use adam_cli::dev::{DevOptions, run};
use parking_lot::Mutex;

fn adam(args: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    for marker in adam_setup::primitives::CODING_AGENT_ENV_MARKERS {
        command.env_remove(marker);
    }
    command
        .current_dir(dir.path())
        .args(args)
        .env("NO_COLOR", "1")
        .env("ADAM_TELEMETRY_DISABLED", "1")
        .stdin(std::process::Stdio::null())
        .output()
        .expect("run adam")
}

fn stdout(output: &Output) -> String {
    adam_tui::terminal_text::strip_ansi(&String::from_utf8_lossy(&output.stdout))
}

/// Records the options the dev command attaches the TUI with (eve's `runDevelopmentTui` mock).
#[derive(Default)]
struct RecordingTui {
    attached: Mutex<Vec<(String, bool)>>,
}

#[async_trait::async_trait(?Send)]
impl TuiBridge for RecordingTui {
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()> {
        self.attached
            .lock()
            .push((options.server_url.clone(), options.remote));
        Ok(())
    }
}

/// "connects the default terminal UI with %s", once per form.
fn connects_the_default_terminal_ui_with(args: &[&str], options: DevOptions) {
    // The argument surface: every form announces the remote target.
    let output = adam(args);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let out = stdout(&output);
    assert!(out.contains("↗ remote mode targeting example.com"), "{out}");

    // The attachment: an interactive terminal connects the TUI to the remote target and never
    // starts a local host.
    let tui = RecordingTui::default();
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let code = runtime
        .block_on(run(
            dir.path().to_str().unwrap(),
            options,
            &PlainTerminalSetupBridge::default(),
            &tui,
        ))
        .unwrap();
    assert_eq!(code, 0);
    assert_eq!(
        *tui.attached.lock(),
        vec![("https://example.com/".to_string(), true)]
    );
}

#[test]
fn connects_the_default_terminal_ui_with_url() {
    connects_the_default_terminal_ui_with(
        &["dev", "--url", "https://example.com"],
        DevOptions {
            url: Some("https://example.com/".into()),
            ..Default::default()
        },
    );
}

#[test]
fn connects_the_default_terminal_ui_with_u() {
    connects_the_default_terminal_ui_with(
        &["dev", "-u", "https://example.com"],
        DevOptions {
            url: Some("https://example.com/".into()),
            ..Default::default()
        },
    );
}

#[test]
fn connects_the_default_terminal_ui_with_bare_url() {
    connects_the_default_terminal_ui_with(
        &["dev", "https://example.com"],
        DevOptions {
            bare_url: Some("https://example.com".into()),
            ..Default::default()
        },
    );
}

#[test]
fn rejects_local_server_flags_when_using_url() {
    let output = adam(&["dev", "--url", "https://example.com", "--port", "3000"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("The --port option cannot be used with --url."),
        "{stderr}"
    );
}
