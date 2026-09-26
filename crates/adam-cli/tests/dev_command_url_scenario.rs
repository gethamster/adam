//! Port of eve's `test/scenarios/dev-command-url.scenario.test.ts` ("runCli dev URL support").
//!
//! eve drives `runCli` in-process with a mocked `runDevelopmentTui`. Here the argument surface
//! (`--url`, `-u`, a bare URL, and the flag conflicts) runs through the real `adam` binary, whose
//! terminal is not interactive, so it announces its target and returns without a UI; the TUI
//! attachment itself runs in-process through `dev::run` with a recording [`TuiBridge`]. "loads
//! local development env files before connecting" also runs in-process (a spawned `adam`
//! subprocess exits before its effect on the environment could be observed), against
//! `dev::run`'s remote-URL branch applying `dev_environment::process_development_environment`
//! to the current process, mirroring eve's `cli/dev/run-remote.ts` loading the app's `.env*`
//! files into `process.env` before attaching the TUI.
#![allow(clippy::disallowed_methods)]

use std::process::{Command, Output};
use std::sync::Mutex as StdMutex;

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
            &adam_cli::dev::RealLocalServerLauncher,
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

/// Records the app root the dev command attached the TUI against, in addition to the server URL
/// and remote flag [`RecordingTui`] above records.
#[derive(Default)]
struct RecordingTuiWithRoot {
    attached: Mutex<Vec<(String, bool, std::path::PathBuf)>>,
}

#[async_trait::async_trait(?Send)]
impl TuiBridge for RecordingTuiWithRoot {
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()> {
        self.attached.lock().push((
            options.server_url.clone(),
            options.remote,
            options.app_root.clone(),
        ));
        Ok(())
    }
}

/// Serializes every case that mutates process-wide environment variables in this file.
static ENV_LOCK: StdMutex<()> = StdMutex::new(());

const DEV_URL_ENV_KEY: &str = "ADAM_DEV_COMMAND_URL_SCENARIO_ENV_FROM_FILE";

/// Restores an environment variable's prior value (or absence) when dropped, so a failed
/// assertion still leaves the process environment as this test found it.
struct EnvVarGuard {
    key: &'static str,
    previous: Option<String>,
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match self.previous.take() {
            // SAFETY: `ENV_LOCK` is held for the lifetime of every case touching `self.key`.
            Some(value) => unsafe { std::env::set_var(self.key, value) },
            None => unsafe { std::env::remove_var(self.key) },
        }
    }
}

#[test]
fn loads_local_development_env_files_before_connecting() {
    let _env = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _restore = EnvVarGuard {
        key: DEV_URL_ENV_KEY,
        previous: std::env::var(DEV_URL_ENV_KEY).ok(),
    };

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join(".env"),
        format!("{DEV_URL_ENV_KEY}=from-env\n"),
    )
    .unwrap();
    let canonical_app_root = dir.path().canonicalize().unwrap();

    let tui = RecordingTuiWithRoot::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let code = runtime
        .block_on(run(
            dir.path().to_str().unwrap(),
            DevOptions {
                url: Some("https://example.com/".into()),
                ..Default::default()
            },
            &PlainTerminalSetupBridge::default(),
            &tui,
            &adam_cli::dev::RealLocalServerLauncher,
        ))
        .unwrap();
    assert_eq!(code, 0);

    assert_eq!(
        std::env::var(DEV_URL_ENV_KEY).as_deref(),
        Ok("from-env"),
        "the dev command should have loaded the app's .env file into its own process"
    );
    let attached = tui.attached.lock();
    assert_eq!(attached.len(), 1);
    let (server_url, remote, app_root) = &attached[0];
    assert_eq!(server_url, "https://example.com/");
    assert!(remote);
    assert_eq!(app_root.canonicalize().unwrap(), canonical_app_root);
}
