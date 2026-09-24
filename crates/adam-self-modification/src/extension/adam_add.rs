//! Running `adam add` for a local installation (`extension/eve-add.ts`).
//!
//! The argv shape is fixed here rather than composed by a caller: the subcommand, the interaction
//! mode, and the setup opt-out are the constraints that make this safe to expose, so none of them
//! is a parameter. `--skip-setup` is redundant given the split rule, which reads the cached
//! catalog index while the manifest is fetched fresh at install; if the two ever disagree, this
//! flag is what keeps a setup flow from starting in a process with no way to answer it.
//!
//! eve spawns `node <eve-bin>` resolved from the application's own dependency graph, never a
//! `PATH` lookup, because a `PATH` hit could be any version. adam's equivalent anchor is
//! `<app_root>/.adam/bin/adam`, the executable `adam dev` materializes for the project; a `PATH`
//! lookup is refused for the same reason.

use std::path::{Path, PathBuf};
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use serde::{Deserialize, Serialize};

/// An install runs the project's build tooling, which is slow but not unbounded. The cap exists so
/// a wedged child cannot hold the authored-source watcher suspended for the rest of the session.
pub const INSTALL_TIMEOUT: Duration = Duration::from_secs(10 * 60);
/// How long a cancelled install's child gets to exit after a polite `SIGTERM` before it is killed
/// outright. `run_adam_add` waits for the child to actually close rather than resolving as soon as
/// the signal is sent, matching eve's `controlledSpawn`-observed abort semantics.
pub const TERMINATION_GRACE: Duration = Duration::from_secs(5);
/// How often the grace period polls the child for its exit status.
const TERMINATION_POLL: Duration = Duration::from_millis(50);
/// Enough to retain the terminal protocol event without accumulating child output indefinitely.
pub const OUTPUT_LIMIT: usize = 64_000;
/// Where `adam dev` materializes the project's own CLI.
pub const ADAM_EXECUTABLE_RELATIVE_PATH: &str = ".adam/bin/adam";
/// `failureCode` the CLI reports when the lockfile would have to change.
pub const LOCK_POLICY_FAILURE_CODE: &str = "cargo_lock_policy";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdamAddOutcome {
    Installed,
    /// The child ended in a state that needs a terminal (a setup question).
    Blocked {
        message: String,
    },
    Failed {
        message: String,
        changed: Option<Vec<String>>,
    },
}

/// The one terminal event `adam add --non-interactive` prints.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeadlessEvent {
    #[serde(default)]
    pub version: Option<u32>,
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(default)]
    pub item: Option<String>,
    #[serde(default)]
    pub completed_items: Option<Vec<String>>,
    #[serde(default)]
    pub deployment_required: Option<bool>,
    #[serde(default)]
    pub installed: Option<bool>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub question: Option<serde_json::Value>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub user_code: Option<String>,
    #[serde(default)]
    pub failure_code: Option<String>,
    #[serde(default)]
    pub rolled_back: Option<bool>,
    #[serde(default)]
    pub changed: Option<Vec<String>>,
}

/// The terminal event types the protocol defines.
const TERMINAL_EVENT_TYPES: [&str; 5] = [
    "completed",
    "blocked",
    "failed",
    "cancelled",
    "external_action",
];

/// Reads the one terminal event out of mixed child output. The registry client writes its own
/// progress to the same streams, so this scans for the JSON line rather than assuming NDJSON.
pub fn read_terminal_headless_event(output: &str) -> Option<HeadlessEvent> {
    let mut terminal = None;
    for line in output.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(event) = serde_json::from_str::<HeadlessEvent>(trimmed) else {
            continue;
        };
        if event.version == Some(1) && TERMINAL_EVENT_TYPES.contains(&event.event_type.as_str()) {
            terminal = Some(event);
        }
    }
    terminal
}

/// What a spawned child reported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildOutcome {
    /// `None` when the child was terminated by a signal.
    pub code: Option<i32>,
    /// Interleaved stdout and stderr, capped at [`OUTPUT_LIMIT`] trailing bytes.
    pub output: String,
}

/// Minimal spawn surface, injectable so tests need no real child process (eve's `SpawnLike`).
pub trait AddRunner: Send + Sync {
    fn run(
        &self,
        executable: PathBuf,
        args: Vec<String>,
        cwd: PathBuf,
        abort: Option<CancelToken>,
    ) -> BoxFuture<'_, Result<ChildOutcome, String>>;
}

/// Spawns the real child process.
pub struct ProcessAddRunner;

impl AddRunner for ProcessAddRunner {
    fn run(
        &self,
        executable: PathBuf,
        args: Vec<String>,
        cwd: PathBuf,
        abort: Option<CancelToken>,
    ) -> BoxFuture<'_, Result<ChildOutcome, String>> {
        Box::pin(async move {
            use tokio::io::AsyncReadExt;

            let mut child = tokio::process::Command::new(&executable)
                .args(&args)
                .current_dir(&cwd)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .map_err(|error| error.to_string())?;

            let mut stdout = child.stdout.take().expect("stdout is piped");
            let mut stderr = child.stderr.take().expect("stderr is piped");
            let stdout_task = tokio::spawn(async move {
                let mut buf = Vec::new();
                let _ = stdout.read_to_end(&mut buf).await;
                buf
            });
            let stderr_task = tokio::spawn(async move {
                let mut buf = Vec::new();
                let _ = stderr.read_to_end(&mut buf).await;
                buf
            });

            let status = match abort {
                Some(abort) => {
                    tokio::select! {
                        result = tokio::time::timeout(INSTALL_TIMEOUT, child.wait()) => {
                            Some(result.map_err(|_| "timed out".to_string())?)
                        }
                        () = abort.cancelled() => None,
                    }
                }
                None => Some(
                    tokio::time::timeout(INSTALL_TIMEOUT, child.wait())
                        .await
                        .map_err(|_| "timed out".to_string())?,
                ),
            };

            // Cancelled: politely terminate and wait for the child to actually close (eve's
            // abort-listener semantics) rather than settling as soon as the signal is sent.
            let Some(status) = status else {
                terminate_child(&mut child).await;
                stdout_task.abort();
                stderr_task.abort();
                return Err("cancelled".to_string());
            };
            let status = status.map_err(|error| error.to_string())?;

            let stdout_bytes = stdout_task.await.unwrap_or_default();
            let stderr_bytes = stderr_task.await.unwrap_or_default();
            let mut text = String::from_utf8_lossy(&stdout_bytes).to_string();
            text.push_str(&String::from_utf8_lossy(&stderr_bytes));
            Ok(ChildOutcome {
                code: status.code(),
                output: cap_output(&text),
            })
        })
    }
}

/// Sends the child a polite `SIGTERM` and waits up to [`TERMINATION_GRACE`] for it to exit,
/// escalating to a hard kill only if it ignores the signal.
async fn terminate_child(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(id) = child.id() {
        send_sigterm(id);
    }
    #[cfg(not(unix))]
    let _ = child.start_kill();

    let deadline = tokio::time::Instant::now() + TERMINATION_GRACE;
    loop {
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => return,
            Ok(None) => {}
        }
        if tokio::time::Instant::now() >= deadline {
            let _ = child.start_kill();
            let _ = child.wait().await;
            return;
        }
        tokio::time::sleep(TERMINATION_POLL).await;
    }
}

#[cfg(unix)]
fn send_sigterm(id: u32) {
    // This crate forbids unsafe code, so the signal is delegated to `kill(1)`, which every
    // supported host has, rather than an unsafe `libc::kill` call.
    let _ = std::process::Command::new("kill")
        .arg("-TERM")
        .arg(id.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
}

fn cap_output(value: &str) -> String {
    if value.len() <= OUTPUT_LIMIT {
        return value.to_string();
    }
    let start = value.len() - OUTPUT_LIMIT;
    let start = (start..value.len())
        .find(|index| value.is_char_boundary(*index))
        .unwrap_or(value.len());
    value[start..].to_string()
}

/// Resolves the `adam` executable from the project itself, never a `PATH` lookup.
pub async fn resolve_adam_executable(app_root: &Path) -> Result<PathBuf, String> {
    let executable = app_root.join(ADAM_EXECUTABLE_RELATIVE_PATH);
    if !executable.starts_with(app_root) {
        return Err("The project's adam executable resolves outside the project.".to_string());
    }
    if !tokio::fs::try_exists(&executable).await.unwrap_or(false) {
        return Err(format!(
            "The adam CLI is not available under {}, so registry items cannot be installed from here.",
            app_root.display()
        ));
    }
    Ok(executable)
}

/// Inputs to [`run_adam_add`].
pub struct RunAdamAddInput<'a> {
    pub address: &'a str,
    pub app_root: &'a Path,
    pub abort: Option<CancelToken>,
    pub runner: &'a dyn AddRunner,
}

/// Runs `adam add <address> --non-interactive --skip-setup` in `app_root`.
pub async fn run_adam_add(input: RunAdamAddInput<'_>) -> AdamAddOutcome {
    let executable = match resolve_adam_executable(input.app_root).await {
        Ok(executable) => executable,
        Err(message) => {
            return AdamAddOutcome::Failed {
                message,
                changed: None,
            };
        }
    };
    let args = vec![
        "add".to_string(),
        input.address.to_string(),
        "--non-interactive".to_string(),
        "--skip-setup".to_string(),
    ];
    let outcome = input
        .runner
        .run(
            executable,
            args,
            input.app_root.to_path_buf(),
            input.abort.clone(),
        )
        .await;
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(message) if message == "cancelled" => {
            return AdamAddOutcome::Failed {
                message: format!("Installing {} was cancelled.", input.address),
                changed: None,
            };
        }
        Err(message) if message == "timed out" => {
            return AdamAddOutcome::Failed {
                message: format!(
                    "Installing {} did not finish within {} minutes.",
                    input.address,
                    INSTALL_TIMEOUT.as_secs() / 60
                ),
                changed: None,
            };
        }
        Err(_) => {
            return AdamAddOutcome::Failed {
                message: format!(
                    "Could not run `adam add {}`. Run the command in a terminal for details.",
                    input.address
                ),
                changed: None,
            };
        }
    };
    classify_child_outcome(input.address, &outcome)
}

/// Turns one child outcome into the model-facing result. Raw child output is never relayed.
pub fn classify_child_outcome(address: &str, outcome: &ChildOutcome) -> AdamAddOutcome {
    let event = read_terminal_headless_event(&outcome.output);
    let matches_item = |event: &HeadlessEvent| event.item.as_deref() == Some(address);
    match event {
        Some(ref event)
            if outcome.code == Some(0)
                && event.event_type == "completed"
                && matches_item(event) =>
        {
            AdamAddOutcome::Installed
        }
        Some(ref event) if event.event_type == "blocked" && matches_item(event) => {
            AdamAddOutcome::Blocked {
                message: format!(
                    "Installing {address} stopped for input that only a terminal can supply."
                ),
            }
        }
        Some(ref event)
            if event.event_type == "failed" && matches_item(event) && event.message.is_some() =>
        {
            let reason = if event.failure_code.as_deref() == Some(LOCK_POLICY_FAILURE_CODE) {
                "Dependency installation stopped because the lockfile would have to change. Run `cargo update` in a terminal, then retry the adam add command."
            } else {
                "Dependency installation failed. Retry the adam add command in a terminal for details."
            };
            let changed = sanitize_changed(event.changed.as_deref().unwrap_or_default());
            let message = if event.rolled_back == Some(true) {
                format!("{reason} Project files were restored.")
            } else if changed.is_empty() {
                format!("{reason} The install may have partially changed the project.")
            } else {
                format!(
                    "{reason} The install partially changed: {}. Restore those files, then retry.",
                    changed.join(", ")
                )
            };
            AdamAddOutcome::Failed {
                message,
                changed: if changed.is_empty() {
                    None
                } else {
                    Some(changed)
                },
            }
        }
        _ => AdamAddOutcome::Failed {
            message: format!(
                "`adam add {address}` failed and may have partially changed the project. Run it in a terminal for details."
            ),
            changed: None,
        },
    }
}

/// An untrusted child names paths; only plain, bounded, relative ones are relayed.
fn sanitize_changed(changed: &[String]) -> Vec<String> {
    changed
        .iter()
        .filter(|path| {
            path.len() <= 300
                && !path.contains("..")
                && !path.is_empty()
                && path.chars().all(|c| {
                    c.is_ascii_alphanumeric()
                        || matches!(c, '_' | '@' | '+' | '.' | '/' | ' ' | '-')
                })
        })
        .cloned()
        .collect()
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use parking_lot::Mutex;

    /// A child process that emits the given output and exit code (eve's `fakeSpawn`).
    pub struct FakeRunner {
        pub calls: Mutex<Vec<(PathBuf, Vec<String>, PathBuf)>>,
        pub code: Option<i32>,
        pub output: String,
        pub cancelled: bool,
    }

    impl FakeRunner {
        pub fn new(code: i32, output: &str) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                code: Some(code),
                output: output.to_string(),
                cancelled: false,
            }
        }

        pub fn cancelled() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                code: None,
                output: String::new(),
                cancelled: true,
            }
        }

        pub fn calls(&self) -> Vec<(PathBuf, Vec<String>, PathBuf)> {
            self.calls.lock().clone()
        }
    }

    impl AddRunner for FakeRunner {
        fn run(
            &self,
            executable: PathBuf,
            args: Vec<String>,
            cwd: PathBuf,
            _abort: Option<CancelToken>,
        ) -> BoxFuture<'_, Result<ChildOutcome, String>> {
            self.calls.lock().push((executable, args, cwd));
            let cancelled = self.cancelled;
            let outcome = ChildOutcome {
                code: self.code,
                output: self.output.clone(),
            };
            Box::pin(async move {
                if cancelled {
                    return Err("cancelled".to_string());
                }
                Ok(outcome)
            })
        }
    }

    pub const COMPLETED: &str = r#"{"version":1,"type":"completed","item":"extension/browserbase","completedItems":["extension/browserbase"]}"#;

    /// An application root with the project's own `adam` executable materialized.
    pub async fn app_root() -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        let executable = root.path().join(ADAM_EXECUTABLE_RELATIVE_PATH);
        tokio::fs::create_dir_all(executable.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&executable, "#!/bin/sh\n").await.unwrap();
        root
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;

    #[test]
    fn finds_the_terminal_event_among_the_registry_clients_own_output() {
        let event = read_terminal_headless_event(
            &[
                "Checking registry.",
                r#"{"version":1,"type":"progress","message":"Installed x"}"#,
                COMPLETED,
                "+ KEY",
            ]
            .join("\n"),
        )
        .unwrap();
        assert_eq!(event.event_type, "completed");
    }

    #[test]
    fn reads_an_external_action_continuation() {
        let event = read_terminal_headless_event(
            r#"{"version":1,"type":"external_action","message":"Authorize GitHub.","url":"https://github.com/login/device"}"#,
        )
        .unwrap();
        assert_eq!(event.event_type, "external_action");
        assert_eq!(
            event.url.as_deref(),
            Some("https://github.com/login/device")
        );
    }

    #[test]
    fn ignores_lines_that_are_not_json() {
        assert_eq!(read_terminal_headless_event("not json\n{broken\n"), None);
    }

    #[test]
    fn keeps_the_last_terminal_event() {
        let event = read_terminal_headless_event(
            &[
                r#"{"version":1,"type":"cancelled","item":"a"}"#,
                r#"{"version":1,"type":"failed","item":"a","message":"boom"}"#,
            ]
            .join("\n"),
        )
        .unwrap();
        assert_eq!(event.event_type, "failed");
        assert_eq!(event.message.as_deref(), Some("boom"));
    }

    #[tokio::test]
    async fn installs_with_a_fixed_argv() {
        let root = app_root().await;
        let runner = FakeRunner::new(0, &format!("Something from the registry\n{COMPLETED}\n"));
        let outcome = run_adam_add(RunAdamAddInput {
            address: "extension/browserbase",
            app_root: root.path(),
            abort: None,
            runner: &runner,
        })
        .await;
        assert_eq!(outcome, AdamAddOutcome::Installed);
        let calls = runner.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1,
            vec![
                "add",
                "extension/browserbase",
                "--non-interactive",
                "--skip-setup"
            ]
        );
        assert_eq!(calls[0].2, root.path());
        assert_eq!(calls[0].0, root.path().join(ADAM_EXECUTABLE_RELATIVE_PATH));
    }

    #[tokio::test]
    async fn refuses_to_run_without_the_projects_own_executable() {
        let root = tempfile::tempdir().unwrap();
        let runner = FakeRunner::new(0, COMPLETED);
        let outcome = run_adam_add(RunAdamAddInput {
            address: "extension/browserbase",
            app_root: root.path(),
            abort: None,
            runner: &runner,
        })
        .await;
        assert!(matches!(outcome, AdamAddOutcome::Failed { .. }));
        assert!(runner.calls().is_empty());
    }

    #[tokio::test]
    async fn reports_a_cancelled_child() {
        let root = app_root().await;
        let runner = FakeRunner::cancelled();
        let outcome = run_adam_add(RunAdamAddInput {
            address: "extension/browserbase",
            app_root: root.path(),
            abort: None,
            runner: &runner,
        })
        .await;
        assert_eq!(
            outcome,
            AdamAddOutcome::Failed {
                message: "Installing extension/browserbase was cancelled.".into(),
                changed: None,
            }
        );
    }

    #[test]
    fn does_not_relay_child_output_when_the_child_does_not_report_completion() {
        let outcome = classify_child_outcome(
            "extension/browserbase",
            &ChildOutcome {
                code: Some(1),
                output: "secret-child-output\n".into(),
            },
        );
        let AdamAddOutcome::Failed { message, changed } = outcome else {
            panic!("expected a failure");
        };
        assert!(
            message.contains("may have partially changed the project"),
            "{message}"
        );
        assert!(!message.contains("secret-child-output"), "{message}");
        assert_eq!(changed, None);
    }

    #[test]
    fn returns_a_sanitized_structured_failure_and_its_partial_changes() {
        let event = serde_json::json!({
            "version": 1,
            "type": "failed",
            "item": "extension/browserbase",
            "completedItems": [],
            "message": "untrusted child message",
            "failureCode": LOCK_POLICY_FAILURE_CODE,
            "changed": ["Cargo.toml", "../escape", "ok/../bad"],
        });
        let outcome = classify_child_outcome(
            "extension/browserbase",
            &ChildOutcome {
                code: Some(1),
                output: format!("token=secret-child-output\n{event}"),
            },
        );
        let AdamAddOutcome::Failed { message, changed } = outcome else {
            panic!("expected a failure");
        };
        assert_eq!(changed, Some(vec!["Cargo.toml".to_string()]));
        assert!(
            message.contains("lockfile would have to change"),
            "{message}"
        );
        assert!(!message.contains("untrusted child message"), "{message}");
        assert!(!message.contains("secret-child-output"), "{message}");
    }

    #[test]
    fn hands_over_an_install_the_child_reports_as_blocked() {
        let outcome = classify_child_outcome(
            "extension/browserbase",
            &ChildOutcome {
                code: Some(2),
                output: r#"{"version":1,"type":"blocked","item":"extension/browserbase","message":"Setup needs an answer."}"#.into(),
            },
        );
        assert_eq!(
            outcome,
            AdamAddOutcome::Blocked {
                message:
                    "Installing extension/browserbase stopped for input that only a terminal can supply."
                        .into()
            }
        );
    }

    #[test]
    fn caps_retained_child_output() {
        let capped = cap_output(&"a".repeat(OUTPUT_LIMIT + 10));
        assert_eq!(capped.len(), OUTPUT_LIMIT);
    }

    /// Ported from eve's `controlledSpawn`-driven "waits for a cancelled child to close before
    /// releasing the install": a real child that traps `SIGTERM` and takes a moment to exit proves
    /// `ProcessAddRunner` sends the signal and then actually waits for the close, instead of
    /// resolving as soon as the signal is sent (relying on `kill_on_drop` alone did the latter).
    ///
    /// The trap handler runs inside a short-sleep polling loop rather than one long foreground
    /// `sleep`: some sandboxes do not reliably deliver a signal into a shell blocked in a single
    /// long-running `wait4`, and this keeps the test's own timing assertion independent of that.
    #[cfg(unix)]
    #[tokio::test]
    async fn waits_for_a_cancelled_child_to_close_before_releasing_the_install() {
        let abort = CancelToken::new();
        let ready_dir = tempfile::tempdir().unwrap();
        let ready_file = ready_dir.path().join("child-ready");
        let script = format!(
            "trap 'sleep 0.3; exit 0' TERM; printf ready > '{}'; while true; do sleep 0.02; done",
            ready_file.display()
        );
        let child_abort = abort.clone();
        let install = tokio::spawn(async move {
            ProcessAddRunner
                .run(
                    PathBuf::from("/bin/sh"),
                    vec!["-c".to_string(), script],
                    std::env::temp_dir(),
                    Some(child_abort),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !ready_file.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the child installs its signal handler");
        abort.cancel();

        let start = std::time::Instant::now();
        let outcome = tokio::time::timeout(Duration::from_secs(5), install)
            .await
            .expect("the install settles once the child actually closes")
            .expect("the runner task completes");
        assert_eq!(outcome, Err("cancelled".to_string()));
        assert!(
            start.elapsed() >= Duration::from_millis(250),
            "expected the install to wait for the child's own exit, took {:?}",
            start.elapsed()
        );
    }
}
