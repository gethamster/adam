//! The deploy-driver seam (the adam replacement for eve's
//! `setup/primitives/run-vercel.ts` + `setup/vercel-deployment.ts`).
//!
//! eve has exactly one deploy target and reaches it through the `vercel` CLI.
//! adam has four, so the CLI invocation, the files a target needs on disk, the
//! preflight check and the "where is it serving?" probe become one trait with
//! four implementations. Everything above this seam — the link box, the deploy
//! box, the deploy and link flows — is target-agnostic, exactly as eve's is.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;

use async_trait::async_trait;
use serde_json::Value;

use crate::ask::Question;
use crate::deploy::{DeployConfig, DeployLink, DeployTargetKind};
use crate::deploy_failure::{CaptureFailure, CaptureResult};
use crate::primitives::process_abort::{AbortableExit, wait_with_abort};
use crate::primitives::process_output::{
    ProcessOutputBuffer, ProcessOutputHandler, ProcessOutputStream,
};
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// The default port a deployed agent serves on.
pub const DEFAULT_AGENT_PORT: u16 = 8080;

/// Everything a driver needs for one operation.
pub struct DeployRequest<'a> {
    pub project_root: &'a Path,
    pub link: &'a DeployLink,
    /// Gates every interactive tool invocation.
    pub headless: bool,
    /// Streams tool output to the rail log.
    pub on_output: Option<ProcessOutputHandler>,
    pub signal: &'a Signal,
}

impl DeployRequest<'_> {
    /// The binary name a generated artifact runs, defaulting to the link name.
    pub fn binary(&self) -> String {
        self.link.name.replace('.', "-")
    }

    /// The port the target exposes.
    pub fn port(&self) -> u16 {
        self.link.config.port.unwrap_or(DEFAULT_AGENT_PORT)
    }

    /// The members deployed together when the project is an `agents/` workspace root (see
    /// [`workspace_agent_names`]); empty for a single agent.
    pub fn workspace_agents(&self) -> Vec<String> {
        workspace_agent_names(self.project_root)
    }
}

/// The members of the `agents/` workspace rooted at `project_root`, sorted: every
/// `agents/<name>/agent` directory, when the root has no `agent/` of its own (eve's strict
/// hostless workspace, `resolveEveProjectContext`). A workspace deploy ships one binary that
/// serves them all with `serve --workspace`, each under `/eve/<name>`.
pub fn workspace_agent_names(project_root: &Path) -> Vec<String> {
    if project_root.join("agent").is_dir() {
        return Vec::new();
    }
    let Ok(entries) = std::fs::read_dir(project_root.join("agents")) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.path().join("agent").is_dir())
        .filter_map(|entry| entry.file_name().to_str().map(str::to_string))
        .collect();
    names.sort();
    names
}

/// eve `buildAgentWorkspace`'s refusal of a hand-authored service graph, for the file a target
/// would otherwise leave untouched: generated workspace agents cannot be composed into it.
pub fn authored_service_graph_error(file: &str) -> SetupError {
    SetupError::message(format!(
        "This project defines its service graph in {file}. Run every agent from one service with `<binary> serve --workspace`, manually define a service per agent, or run `adam build` from an individual agent directory and deploy its binary yourself."
    ))
}

/// Files a driver materialized (eve reports the same written/skipped split for
/// package-manager-owned configuration).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreparedFiles {
    pub written: Vec<String>,
    /// Present already and therefore left untouched: a deploy artifact the user
    /// edited is theirs.
    pub skipped: Vec<String>,
}

impl PreparedFiles {
    pub fn changed(&self) -> bool {
        !self.written.is_empty()
    }
}

/// Whether a target's tooling is usable on this host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeployPreflight {
    Ready,
    /// The tool is missing; `command` installs or provides it.
    ToolMissing {
        tool: String,
        command: String,
    },
    /// The tool is present but the user is not signed in.
    LoggedOut {
        tool: String,
        command: String,
    },
    /// The tool could not be probed at all.
    Unavailable {
        reason: String,
    },
}

impl DeployPreflight {
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
}

/// What one deploy produced.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeployOutcome {
    pub deployed: bool,
    pub production_url: Option<String>,
    /// A one-line explanation when `deployed` is false.
    pub detail: Option<String>,
}

/// One self-host deploy target.
#[async_trait]
pub trait DeployDriver: Send + Sync {
    fn kind(&self) -> DeployTargetKind;

    /// The questions `link` asks to fill this target's [`DeployConfig`].
    /// They travel the ordinary ask channel, so flags and the headless base
    /// answer them exactly as they answer every other setup question.
    fn link_questions(&self, agent_name: &str) -> Vec<Question>;

    /// Folds the answers to [`DeployDriver::link_questions`] into a config.
    fn config_from_answers(&self, answers: &BTreeMap<String, Value>) -> SetupResult<DeployConfig>;

    /// Materializes the target's files idempotently. Existing files are
    /// reported as skipped, never overwritten.
    async fn prepare(&self, request: &DeployRequest<'_>) -> SetupResult<PreparedFiles>;

    /// Whether the target's tooling is usable on this host.
    async fn preflight(&self, request: &DeployRequest<'_>) -> SetupResult<DeployPreflight>;

    /// Runs the deploy.
    async fn deploy(&self, request: &DeployRequest<'_>) -> SetupResult<DeployOutcome>;

    /// Where the deployment currently serves, if the target can say.
    async fn production_url(&self, request: &DeployRequest<'_>) -> Option<String>;
}

/// The driver that owns `kind` (eve `getPackageManagerStrategy`'s shape).
pub fn driver_for(kind: DeployTargetKind) -> &'static dyn DeployDriver {
    match kind {
        DeployTargetKind::Docker => &super::docker::DockerDriver,
        DeployTargetKind::Systemd => &super::systemd::SystemdDriver,
        DeployTargetKind::Fly => &super::fly::FlyDriver,
        DeployTargetKind::Ssh => &super::ssh::SshDriver,
    }
}

/// Writes `path` only when it does not already exist, recording which happened.
pub async fn write_once(
    project_root: &Path,
    relative_path: &str,
    contents: &str,
    files: &mut PreparedFiles,
) -> SetupResult<()> {
    let path = project_root.join(relative_path);
    if tokio::fs::metadata(&path).await.is_ok() {
        files.skipped.push(relative_path.to_string());
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| SetupError::io(format!("create {}", parent.display()), error))?;
    }
    tokio::fs::write(&path, contents)
        .await
        .map_err(|error| SetupError::io(format!("write {}", path.display()), error))?;
    files.written.push(relative_path.to_string());
    Ok(())
}

/// Renders one embedded minijinja template.
pub fn render_template(name: &str, source: &str, context: Value) -> SetupResult<String> {
    let mut environment = minijinja::Environment::new();
    environment
        .add_template(name, source)
        .map_err(|error| SetupError::message(format!("template {name}: {error}")))?;
    let template = environment
        .get_template(name)
        .map_err(|error| SetupError::message(format!("template {name}: {error}")))?;
    template
        .render(context)
        .map_err(|error| SetupError::message(format!("template {name}: {error}")))
}

/// The directory a tool runs in: the project root, or its nearest existing
/// ancestor before scaffold creates it (eve `spawnVercel`'s cwd fallback), so
/// a missing directory is never misreported as a missing tool.
async fn tool_cwd(project_root: &Path) -> std::path::PathBuf {
    for candidate in project_root.ancestors() {
        if tokio::fs::metadata(candidate)
            .await
            .is_ok_and(|metadata| metadata.is_dir())
        {
            return candidate.to_path_buf();
        }
    }
    project_root.to_path_buf()
}

/// `program args...` as the diagnostics name it.
fn command_label(program: &str, args: &[String]) -> String {
    std::iter::once(program)
        .chain(args.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}

/// eve's exit diagnostic: the code, or an abort when a signal killed it.
fn exit_diagnostic(label: &str, status: &std::process::ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("{label} exited with code {code}."),
        None => format!("{label} was aborted."),
    }
}

/// Runs one deploy-tool command, streaming its output, and reports success.
/// A failed exit is reported through the output handler after the tool's own
/// output (eve `runVercel`).
pub async fn run_tool(
    program: &str,
    args: &[String],
    request: &DeployRequest<'_>,
) -> SetupResult<bool> {
    request.signal.throw_if_aborted()?;
    let mut command = tokio::process::Command::new(program);
    command
        .args(args)
        .current_dir(tool_cwd(request.project_root).await)
        .stdin(if request.headless {
            Stdio::null()
        } else {
            Stdio::inherit()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(SetupError::io(format!("spawn {program}"), error)),
    };
    let mut buffer = request.on_output.clone().map(ProcessOutputBuffer::new);
    // The output is drained while the exit is awaited, so a cancellation
    // reaches the child even while it holds its pipes open (eve passes the
    // signal to `spawn`); an aborted run drops the rest of its output rather
    // than reporting a stale failure line.
    let (stdout, stderr) = (child.stdout.take(), child.stderr.take());
    let exit = {
        let output = pump(stdout, stderr, buffer.as_mut(), None);
        tokio::pin!(output);
        let wait = wait_with_abort(&mut child, request.signal);
        tokio::pin!(wait);
        let mut drained = false;
        let exit = loop {
            tokio::select! {
                () = &mut output, if !drained => drained = true,
                exit = &mut wait => break exit,
            }
        };
        if !drained && matches!(exit, Ok(AbortableExit::Exited(_))) {
            output.await;
        }
        exit
    }
    .map_err(|error| SetupError::io(format!("wait for {program}"), error))?;
    if let Some(buffer) = buffer.as_mut() {
        buffer.flush();
    }
    match exit {
        AbortableExit::Exited(status) => {
            if !status.success()
                && let Some(on_output) = &request.on_output
            {
                on_output(&crate::primitives::process_output::ProcessOutputLine {
                    stream: ProcessOutputStream::Stderr,
                    text: exit_diagnostic(&command_label(program, args), &status),
                });
            }
            Ok(status.success())
        }
        AbortableExit::Aborted => Err(SetupError::Cancelled),
    }
}

/// Runs one deploy-tool command and captures its output for interpretation
/// (eve `captureVercel`).
pub async fn capture_tool(
    program: &str,
    args: &[String],
    request: &DeployRequest<'_>,
) -> SetupResult<CaptureResult> {
    request.signal.throw_if_aborted()?;
    let output = tokio::process::Command::new(program)
        .args(args)
        .current_dir(tool_cwd(request.project_root).await)
        .stdin(Stdio::null())
        .output()
        .await;
    let output = match output {
        Ok(output) => output,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CaptureResult::Failed {
                failure: CaptureFailure {
                    stdout: String::new(),
                    stderr: String::new(),
                    message: format!("{program} was not found on this host."),
                },
            });
        }
        Err(error) => return Err(SetupError::io(format!("run {program}"), error)),
    };
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    Ok(if output.status.success() {
        CaptureResult::Ok { stdout }
    } else {
        CaptureResult::Failed {
            failure: CaptureFailure {
                message: exit_diagnostic(&command_label(program, args), &output.status),
                stdout,
                stderr,
            },
        }
    })
}

/// Whether `program` resolves on this host.
pub async fn tool_available(program: &str) -> bool {
    tokio::process::Command::new(program)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|status| status.success())
}

/// Drains a child's stdout and stderr concurrently.
///
/// The two streams must be raced, never read in sequence: a child that writes
/// only to stderr while holding stdout open would otherwise block the reader
/// forever on stdout.
async fn pump(
    mut stdout: Option<tokio::process::ChildStdout>,
    mut stderr: Option<tokio::process::ChildStderr>,
    mut buffer: Option<&mut ProcessOutputBuffer>,
    mut collected: Option<&mut String>,
) {
    use tokio::io::AsyncReadExt;
    let mut stdout_chunk = [0_u8; 4096];
    let mut stderr_chunk = [0_u8; 4096];
    loop {
        match (stdout.as_mut(), stderr.as_mut()) {
            (None, None) => break,
            (Some(out), None) => match out.read(&mut stdout_chunk).await {
                Ok(0) | Err(_) => stdout = None,
                Ok(read) => on_stdout(
                    &stdout_chunk[..read],
                    buffer.as_deref_mut(),
                    collected.as_deref_mut(),
                ),
            },
            (None, Some(err)) => match err.read(&mut stderr_chunk).await {
                Ok(0) | Err(_) => stderr = None,
                Ok(read) => on_stderr(&stderr_chunk[..read], buffer.as_deref_mut()),
            },
            (Some(out), Some(err)) => {
                tokio::select! {
                    result = out.read(&mut stdout_chunk) => match result {
                        Ok(0) | Err(_) => stdout = None,
                        Ok(read) => on_stdout(
                            &stdout_chunk[..read],
                            buffer.as_deref_mut(),
                            collected.as_deref_mut(),
                        ),
                    },
                    result = err.read(&mut stderr_chunk) => match result {
                        Ok(0) | Err(_) => stderr = None,
                        Ok(read) => on_stderr(&stderr_chunk[..read], buffer.as_deref_mut()),
                    },
                }
            }
        }
    }
}

fn on_stdout(
    chunk: &[u8],
    buffer: Option<&mut ProcessOutputBuffer>,
    collected: Option<&mut String>,
) {
    if let Some(buffer) = buffer {
        buffer.write(ProcessOutputStream::Stdout, chunk);
    }
    if let Some(collected) = collected {
        collected.push_str(&String::from_utf8_lossy(chunk));
    }
}

fn on_stderr(chunk: &[u8], buffer: Option<&mut ProcessOutputBuffer>) {
    if let Some(buffer) = buffer {
        buffer.write(ProcessOutputStream::Stderr, chunk);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployConfig;

    fn link() -> DeployLink {
        DeployLink {
            target: DeployTargetKind::Docker,
            name: "my.agent".to_string(),
            config: DeployConfig::default(),
        }
    }

    #[test]
    fn every_kind_has_a_driver() {
        for kind in DeployTargetKind::ALL {
            assert_eq!(driver_for(kind).kind(), kind);
        }
    }

    #[test]
    fn the_binary_name_is_path_safe() {
        let link = link();
        let signal = Signal::none();
        let request = DeployRequest {
            project_root: Path::new("/tmp"),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        assert_eq!(request.binary(), "my-agent");
        assert_eq!(request.port(), DEFAULT_AGENT_PORT);
    }

    #[test]
    fn a_workspace_root_lists_its_members_and_a_single_agent_lists_none() {
        let dir = tempfile::tempdir().expect("tempdir");
        for name in ["support2", "research", "support"] {
            std::fs::create_dir_all(dir.path().join("agents").join(name).join("agent"))
                .expect("mkdir");
        }
        std::fs::create_dir_all(dir.path().join("agents/notes")).expect("mkdir");
        assert_eq!(
            workspace_agent_names(dir.path()),
            ["research", "support", "support2"]
        );
        std::fs::create_dir_all(dir.path().join("agent")).expect("mkdir");
        assert!(workspace_agent_names(dir.path()).is_empty());
    }

    #[tokio::test]
    async fn write_once_never_overwrites() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut files = PreparedFiles::default();
        write_once(dir.path(), "Dockerfile", "first", &mut files)
            .await
            .expect("write");
        assert_eq!(files.written, vec!["Dockerfile".to_string()]);
        write_once(dir.path(), "Dockerfile", "second", &mut files)
            .await
            .expect("write");
        assert_eq!(files.skipped, vec!["Dockerfile".to_string()]);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("Dockerfile")).expect("read"),
            "first"
        );
    }

    #[test]
    fn renders_a_template() {
        let rendered = render_template(
            "t",
            "hello {{ name }}",
            serde_json::json!({ "name": "agent" }),
        )
        .expect("render");
        assert_eq!(rendered, "hello agent");
    }

    #[tokio::test]
    async fn a_missing_tool_is_a_clean_failure_not_an_error() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        assert!(
            !run_tool("adam-no-such-tool", &[], &request)
                .await
                .expect("run")
        );
        let captured = capture_tool("adam-no-such-tool", &[], &request)
            .await
            .expect("capture");
        assert!(!captured.is_ok());
    }

    // -----------------------------------------------------------------------
    // Ports of eve `setup/primitives/run-vercel.test.ts` onto `run_tool` /
    // `capture_tool`, with `sh` standing in for the `vercel` CLI.
    //
    // adapted (9; no adam equivalent — adam's tools spawn native binaries
    // directly with `tokio::process::Command`, with no Windows npm-shim
    // resolution step, no stdin-secrets channel, no per-command timeout, and
    // no `on_output` routing on `capture_tool`): "uses shell fallback for
    // PATH Vercel CLI shims on Windows"; "picks up a local Windows Vercel CLI
    // shim when present"; "keeps Unix invocation shell-free"; "writes
    // supplied stdin without exposing it in argv"; "settles as a failure when
    // the child closes stdin before secrets are written"; "runVercelCaptureStdout
    // settles as a failure and kills a stalled child"; "captureVercel reports
    // the timeout as a failure diagnostic, not a success"; "a clean exit
    // before the deadline disarms the kill timer"; "routes lookup stderr
    // through the output handler when the lookup fails"
    // -----------------------------------------------------------------------

    use crate::primitives::process_output::ProcessOutputLine;
    use std::sync::{Arc, Mutex};

    type Lines = Arc<Mutex<Vec<(ProcessOutputStream, String)>>>;

    fn recording_handler() -> (ProcessOutputHandler, Lines) {
        let lines: Lines = Arc::default();
        let sink = Arc::clone(&lines);
        let handler: ProcessOutputHandler = Arc::new(move |line: &ProcessOutputLine| {
            sink.lock()
                .expect("lock")
                .push((line.stream, line.text.clone()));
        });
        (handler, lines)
    }

    fn sh(script: &str) -> Vec<String> {
        vec!["-c".to_string(), script.to_string()]
    }

    /// eve: "streams command output through a supplied handler".
    #[cfg(unix)]
    #[tokio::test]
    async fn streams_command_output_through_a_supplied_handler() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let (handler, lines) = recording_handler();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: Some(handler),
            signal: &signal,
        };
        let script = "printf 'Production dep'; printf 'loyment ready\\n'; printf 'Inspect: https://example.test/deployment\\n' >&2";
        assert!(run_tool("sh", &sh(script), &request).await.expect("run"));
        let lines = lines.lock().expect("lock").clone();
        assert!(lines.contains(&(
            ProcessOutputStream::Stdout,
            "Production deployment ready".to_string()
        )));
        assert!(lines.contains(&(
            ProcessOutputStream::Stderr,
            "Inspect: https://example.test/deployment".to_string()
        )));
        assert_eq!(lines.len(), 2);
    }

    /// eve: "routes an exit diagnostic through the output handler after a failure".
    #[cfg(unix)]
    #[tokio::test]
    async fn routes_an_exit_diagnostic_through_the_output_handler_after_a_failure() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let (handler, lines) = recording_handler();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: Some(handler),
            signal: &signal,
        };
        let args = sh("echo 'Build failed' >&2; exit 1");
        assert!(!run_tool("sh", &args, &request).await.expect("run"));
        assert_eq!(
            *lines.lock().expect("lock"),
            vec![
                (ProcessOutputStream::Stderr, "Build failed".to_string()),
                (
                    ProcessOutputStream::Stderr,
                    format!("sh -c {} exited with code 1.", args[1])
                ),
            ]
        );
    }

    /// eve: "passes the CLI flag and closes stdin in non-interactive mode"
    /// (the stdin half: adam's tools take no non-interactive flag of eve's).
    #[cfg(unix)]
    #[tokio::test]
    async fn closes_stdin_in_non_interactive_mode() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        // `cat` returns at once only when stdin is closed.
        assert!(
            run_tool("sh", &sh("cat; true"), &request)
                .await
                .expect("run")
        );
    }

    /// eve: "passes cancellation to the child and settles without a stale failure line".
    #[cfg(unix)]
    #[tokio::test]
    async fn passes_cancellation_to_the_child_and_settles_without_a_stale_failure_line() {
        let link = link();
        let (signal, aborter) = Signal::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let (handler, lines) = recording_handler();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: Some(handler),
            signal: &signal,
        };
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            aborter.abort();
        });
        let error = run_tool("sh", &sh("sleep 30 & wait"), &request)
            .await
            .expect_err("cancelled");
        assert!(error.is_cancellation(), "{error}");
        assert!(lines.lock().expect("lock").is_empty());
    }

    /// eve: "resolves with stdout on a clean exit".
    #[cfg(unix)]
    #[tokio::test]
    async fn resolves_with_stdout_on_a_clean_exit() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let captured = capture_tool("sh", &sh("echo rconti"), &request)
            .await
            .expect("capture");
        assert_eq!(
            captured,
            CaptureResult::Ok {
                stdout: "rconti\n".to_string()
            }
        );
    }

    /// eve: "spawns from the nearest existing ancestor when cwd does not exist yet".
    #[cfg(unix)]
    #[tokio::test]
    async fn spawns_from_the_nearest_existing_ancestor_when_cwd_does_not_exist_yet() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("missing-parent/my-agent");
        let request = DeployRequest {
            project_root: &missing,
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let captured = capture_tool("sh", &sh("pwd -P"), &request)
            .await
            .expect("capture");
        let CaptureResult::Ok { stdout } = captured else {
            panic!("expected a clean exit, got {captured:?}");
        };
        assert_eq!(
            std::path::PathBuf::from(stdout.trim()),
            dir.path().canonicalize().expect("canonical")
        );
        assert!(run_tool("sh", &sh("true"), &request).await.expect("run"));
    }

    /// eve: "preserves the failure diagnostic even with no output handler".
    #[cfg(unix)]
    #[tokio::test]
    async fn preserves_the_failure_diagnostic_even_with_no_output_handler() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let args = sh("echo 'Error: not authorized' >&2; exit 1");
        let captured = capture_tool("sh", &args, &request).await.expect("capture");
        assert_eq!(
            captured,
            CaptureResult::Failed {
                failure: CaptureFailure {
                    stdout: String::new(),
                    stderr: "Error: not authorized\n".to_string(),
                    message: format!("sh -c {} exited with code 1.", args[1]),
                },
            }
        );
    }

    /// eve: "treats a signal-killed exit as a failure rather than an empty success".
    #[cfg(unix)]
    #[tokio::test]
    async fn treats_a_signal_killed_exit_as_a_failure_rather_than_an_empty_success() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let args = sh("kill -9 $$");
        let captured = capture_tool("sh", &args, &request).await.expect("capture");
        assert_eq!(
            captured,
            CaptureResult::Failed {
                failure: CaptureFailure {
                    stdout: String::new(),
                    stderr: String::new(),
                    message: format!("sh -c {} was aborted.", args[1]),
                },
            }
        );
    }

    /// eve: "reports a missing CLI as a spawn error".
    #[tokio::test]
    async fn reports_a_missing_cli_as_a_spawn_error() {
        let link = link();
        let signal = Signal::none();
        let dir = tempfile::tempdir().expect("tempdir");
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let captured = capture_tool("adam-no-such-tool", &[], &request)
            .await
            .expect("capture");
        assert_eq!(
            captured,
            CaptureResult::Failed {
                failure: CaptureFailure {
                    stdout: String::new(),
                    stderr: String::new(),
                    message: "adam-no-such-tool was not found on this host.".to_string(),
                },
            }
        );
    }

    // -----------------------------------------------------------------------
    // eve `setup/vercel-deployment.test.ts` — fully adapted (8; no adam
    // equivalent). `resolveVercelDeployment` reverse-resolves a deployment
    // hostname to its owning Vercel team/project through the centralized
    // `vercel api /v13/deployments/<host> --raw` platform endpoint. adam's
    // four self-hosted deploy targets (docker, systemd, fly, ssh) have no
    // such platform API to query — the same gap `adam-tui/src/remote_auth.rs`
    // already records for eve's `#setup/vercel-deployment.js` in its module
    // doc: "resolves from the host alone, without a scope, when no source is
    // provided"; "scopes the lookup and cross-checks the project when a
    // source is provided"; "scopes the lookup to a selected team without
    // requiring a project"; "derives the canonical owner id from the
    // response, not the queried scope"; "reports a denied scope as forbidden
    // so the caller can re-authenticate"; "rejects a deployment from a
    // different project under the same owner"; "distinguishes not-found,
    // operational, and invalid-response failures"; "does not infer not-found
    // from an operational error's command text"
    // -----------------------------------------------------------------------
}
