//! Running one package-manager command (eve `setup/primitives/pm/run.ts`).
//!
//! Process lifecycle and output handling are shared here; the strategy in
//! [`super::cargo`] owns the arguments and the executable.

use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, BufReader};

use crate::env::{Env, SystemEnv};
use crate::package_manager::PackageManagerKind;
use crate::primitives::cargo::{
    PackageManagerInstallOptions, get_package_manager_strategy, has_ancestor_workspace,
    workspace_claims_project, workspace_membership_arguments,
};
use crate::primitives::coding_agent_env::without_coding_agent_markers;
use crate::primitives::process_abort::{AbortableExit, wait_with_abort};
use crate::primitives::process_output::{
    ProcessOutputBuffer, ProcessOutputHandler, ProcessOutputStream,
};
use crate::primitives::process_result::{
    PackageManagerCommand, PackageManagerProcessResult, PackageManagerProcessTermination,
    PackageProcessStdoutCollector, result_succeeded,
};
use crate::step::Signal;

/// Output routing options for setup-owned package-manager commands.
#[derive(Clone, Default)]
pub struct RunPackageManagerOptions {
    /// Streams raw command output to a parent-owned local renderer.
    pub on_output: Option<ProcessOutputHandler>,
    /// Aborts the subprocess when setup is interrupted.
    pub signal: Signal,
    /// Retains bounded stdout for a caller that must interpret the output.
    pub capture_stdout: bool,
    /// Closes stdin so the child cannot contend with a parent-owned TUI.
    pub non_interactive: bool,
    /// The environment the child inherits; coding-agent markers are stripped.
    pub env: Option<Arc<dyn Env>>,
}

impl std::fmt::Debug for RunPackageManagerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunPackageManagerOptions")
            .field("capture_stdout", &self.capture_stdout)
            .field("non_interactive", &self.non_interactive)
            .finish()
    }
}

fn aborted_termination() -> PackageManagerProcessTermination {
    PackageManagerProcessTermination::Aborted { reason: None }
}

/// The child's environment: the parent's, minus the coding-agent markers.
fn child_environment() -> std::collections::BTreeMap<String, String> {
    // Reading the whole environment to hand a filtered copy to a child is the
    // point; the workspace lint targets durable workflow bodies.
    #[allow(clippy::disallowed_methods)]
    let inherited: std::collections::BTreeMap<String, String> = std::env::vars().collect();
    without_coding_agent_markers(&inherited)
}

/// Runs one package-manager command and returns its complete process evidence.
pub async fn spawn_package_manager(
    kind: PackageManagerKind,
    project_root: &Path,
    args: &[String],
    options: &RunPackageManagerOptions,
) -> PackageManagerProcessResult {
    let strategy = get_package_manager_strategy(kind);
    let manager_args = strategy.prepare_arguments(project_root, args);
    let env: Arc<dyn Env> = options
        .env
        .clone()
        .unwrap_or_else(|| Arc::new(SystemEnv) as Arc<dyn Env>);
    let invocation = strategy.resolve_invocation(&manager_args, env.as_ref());
    let command = PackageManagerCommand {
        executable: invocation.command.clone(),
        args: invocation.args.clone(),
        cwd: project_root.display().to_string(),
    };

    if options.signal.aborted() {
        return PackageManagerProcessResult {
            command,
            termination: aborted_termination(),
            stdout: String::new(),
        };
    }

    let capture_output = options.on_output.is_some() || options.non_interactive;
    let mut builder = tokio::process::Command::new(&invocation.command);
    builder
        .args(&invocation.args)
        .current_dir(project_root)
        .env_clear()
        .envs(child_environment());
    if capture_output {
        builder
            .stdin(if options.non_interactive {
                Stdio::null()
            } else {
                Stdio::inherit()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
    } else {
        builder
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
    }

    let mut child = match builder.spawn() {
        Ok(child) => child,
        Err(error) => {
            return PackageManagerProcessResult {
                command,
                termination: PackageManagerProcessTermination::SpawnError {
                    code: error.raw_os_error().map(|code| code.to_string()),
                    message: error.to_string(),
                },
                stdout: String::new(),
            };
        }
    };

    let mut collector = options
        .capture_stdout
        .then(|| PackageProcessStdoutCollector::new(command.clone()));
    let mut line_buffer = options.on_output.clone().map(ProcessOutputBuffer::new);

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    // The two streams are raced, never read in sequence: a child that writes
    // only to stderr while holding stdout open would otherwise block the
    // reader forever on stdout.
    let pump = async {
        let mut stdout_reader = stdout.map(BufReader::new);
        let mut stderr_reader = stderr.map(BufReader::new);
        let mut stdout_chunk = [0_u8; 4096];
        let mut stderr_chunk = [0_u8; 4096];
        loop {
            match (stdout_reader.as_mut(), stderr_reader.as_mut()) {
                (None, None) => break,
                (Some(out), None) => match out.read(&mut stdout_chunk).await {
                    Ok(0) | Err(_) => stdout_reader = None,
                    Ok(read) => {
                        if let Some(collector) = collector.as_mut() {
                            collector.write(&stdout_chunk[..read]);
                        }
                        if let Some(buffer) = line_buffer.as_mut() {
                            buffer.write(ProcessOutputStream::Stdout, &stdout_chunk[..read]);
                        }
                    }
                },
                (None, Some(err)) => match err.read(&mut stderr_chunk).await {
                    Ok(0) | Err(_) => stderr_reader = None,
                    Ok(read) => {
                        if let Some(buffer) = line_buffer.as_mut() {
                            buffer.write(ProcessOutputStream::Stderr, &stderr_chunk[..read]);
                        }
                    }
                },
                (Some(out), Some(err)) => {
                    tokio::select! {
                        result = out.read(&mut stdout_chunk) => match result {
                            Ok(0) | Err(_) => stdout_reader = None,
                            Ok(read) => {
                                if let Some(collector) = collector.as_mut() {
                                    collector.write(&stdout_chunk[..read]);
                                }
                                if let Some(buffer) = line_buffer.as_mut() {
                                    buffer.write(ProcessOutputStream::Stdout, &stdout_chunk[..read]);
                                }
                            }
                        },
                        result = err.read(&mut stderr_chunk) => match result {
                            Ok(0) | Err(_) => stderr_reader = None,
                            Ok(read) => {
                                if let Some(buffer) = line_buffer.as_mut() {
                                    buffer.write(ProcessOutputStream::Stderr, &stderr_chunk[..read]);
                                }
                            }
                        },
                    }
                }
            }
        }
        (collector, line_buffer)
    };
    let (collector, mut line_buffer) = pump.await;

    let termination = match wait_with_abort(&mut child, &options.signal).await {
        Ok(AbortableExit::Exited(status)) => match status.code() {
            Some(code) => PackageManagerProcessTermination::Exit { code },
            None => PackageManagerProcessTermination::Signal {
                signal: signal_name(&status),
            },
        },
        Ok(AbortableExit::Aborted) => aborted_termination(),
        Err(error) => PackageManagerProcessTermination::SpawnError {
            code: error.raw_os_error().map(|code| code.to_string()),
            message: error.to_string(),
        },
    };

    if let Some(buffer) = line_buffer.as_mut() {
        buffer.flush();
    }
    match collector {
        Some(collector) => collector.result(termination),
        None => PackageManagerProcessResult {
            command,
            termination,
            stdout: String::new(),
        },
    }
}

#[cfg(unix)]
fn signal_name(status: &std::process::ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    status
        .signal()
        .map(|signal| format!("SIG{signal}"))
        .unwrap_or_else(|| "SIGUNKNOWN".to_string())
}

#[cfg(not(unix))]
fn signal_name(_status: &std::process::ExitStatus) -> String {
    "SIGUNKNOWN".to_string()
}

/// Everything one setup-owned install needs.
#[derive(Clone, Default)]
pub struct RunInstallOptions {
    pub run: RunPackageManagerOptions,
    pub install: PackageManagerInstallOptions,
}

/// How an install ended, keeping workspace-probe evidence distinct.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PackageManagerInstallResult {
    Installed(PackageManagerProcessResult),
    WorkspaceProbeFailed(PackageManagerProcessResult),
    WorkspaceProbeUnrecognized(PackageManagerProcessResult),
}

impl PackageManagerInstallResult {
    pub fn result(&self) -> &PackageManagerProcessResult {
        match self {
            Self::Installed(result)
            | Self::WorkspaceProbeFailed(result)
            | Self::WorkspaceProbeUnrecognized(result) => result,
        }
    }
}

/// Whether the install actually installed.
pub fn package_manager_install_succeeded(result: &PackageManagerInstallResult) -> bool {
    matches!(result, PackageManagerInstallResult::Installed(inner) if result_succeeded(inner))
}

/// An actionable explanation when a package-manager command produced no output.
pub fn package_manager_install_failure_message(
    result: &PackageManagerInstallResult,
) -> Option<String> {
    if let PackageManagerProcessTermination::SpawnError { code, message } =
        &result.result().termination
    {
        let executable = &result.result().command.executable;
        return Some(if code.as_deref() == Some("2") {
            format!("{executable} was not found. Install it before running this step.")
        } else {
            format!("Could not start {executable}: {message}")
        });
    }
    if matches!(
        result,
        PackageManagerInstallResult::WorkspaceProbeUnrecognized(_)
    ) {
        return Some(
            "Could not determine whether the ancestor cargo workspace includes this project."
                .to_string(),
        );
    }
    None
}

/// Installs project dependencies and keeps workspace-probe evidence distinct.
pub async fn run_package_manager_install(
    kind: PackageManagerKind,
    project_root: &Path,
    options: &RunInstallOptions,
) -> PackageManagerInstallResult {
    let strategy = get_package_manager_strategy(kind);
    let mut install_options = options.install;
    if !install_options.ignore_workspace && has_ancestor_workspace(project_root) {
        let probe = spawn_package_manager(
            kind,
            project_root,
            &workspace_membership_arguments(),
            &RunPackageManagerOptions {
                capture_stdout: true,
                non_interactive: true,
                ..options.run.clone()
            },
        )
        .await;
        if !result_succeeded(&probe) {
            return PackageManagerInstallResult::WorkspaceProbeFailed(probe);
        }
        match workspace_claims_project(&probe.stdout, project_root) {
            None => return PackageManagerInstallResult::WorkspaceProbeUnrecognized(probe),
            Some(false) => install_options.ignore_workspace = true,
            Some(true) => {}
        }
    }
    let result = spawn_package_manager(
        kind,
        project_root,
        &strategy.install_arguments(install_options),
        &options.run,
    )
    .await;
    PackageManagerInstallResult::Installed(result)
}

/// The argv that runs the locally built adam binary's `dev` command
/// (eve `eveDevArguments`).
pub fn adam_dev_arguments(kind: PackageManagerKind) -> Vec<String> {
    get_package_manager_strategy(kind).dev_arguments()
}

/// Runs one cargo command in `project_root` (eve `spawnPnpm`).
pub async fn spawn_cargo(
    project_root: &Path,
    args: &[String],
    options: &RunPackageManagerOptions,
) -> PackageManagerProcessResult {
    spawn_package_manager(PackageManagerKind::Cargo, project_root, args, options).await
}

/// Installs dependencies with cargo (eve `runPnpmInstall`).
pub async fn run_cargo_install(
    project_root: &Path,
    options: &RunInstallOptions,
) -> PackageManagerInstallResult {
    run_package_manager_install(PackageManagerKind::Cargo, project_root, options).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[tokio::test]
    async fn returns_aborted_without_spawning_when_the_signal_is_already_aborted() {
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let dir = tempfile::tempdir().expect("tempdir");
        let result = spawn_package_manager(
            PackageManagerKind::Cargo,
            dir.path(),
            &["--version".to_string()],
            &RunPackageManagerOptions {
                signal,
                ..RunPackageManagerOptions::default()
            },
        )
        .await;
        assert_eq!(
            result.termination,
            PackageManagerProcessTermination::Aborted { reason: None }
        );
    }

    #[tokio::test]
    async fn reports_a_spawn_error_for_a_missing_executable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let result = spawn_package_manager(
            PackageManagerKind::Cargo,
            dir.path(),
            &["--version".to_string()],
            &RunPackageManagerOptions {
                env: Some(Arc::new(
                    crate::env::MapEnv::new().with("CARGO", "adam-no-such-executable"),
                )),
                ..RunPackageManagerOptions::default()
            },
        )
        .await;
        assert!(matches!(
            result.termination,
            PackageManagerProcessTermination::SpawnError { .. }
        ));
        assert!(
            package_manager_install_failure_message(&PackageManagerInstallResult::Installed(
                result
            ))
            .is_some()
        );
    }

    #[tokio::test]
    async fn captures_stdout_and_streams_lines() {
        let dir = tempfile::tempdir().expect("tempdir");
        let lines = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured = Arc::clone(&lines);
        let result = spawn_package_manager(
            PackageManagerKind::Cargo,
            dir.path(),
            // Not `--version`: GNU coreutils' `echo --version` prints its own banner instead.
            &["echoed-arg".to_string()],
            &RunPackageManagerOptions {
                capture_stdout: true,
                non_interactive: true,
                on_output: Some(Arc::new(
                    move |line: &crate::primitives::process_output::ProcessOutputLine| {
                        captured.lock().expect("lock").push(line.text.clone());
                    },
                )),
                env: Some(Arc::new(crate::env::MapEnv::new().with("CARGO", "echo"))),
                ..RunPackageManagerOptions::default()
            },
        )
        .await;
        assert_eq!(
            result.termination,
            PackageManagerProcessTermination::Exit { code: 0 }
        );
        assert!(result.stdout.contains("echoed-arg"));
        assert!(!lines.lock().expect("lock").is_empty());
    }

    #[test]
    fn install_succeeded_only_for_a_clean_install() {
        let ok = PackageManagerInstallResult::Installed(PackageManagerProcessResult {
            command: PackageManagerCommand {
                executable: "cargo".to_string(),
                args: vec![],
                cwd: ".".to_string(),
            },
            termination: PackageManagerProcessTermination::Exit { code: 0 },
            stdout: String::new(),
        });
        assert!(package_manager_install_succeeded(&ok));
        let probe_failed = PackageManagerInstallResult::WorkspaceProbeFailed(ok.result().clone());
        assert!(!package_manager_install_succeeded(&probe_failed));
    }

    #[test]
    fn dev_arguments_run_the_local_binary() {
        assert_eq!(
            adam_dev_arguments(PackageManagerKind::Cargo),
            vec!["run".to_string(), "--".to_string(), "dev".to_string()]
        );
    }
}
