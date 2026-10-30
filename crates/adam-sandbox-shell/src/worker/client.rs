use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use adam_definitions::BoxError;
use tokio::io::{AsyncReadExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};

use super::{
    platform,
    protocol::{self, Request, Response},
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

fn private_tempdir() -> std::io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(unix)]
    {
        builder.tempdir_in("/tmp")
    }
    #[cfg(not(unix))]
    {
        builder.tempdir()
    }
}

/// Custom hosts may provide a helper explicitly. Normal Adam entry points can re-exec
/// themselves; other hosts can install the version-matched helper beside their executable.
pub(crate) fn program(root: Option<&Path>) -> Result<(PathBuf, Vec<String>), BoxError> {
    if let Some(path) = std::env::var_os("ADAM_SHELL_WORKER") {
        return Ok((trusted_program(&PathBuf::from(path), root)?, Vec::new()));
    }
    let executable = std::env::current_exe()?;
    if adam_sandbox::reexec_enabled() {
        return Ok((
            trusted_program(&executable, root)?,
            vec!["__adam-sandbox-worker".into(), "shell".into()],
        ));
    }
    for directory in executable
        .parent()
        .into_iter()
        .chain(executable.parent().and_then(Path::parent))
    {
        let candidate = directory.join("adam-shell-worker");
        if let Ok(candidate) = trusted_program(&candidate, root) {
            return Ok((candidate, Vec::new()));
        }
    }
    // Ambient PATH may contain the authored workspace. Only an explicitly
    // configured helper or a known host/sibling installation is trusted.
    Err("isolated shell helper unavailable; install the matching adam-shell-worker, set ADAM_SHELL_WORKER, or call adam_sandbox::try_run_worker at the host entry point".into())
}

fn trusted_program(path: &Path, root: Option<&Path>) -> Result<PathBuf, BoxError> {
    let program = std::fs::canonicalize(path)?;
    if root.is_some_and(|root| program.starts_with(root)) {
        return Err("shell helper must be outside its writable workspace".into());
    }
    let metadata = std::fs::metadata(&program)?;
    if !metadata.is_file() {
        return Err("shell helper must be a regular executable".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.mode() & 0o022 != 0
            || metadata.mode() & 0o111 == 0
            || (metadata.uid() != 0 && metadata.uid() != unsafe { libc::geteuid() })
        {
            return Err(
                "shell helper must be owned by the host user or root and not writable by others"
                    .into(),
            );
        }
        for ancestor in program.parent().into_iter().flat_map(Path::ancestors) {
            let directory = std::fs::metadata(ancestor)?;
            let trusted_owner =
                directory.uid() == 0 || directory.uid() == unsafe { libc::geteuid() };
            // A sticky temporary root prevents other users replacing this owner's
            // child directory; an ordinary shared writable directory does not.
            if !trusted_owner || (directory.mode() & 0o022 != 0 && directory.mode() & 0o1000 == 0) {
                return Err(
                    "shell helper installation directory is writable by another user".into(),
                );
            }
        }
    }
    Ok(program)
}

pub(crate) struct Worker {
    pub child: Child,
    pub input: ChildStdin,
    pub output: BufReader<ChildStdout>,
    pub dead: Arc<AtomicBool>,
    pid: Option<u32>,
    _scratch: tempfile::TempDir,
}

impl Worker {
    pub async fn start(root: &Path, env: &BTreeMap<String, String>) -> Result<Self, BoxError> {
        let (program, args) = program(Some(root))?;
        let scratch = private_tempdir()?;
        let mut command = platform::launch(&program, &args, root)?;
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        configure_group(&mut command);
        let mut command = tokio::process::Command::from(command);
        command.kill_on_drop(true);
        let mut child = command.spawn()?;
        let pid = child.id().ok_or("shell worker has no process id")?;
        let input = child.stdin.take().ok_or("shell worker stdin unavailable")?;
        let output = BufReader::new(
            child
                .stdout
                .take()
                .ok_or("shell worker stdout unavailable")?,
        );
        if let Some(mut errors) = child.stderr.take() {
            // Drain diagnostics without retaining potentially unbounded output in the host.
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                while let Ok(count) = errors.read(&mut buffer).await {
                    if count == 0 {
                        break;
                    }
                }
            });
        }
        let mut worker = Self {
            child,
            input,
            output,
            dead: Arc::new(AtomicBool::new(false)),
            pid: Some(pid),
            _scratch: scratch,
        };
        let initialize = Request::Initialize {
            version: protocol::VERSION,
            parent_pid: std::process::id(),
            root: root.to_path_buf(),
            linux_root: worker._scratch.path().to_path_buf(),
            env: env.clone(),
        };
        let ready = tokio::time::timeout(STARTUP_TIMEOUT, async {
            protocol::write_async(&mut worker.input, &initialize).await?;
            match protocol::read_async(&mut worker.output).await? {
                Response::Ready { version } if version == protocol::VERSION => {
                    Ok::<_, BoxError>(())
                }
                Response::Error { message } => Err(message.into()),
                _ => Err("isolated shell worker rejected its startup protocol".into()),
            }
        })
        .await;
        match ready {
            Ok(Ok(())) => Ok(worker),
            result => {
                worker.terminate().await;
                match result {
                    Ok(Err(error)) => {
                        Err(format!("isolated shell confinement failed: {error}").into())
                    }
                    _ => Err("isolated shell worker startup timed out".into()),
                }
            }
        }
    }

    pub async fn terminate(&mut self) {
        self.dead.store(true, Ordering::Release);
        if let Some(pid) = self.pid.take() {
            signal_group(pid);
        }
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.dead.store(true, Ordering::Release);
        if let Some(pid) = self.pid.take() {
            signal_group(pid);
        }
        let _ = self.child.start_kill();
    }
}

fn configure_group(command: &mut std::process::Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
        #[cfg(target_os = "linux")]
        {
            let parent = std::process::id() as libc::pid_t;
            // SAFETY: only async-signal-safe syscalls run between fork and exec.
            unsafe {
                command.pre_exec(move || {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::getppid() != parent {
                        return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                    }
                    Ok(())
                });
            }
        }
    }
}

fn signal_group(pid: u32) {
    #[cfg(unix)]
    if let Ok(pid) = libc::pid_t::try_from(pid) {
        // SAFETY: a negative positive-child PID addresses only its owned process group.
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
    }
}

/// Availability means a helper actually entered confinement, not merely that a binary exists.
pub(crate) fn available() -> bool {
    let Ok((program, args)) = program(None) else {
        return false;
    };
    let Ok(root) = private_tempdir() else {
        return false;
    };
    let Ok(scratch) = private_tempdir() else {
        return false;
    };
    // The child receives the same physical paths allowed by the OS policy (on
    // macOS, a temporary path often traverses the /var -> /private/var symlink).
    let Ok(root_path) = root.path().canonicalize() else {
        return false;
    };
    let Ok(scratch_path) = scratch.path().canonicalize() else {
        return false;
    };
    let Ok(mut command) = platform::launch(&program, &args, &root_path) else {
        return false;
    };
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    configure_group(&mut command);
    let Ok(mut child) = command.spawn() else {
        return false;
    };
    let pid = child.id();
    let Some(mut input) = child.stdin.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return false;
    };
    let Some(mut output) = child.stdout.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return false;
    };
    let initialize = Request::Initialize {
        version: protocol::VERSION,
        parent_pid: std::process::id(),
        root: root_path,
        linux_root: scratch_path,
        env: Default::default(),
    };
    let ready = protocol::write(&mut input, &initialize).is_ok() && probe_ready(&mut output);
    drop(input);
    signal_group(pid);
    let _ = child.kill();
    let _ = child.wait();
    ready
}

#[cfg(unix)]
fn probe_ready(output: &mut std::process::ChildStdout) -> bool {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    // SAFETY: the child stdout descriptor is live and owned by this function's caller.
    let flags = unsafe { libc::fcntl(output.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(output.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return false;
    }
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 1024];
    while std::time::Instant::now() < deadline {
        match output.read(&mut chunk) {
            Ok(0) => return false,
            Ok(count) => bytes.extend_from_slice(&chunk[..count]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return false,
        }
        if bytes.len() >= 4 {
            let size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
            if size > 1024 {
                return false;
            }
            if bytes.len() >= 4 + size {
                return matches!(serde_json::from_slice(&bytes[4..4+size]), Ok(Response::Ready { version }) if version == protocol::VERSION);
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}
#[cfg(not(unix))]
fn probe_ready(_: &mut std::process::ChildStdout) -> bool {
    false
}

#[cfg(test)]
mod trust_tests {
    #[cfg(unix)]
    #[test]
    fn worker_temporary_directories_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let directory = super::private_tempdir().unwrap();
        assert_eq!(
            std::fs::metadata(directory.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }

    #[cfg(unix)]
    #[test]
    fn shared_writable_installation_is_rejected_without_launch() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let program = directory.path().join("adam-shell-worker");
        std::fs::write(&program, b"#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
        let error = super::trusted_program(&program, None).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("directory is writable by another user")
        );
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(super::trusted_program(&program, None).is_ok());
    }

    #[test]
    fn authored_workspace_cannot_supply_its_own_helper() {
        let root = tempfile::tempdir().unwrap();
        let malicious = root.path().join("adam-shell-worker");
        std::fs::write(&malicious, b"#!/bin/sh\nexit 0\n").unwrap();
        assert!(super::trusted_program(&malicious, Some(root.path())).is_err());
        #[cfg(unix)]
        {
            let alias = root.path().join("alias");
            std::os::unix::fs::symlink(&malicious, &alias).unwrap();
            assert!(super::trusted_program(&alias, Some(root.path())).is_err());
        }
    }
}
