//! Spawning the `firecracker` process (optionally under `jailer`) and waiting for its API socket.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use adam_definitions::BoxError;
use tokio::process::{Child, Command};

use crate::config::MicrovmConfig;

/// A running `firecracker` (or `jailer`-wrapped `firecracker`) process bound to one session's API
/// socket. Dropping this without calling [`FirecrackerProcess::kill`] leaves the child running;
/// callers own the session lifecycle and are expected to call `kill` from
/// `SandboxBackendHandle::{delete,stop,shutdown}`.
pub struct FirecrackerProcess {
    child: Child,
    pub api_socket: PathBuf,
}

impl FirecrackerProcess {
    /// Spawns `firecracker` with its working directory pinned to `session_dir` and waits for the
    /// API socket to appear.
    ///
    /// The working-directory pin is load-bearing beyond just tidiness: [`crate::backend`] always
    /// configures drives and snapshot files with **relative** paths (`"rootfs.ext4"`,
    /// `"mem.snap"`, `"vmstate.snap"`), and Firecracker resolves relative `path_on_host`/snapshot
    /// paths against its own current working directory. Pinning that cwd to `session_dir` is what
    /// lets the exact same relative filenames address either the shared template directory
    /// (`prewarm`, building `templates_dir/<key>/rootfs.ext4`) or a session's private copy of
    /// those files (`create`, which copies the template triplet into `session_dir` before
    /// `snapshot/load` — see `backend::MicrovmBackend::create`) without rewriting any path
    /// recorded inside the snapshot state itself.
    pub async fn spawn(config: &MicrovmConfig, session_dir: &Path) -> Result<Self, BoxError> {
        tokio::fs::create_dir_all(session_dir).await?;
        let api_socket = session_dir.join("firecracker.sock");
        if tokio::fs::try_exists(&api_socket).await.unwrap_or(false) {
            tokio::fs::remove_file(&api_socket).await?;
        }

        let jailer_id = session_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "adam-microvm".to_string());
        let plan = build_launch_plan(config, &jailer_id, &api_socket);

        let mut command = Command::new(&plan.program);
        command.args(&plan.args);
        command.current_dir(session_dir);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());

        let child = command
            .spawn()
            .map_err(|error| -> BoxError { format!("spawning {plan:?}: {error}").into() })?;

        wait_for_socket(&api_socket, Duration::from_secs(5)).await?;
        Ok(Self { child, api_socket })
    }

    /// Terminates the process. Idempotent-ish: a process that already exited is not an error.
    pub async fn kill(&mut self) -> Result<(), BoxError> {
        match self.child.kill().await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::InvalidInput => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LaunchPlan {
    program: PathBuf,
    args: Vec<String>,
}

/// Builds the argv for either a direct `firecracker --api-sock <path>` launch or a
/// `jailer --id ... --exec-file <firecracker> ... -- --api-sock <path>` launch. Pure and
/// unit-tested on its own; [`FirecrackerProcess::spawn`] is the only real-process caller.
fn build_launch_plan(config: &MicrovmConfig, jailer_id: &str, api_socket: &Path) -> LaunchPlan {
    let socket_arg = api_socket.to_string_lossy().into_owned();
    match &config.jailer {
        None => LaunchPlan {
            program: config.firecracker_bin.clone(),
            args: vec!["--api-sock".to_string(), socket_arg],
        },
        Some(jailer) => {
            let mut args = vec![
                "--id".to_string(),
                jailer_id.to_string(),
                "--exec-file".to_string(),
                config.firecracker_bin.to_string_lossy().into_owned(),
                "--uid".to_string(),
                jailer.uid.to_string(),
                "--gid".to_string(),
                jailer.gid.to_string(),
                "--chroot-base-dir".to_string(),
                jailer.chroot_base_dir.to_string_lossy().into_owned(),
            ];
            if let Some(netns) = &jailer.netns {
                args.push("--netns".to_string());
                args.push(netns.to_string_lossy().into_owned());
            }
            args.push("--".to_string());
            args.push("--api-sock".to_string());
            args.push(socket_arg);
            LaunchPlan {
                program: jailer.jailer_bin.clone(),
                args,
            }
        }
    }
}

async fn wait_for_socket(path: &Path, timeout: Duration) -> Result<(), BoxError> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if tokio::fs::try_exists(path).await.unwrap_or(false) {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "firecracker did not create its API socket at {} within {timeout:?}",
                path.display()
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{JailerConfig, MicrovmNetworkConfig};

    fn base_config() -> MicrovmConfig {
        MicrovmConfig {
            firecracker_bin: PathBuf::from("/usr/bin/firecracker"),
            jailer: None,
            kernel_image_path: PathBuf::from("/var/lib/adam/vmlinux"),
            boot_args: "console=ttyS0".into(),
            rootfs_path: PathBuf::from("/var/lib/adam/rootfs.ext4"),
            vcpu_count: 2,
            mem_size_mib: 512,
            run_dir: PathBuf::from("/tmp/adam/run"),
            templates_dir: PathBuf::from("/tmp/adam/templates"),
            guest_agent_port: 52,
            network: MicrovmNetworkConfig::default(),
        }
    }

    #[test]
    fn direct_launch_plan_passes_api_sock() {
        let config = base_config();
        let plan = build_launch_plan(&config, "sess-1", Path::new("/tmp/adam/run/sess-1/fc.sock"));
        assert_eq!(plan.program, PathBuf::from("/usr/bin/firecracker"));
        assert_eq!(
            plan.args,
            vec![
                "--api-sock".to_string(),
                "/tmp/adam/run/sess-1/fc.sock".to_string()
            ]
        );
    }

    #[test]
    fn jailer_launch_plan_wraps_firecracker() {
        let mut config = base_config();
        config.jailer = Some(JailerConfig {
            jailer_bin: PathBuf::from("/usr/bin/jailer"),
            uid: 123,
            gid: 456,
            chroot_base_dir: PathBuf::from("/srv/jailer"),
            netns: Some(PathBuf::from("/var/run/netns/adam")),
        });
        let plan = build_launch_plan(&config, "sess-1", Path::new("/tmp/fc.sock"));
        assert_eq!(plan.program, PathBuf::from("/usr/bin/jailer"));
        assert_eq!(
            plan.args,
            vec![
                "--id".to_string(),
                "sess-1".to_string(),
                "--exec-file".to_string(),
                "/usr/bin/firecracker".to_string(),
                "--uid".to_string(),
                "123".to_string(),
                "--gid".to_string(),
                "456".to_string(),
                "--chroot-base-dir".to_string(),
                "/srv/jailer".to_string(),
                "--netns".to_string(),
                "/var/run/netns/adam".to_string(),
                "--".to_string(),
                "--api-sock".to_string(),
                "/tmp/fc.sock".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn wait_for_socket_succeeds_once_the_file_appears() {
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("fc.sock");
        let waiter_path = socket_path.clone();
        let creator = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            tokio::fs::write(&waiter_path, b"").await.unwrap();
        });
        wait_for_socket(&socket_path, Duration::from_secs(2))
            .await
            .unwrap();
        creator.await.unwrap();
    }

    #[tokio::test]
    async fn wait_for_socket_times_out_when_it_never_appears() {
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("never.sock");
        let error = wait_for_socket(&socket_path, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("did not create its API socket"));
    }
}
