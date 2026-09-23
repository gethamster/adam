//! Connecting to the Docker daemon, and the synchronous availability probe the backend registry
//! needs (`execution/sandbox/bindings/docker-cli.ts`'s `isLinuxDockerDaemonAvailableSync`).

use adam_definitions::BoxError;
use bollard::Docker;

/// Connects to the local Docker daemon using the platform-default transport (Unix socket on
/// Unix, named pipe on Windows), honoring `DOCKER_HOST`/`DOCKER_CERT_PATH`/`DOCKER_TLS_VERIFY`
/// the same way the `docker` CLI does.
pub fn connect() -> Result<Docker, BoxError> {
    Docker::connect_with_local_defaults().map_err(|error| error.into())
}

/// A cheap, synchronous existence check for a reachable Docker endpoint, for
/// `adam_sandbox::backend_registry::SandboxBackendProvider::is_available` (a plain `fn() -> bool`
/// — no closures, no async runtime assumed to be running yet). Checks only that the expected
/// local transport exists, not that the daemon actually answers; `DockerBackend::create` surfaces
/// a real connection failure with a clear error if this optimistic check was wrong.
pub fn is_docker_daemon_available() -> bool {
    if let Ok(host) = std::env::var("DOCKER_HOST") {
        return is_reachable_host(&host);
    }
    default_socket_path().is_some_and(|path| path.exists())
}

fn is_reachable_host(host: &str) -> bool {
    match host.strip_prefix("unix://") {
        Some(path) => std::path::Path::new(path).exists(),
        // A TCP/HTTP(S) `DOCKER_HOST` cannot be cheaply probed without a network round trip;
        // treat it as optimistically available and let `connect()` report a real failure.
        None => true,
    }
}

/// Whether a daemon reporting `os` (`docker version`'s `Server.Os`) runs Linux containers, the
/// only kind the sandbox image and its `bash`-based primitives work in.
pub fn is_linux_daemon_os(os: &str) -> bool {
    os.trim() == "linux"
}

/// The daemon did not answer (`DockerDaemonUnavailableError`).
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error(
    "Cannot connect to the Docker daemon ({detail}). The docker sandbox backend needs a running \
     Docker daemon: start Docker Desktop or the docker service (or point DOCKER_HOST at a \
     reachable daemon), or select another sandbox backend."
)]
pub struct DockerDaemonUnavailableError {
    pub detail: String,
}

/// Rejects an unreachable daemon ([`DockerDaemonUnavailableError`]) and a reachable one that
/// runs non-Linux (Windows) containers, with actionable errors.
pub async fn ensure_linux_daemon(docker: &Docker) -> Result<(), BoxError> {
    let version = docker.version().await.map_err(|error| {
        Box::new(DockerDaemonUnavailableError {
            detail: error.to_string(),
        }) as BoxError
    })?;
    let os = version.os.unwrap_or_default();
    if is_linux_daemon_os(&os) {
        return Ok(());
    }
    Err(format!(
        "the Docker daemon runs \"{}\" containers; the docker sandbox needs a Linux-container daemon (switch Docker to Linux containers)",
        os.trim()
    )
    .into())
}

#[cfg(unix)]
fn default_socket_path() -> Option<std::path::PathBuf> {
    Some(std::path::PathBuf::from("/var/run/docker.sock"))
}

#[cfg(not(unix))]
fn default_socket_path() -> Option<std::path::PathBuf> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unix_docker_host_checks_socket_existence() {
        assert!(!is_reachable_host("unix:///no/such/socket/for/this/test"));
    }

    /// "accepts a reachable Linux-container daemon"
    #[test]
    fn accepts_a_reachable_linux_container_daemon() {
        assert!(is_linux_daemon_os("linux\n"));
    }

    /// "rejects a reachable Windows-container daemon"
    #[test]
    fn rejects_a_reachable_windows_container_daemon() {
        assert!(!is_linux_daemon_os("windows\n"));
    }

    #[test]
    fn non_unix_docker_host_is_optimistic() {
        assert!(is_reachable_host("tcp://127.0.0.1:2375"));
    }
}
