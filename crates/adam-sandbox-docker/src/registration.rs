//! Registers [`DockerBackend`] into `adam_sandbox::backend_registry`.
//!
//! Linking this crate in is what makes the daemon-availability probe reachable for
//! `adam_sandbox::backend_registry::default_backend`'s docker → microvm → shell chain (decision
//! 10); `adam-sandbox` itself never references this crate.

use std::sync::Arc;

use adam_definitions::sandbox::SandboxBackend;
use adam_sandbox::backend_registry::{DOCKER_PRIORITY, SandboxBackendProvider};

use crate::backend::{BACKEND_NAME, DockerBackend};
use crate::daemon::is_docker_daemon_available;

inventory::submit! {
    SandboxBackendProvider {
        name: BACKEND_NAME,
        priority: DOCKER_PRIORITY,
        is_available: is_docker_daemon_available,
        build: build_docker_backend,
    }
}

/// Connects lazily; a connection failure here (daemon disappeared between the availability
/// probe and this call) surfaces from the first `create`/`prewarm` call instead of a panic,
/// via [`FailedDockerBackend`].
fn build_docker_backend() -> Arc<dyn SandboxBackend> {
    build_docker_backend_with(crate::options::DockerSandboxCreateOptions::default())
}

/// [`build_docker_backend`] with `docker(opts)` options.
pub(crate) fn build_docker_backend_with(
    options: crate::options::DockerSandboxCreateOptions,
) -> Arc<dyn SandboxBackend> {
    match DockerBackend::with_options(options) {
        Ok(backend) => Arc::new(backend),
        Err(error) => Arc::new(FailedDockerBackend {
            error: error.to_string(),
        }),
    }
}

/// A stand-in backend returned when connecting to the daemon failed after the (best-effort,
/// synchronous) availability probe said it should succeed. Every call reports the original
/// connection error instead of panicking deep inside the runtime.
struct FailedDockerBackend {
    error: String,
}

impl SandboxBackend for FailedDockerBackend {
    fn name(&self) -> &str {
        BACKEND_NAME
    }

    fn create(
        &self,
        _input: adam_definitions::sandbox::SandboxBackendCreateInput,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<
            Box<dyn adam_definitions::sandbox::SandboxBackendHandle>,
            adam_definitions::BoxError,
        >,
    > {
        let message = format!("could not connect to the Docker daemon: {}", self.error);
        Box::pin(async move { Err(message.into()) })
    }

    fn prewarm(
        &self,
        _input: adam_definitions::sandbox::SandboxBackendPrewarmInput,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::sandbox::SandboxBackendPrewarmResult, adam_definitions::BoxError>,
    > {
        let message = format!("could not connect to the Docker daemon: {}", self.error);
        Box::pin(async move { Err(message.into()) })
    }
}

#[cfg(test)]
mod tests {
    use adam_sandbox::backend_registry::find_backend;

    #[test]
    fn registers_under_the_expected_name() {
        assert!(find_backend("docker").is_some());
    }
}
