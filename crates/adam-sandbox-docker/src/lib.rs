//! `adam-sandbox-docker`: the Docker sandbox backend (`execution/sandbox/bindings/docker*.ts`,
//! `public/sandbox/{docker,docker-sandbox}.ts`).
//!
//! Container lifecycle, command execution, byte-safe file transfer, template pruning and network
//! policy for the `adam-sandbox-base` image (`sandbox/Dockerfile` at the repo root, or any image
//! passed through [`docker`]'s options) over a Docker daemon, via `bollard`. Domain allow-lists
//! are enforced through `adam-sandbox-egress` (see [`egress`]).

// Concrete I/O backend crate: talks to a real Docker daemon over its API, on a real clock, per
// the plan's carve-out for backend crates (see crates/adam-harness/src/lib.rs for the
// precedent). `adam-sandbox` itself stays clock/env-injected; this crate is where the real
// adapter lives.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;

use adam_definitions::sandbox::SandboxBackend;

pub mod backend;
mod credential_command;
pub mod daemon;
pub mod development;
pub mod egress;
pub mod exec;
pub mod multiplexed_command;
pub mod network;
pub mod options;
pub mod registration;
mod session_create_lock;
mod shared_authority;
pub mod templates;

pub use backend::{BASE_IMAGE, DockerBackend};
pub use daemon::{DockerDaemonUnavailableError, is_docker_daemon_available};
pub use options::{
    DEFAULT_DOCKER_SANDBOX_IMAGE, DockerSandboxCreateOptions, DockerSandboxPullPolicy,
    ResolvedDockerSandboxOptions,
};
pub use templates::{PruneDockerSandboxTemplatesInput, prune_docker_sandbox_templates};

/// The Docker sandbox backend with `options` (eve's `docker(opts)`), for an authored
/// `sandbox.rs`'s `backend`. A daemon connection failure surfaces from the first
/// `create`/`prewarm` call rather than here.
pub fn docker(options: DockerSandboxCreateOptions) -> Arc<dyn SandboxBackend> {
    registration::build_docker_backend_with(options)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve: "construct provider implementations without probing or installing"
    ///
    /// `docker(opts)` is a plain synchronous function: it builds a `bollard` client (which does
    /// no I/O until a request is made) and never awaits an availability probe, so this needs no
    /// tokio runtime and no Docker daemon to succeed.
    #[test]
    fn constructs_without_probing_or_installing() {
        let backend = docker(DockerSandboxCreateOptions::default());
        assert_eq!(backend.name(), backend::BACKEND_NAME);
    }
}
