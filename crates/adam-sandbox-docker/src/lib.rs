//! `adam-sandbox-docker`: the Docker sandbox backend (`sandbox/backends/docker.ts`,
//! `public/sandbox/{docker,docker-sandbox}.ts`).
//!
//! Container lifecycle, command execution, byte-safe file transfer and network policy mapping
//! for the `adam-sandbox-base` image (`sandbox/Dockerfile` at the repo root) over a Docker
//! daemon, via `bollard`.

// Concrete I/O backend crate: talks to a real Docker daemon over its API, on a real clock, per
// the plan's carve-out for backend crates (see crates/adam-harness/src/lib.rs for the
// precedent). `adam-sandbox` itself stays clock/env-injected; this crate is where the real
// adapter lives.
#![allow(clippy::disallowed_methods)]

pub mod backend;
pub mod daemon;
pub mod exec;
pub mod network;
pub mod registration;

pub use backend::{BASE_IMAGE, DockerBackend};
pub use daemon::is_docker_daemon_available;
