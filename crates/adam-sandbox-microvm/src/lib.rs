//! `adam-sandbox-microvm`: the Firecracker microVM sandbox backend (`sandbox/backends/microsandbox.ts`,
//! `execution/sandbox/bindings/{local,microsandbox-*}.ts` in eve — eve talks to the `microsandbox`
//! npm package's own daemon; adam instead drives Firecracker's own Unix-socket REST API directly,
//! since that is the concrete microVM engine decision 10 names).
//!
//! # Shape
//!
//! - [`config`]: [`config::MicrovmConfig`] (kernel/rootfs paths, resource sizing, jailer settings,
//!   vsock/network layout) and its `ADAM_SANDBOX_MICROVM_*` environment loader.
//! - [`vm`]: [`vm::client::FirecrackerClient`], a small hand-rolled HTTP/1.1-over-Unix-socket
//!   client for the machine-config/boot-source/drives/network-interfaces/vsock/actions/vm-state/
//!   snapshot endpoints, plus [`vm::process`] (spawning `firecracker`, optionally under `jailer`).
//!   The client only needs a socket path, so it is fully exercised in tests against an in-process
//!   fake Unix-socket server that records and replays the REST calls — no real Firecracker needed.
//! - [`guest_agent`]: the minimal wire protocol the backend speaks to a guest-resident agent over
//!   vsock (newline-delimited JSON: `run` with streamed stdout/stderr/exit, `read_file`,
//!   `write_file`, `remove_path`, `ping`). [`guest_agent::server::serve_connection`] is the same async
//!   function both the real `guest/` binary and this crate's in-process tests run, over a
//!   `tokio::io::duplex` pair standing in for the real vsock connection, so the protocol and the
//!   `InternalSandboxSession` it backs are tested end-to-end without a VM.
//! - [`network`]: host-side tap device + policy application (decision 10's `CoarseNetworkPolicy`,
//!   same allow/deny split as `adam-sandbox-docker`'s two Docker networks, mapped here to two
//!   bridges a session's tap device is attached to).
//! - [`backend`]: [`backend::MicrovmBackend`] (`SandboxBackend`), its `SandboxBackendHandle` and
//!   `InternalSandboxSession`, wiring the pieces above into `create`/`prewarm`.
//! - [`registration`]: registers the backend into `adam_sandbox::backend_registry` under `"microvm"`
//!   at [`adam_sandbox::backend_registry::MICROVM_PRIORITY`] (between docker and shell).
//!
//! # Platform
//!
//! Firecracker requires Linux + KVM, so `create`/`prewarm` and the real vsock transport are
//! structured to run there; [`registration::is_microvm_available`] reports `false` on every other
//! host (including this repo's macOS dev machine), which is why `default_backend()` never selects
//! it here. Tests that need a *real* VM are gated on `ADAM_TEST_FIRECRACKER=1` and
//! `cfg(target_os = "linux")`; see the crate README for the Linux setup. Everything else (the
//! Firecracker REST client, the guest-agent protocol, config parsing, network-policy mapping) is
//! tested unconditionally.

// Concrete I/O backend crate: talks to a real Firecracker process over its Unix-socket API, a
// real guest agent over vsock, and real tap devices, on a real clock, per the plan's carve-out
// for backend crates (see crates/adam-sandbox-process/src/lib.rs for the precedent). `adam-sandbox`
// itself stays clock/env-injected; this crate is where the real adapters live.
#![allow(clippy::disallowed_methods)]

pub mod backend;
pub mod config;
pub mod guest_agent;
pub mod network;
pub mod registration;
pub mod vm;

pub use backend::{BACKEND_NAME, MicrovmBackend};
pub use config::{JailerConfig, MicrovmConfig, MicrovmNetworkConfig};
