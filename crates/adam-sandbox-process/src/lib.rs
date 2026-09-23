//! `adam-sandbox-process`: the dev sandbox backend (decision 10).
//!
//! A host subprocess jailed to a scratch directory under `.adam/sandbox/<appRoot>/sessions/
//! <sessionKey>` acting as `/workspace`. File I/O is jailed through `cap-std` (symlink- and
//! `..`-escape safe even against a hostile relative path); command execution runs via
//! `tokio::process` with the child's working directory pinned to that scratch directory and its
//! environment scrubbed to an explicit allow-list plus the caller's overrides.
//!
//! Selected only via `ADAM_SANDBOX=process` or under `adam dev` (see
//! `adam_sandbox::backend_registry::default_backend`) — this backend trades real isolation for
//! zero external dependencies, so it is a deliberately lower-trust fallback, not a production
//! sandbox. Network policies are enforced per command with the host's own tools (`sandbox-exec`
//! on macOS, a network namespace on Linux) plus the shared `adam-sandbox-egress` proxy for
//! allow-lists; a policy the host cannot enforce fails closed. See [`network`] for the matrix.

// Concrete I/O backend crate: talks to real subprocesses and the real filesystem, on a real
// clock, per the plan's carve-out for backend crates (see crates/adam-harness/src/lib.rs for the
// precedent). `adam-sandbox` itself stays clock/env-injected; this crate is where those real
// adapters live.
#![allow(clippy::disallowed_methods)]

pub mod backend;
pub mod exec;
pub mod jail;
pub mod network;
pub mod registration;
pub mod session_network;

pub use backend::ProcessBackend;
pub use jail::Jail;
