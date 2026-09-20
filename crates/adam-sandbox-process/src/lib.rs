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
//! sandbox. `set_network_policy` is a documented no-op here: a plain host subprocess has no
//! firewall to program (matching eve's just-bash backend, which rejects the call outright; this
//! backend instead accepts and ignores it, since "no policy enforcement" is already its baseline
//! posture and erroring would only break authored code that sets a policy defensively).

// Concrete I/O backend crate: talks to real subprocesses and the real filesystem, on a real
// clock, per the plan's carve-out for backend crates (see crates/adam-harness/src/lib.rs for the
// precedent). `adam-sandbox` itself stays clock/env-injected; this crate is where those real
// adapters live.
#![allow(clippy::disallowed_methods)]

pub mod backend;
pub mod exec;
pub mod jail;
pub mod registration;

pub use backend::ProcessBackend;
pub use jail::Jail;
