//! `adam-sandbox-shell`: the just-bash equivalent (decision 10) — a pure-Rust bash sandbox
//! backend, the dependency-free bottom of the `docker -> microvm -> shell` selection chain.
//!
//! # What this ports from eve
//!
//! eve's just-bash backend (`sandbox/backends/just-bash.ts` -> `execution/sandbox/bindings/
//! {just-bash,just-bash-runtime,local-backend-utils}.ts`) wraps the `just-bash` npm package (a
//! pure-JS bash interpreter over a virtual, in-memory filesystem) with the same
//! prewarm/create/session lifecycle every backend shares. There is no equivalent published Rust
//! crate that bundles both a bash interpreter *and* a virtual filesystem, so this crate composes
//! two: [`brush_core`] (`brush-shell`'s reusable interpreter core, the crate decision 10 names
//! explicitly) for parsing and control flow, plus [`brush_builtins`] for the POSIX/bash builtin
//! surface (`cd`, `export`, `test`, `printf`, ...) brush-core itself deliberately ships with
//! zero of (confirmed by reading its source: `Shell::new`'s builtin table starts empty and is
//! populated entirely by whatever the embedding application registers).
//!
//! # Isolation and worker installation
//!
//! Every live session owns a persistent child interpreter. Only that child executes shell
//! syntax; the host retains the capability-based file APIs. The child must successfully enter
//! OS confinement before its ready handshake. Linux uses private user/mount/network namespaces;
//! macOS uses the system sandbox launcher. Unsupported or denied confinement fails closed.
//! There is no in-process fallback, including when `ADAM_SANDBOX=shell` is forced.
//! Linux hosts must permit unprivileged user namespaces, mount/network namespaces and
//! seccomp installation. An outer container policy can deny these capabilities; this
//! backend then reports unavailable and never relaxes that policy automatically.
//!
//! Normal `adam::main!` applications and the official CLI dispatch their own worker before
//! normal startup. Custom hosts must either call [`adam_sandbox::try_run_worker`] at the start
//! of `main`, install the matching `adam-shell-worker` beside their executable, or
//! set `ADAM_SHELL_WORKER` to that helper outside the writable workspace. Ambient `PATH`
//! is never searched for helper code. Build the standalone helper with
//! `cargo build -p adam-sandbox-shell --bin adam-shell-worker`. This is a required deployment
//! prerequisite; merely linking this crate is no longer enough to promise isolation.
//!
//! Successful commands preserve cwd, functions, aliases and exported variables. Timeout,
//! cancellation and explicit stop kill and reap the child; that session then rejects further
//! commands instead of silently losing state. Workspace files remain available for a new
//! session. [`ShellInterpreter::run`] retains its complete-before-return API, with a 64 MiB
//! combined captured-output limit that fails explicitly. Backend `spawn` streams with bounded
//! backpressure, and native file APIs remain streams for large artifacts.
//! Background jobs belong to the command that starts them and finish before its completion;
//! they cannot emit output into a later command. A nonterminating background job is subject to
//! the same parent-enforced timeout or cancellation as its foreground command.
//!
//! Managed file commands translate logical `/workspace` paths. The interpreter's `pwd` and
//! `$PWD` continue to report the session's original absolute path. The Linux confined root
//! also exposes the workspace at `/workspace`; macOS retains the prior logical-path behavior
//! of the managed commands. Runtime library files needed to launch the macOS helper are
//! read-only; host user data outside the workspace and all network access remain denied.
//! File access predicates report the confined process's effective access. In particular,
//! macOS `test -x` rejects regular files under Seatbelt even when their preserved native
//! mode includes executable bits; directory search permissions remain distinct.
//!
//! # Coreutils: hand-rolled, not `uu_*`
//!
//! See [`coreutils`]'s module doc comment for why the `uu_*` uutils crates were inspected and
//! rejected in favor of a hand-rolled, jail-aware set (their `uumain` entry points write
//! directly to the real process's stdout/stderr with no per-invocation redirection hook, which
//! is incompatible with hosting multiple concurrent sandbox sessions in one server process).
//!
//! # Unsupported commands and output truncation
//!
//! Anything that is neither a `brush-builtins` builtin nor one of [`coreutils`]'s hand-rolled
//! ones resolves the same way real bash resolves a missing `PATH` entry — `brush-core`'s own
//! `ErrorKind::CommandNotFound` — because this backend deliberately sets `PATH` to the empty
//! string (see [`interpreter`]) so command lookup can never fall through to a real host binary,
//! matching eve's just-bash "no real binaries" behavior. [`truncate_output`] ports eve's
//! `execution/sandbox/truncate-output.ts` byte-for-byte (line/byte budgets, per-line cap,
//! `" [truncated]"` suffix) for callers (this crate's own tests, and `adam-tools`' bash tool
//! outside this slice) that need the same output-truncation contract eve's tools apply uniformly
//! across bash, grep, glob, read_file, and web_fetch.

// Concrete I/O backend crate: talks to a real, on-disk filesystem and a real clock, per the
// plan's carve-out for backend crates (see crates/adam-sandbox-process/src/lib.rs for the exact
// pattern this follows). `adam-sandbox` itself stays clock/env-injected; this crate is one of the
// concrete adapters that composes on top of it. `tokio::time::sleep`/`timeout` are used to
// enforce `SandboxRunOptions.timeout_ms` outside the child interpreter, so CPU-bound shell
// loops cannot prevent cancellation and process reaping.
#![allow(clippy::disallowed_methods)]

pub mod backend;
pub mod capture;
mod core;
pub mod coreutils;
pub mod interpreter;
pub mod jail;
mod jailed_cd;
mod pi_filesystem;
pub mod registration;
pub mod shell_quote;
pub mod truncate_output;
pub mod worker;

pub use backend::{BACKEND_NAME, ShellBackend};
pub use interpreter::ShellInterpreter;
pub use jail::Jail;
