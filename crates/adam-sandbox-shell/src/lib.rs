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
//! # The filesystem: a real jailed directory, not a virtual one
//!
//! `brush-core`'s `Shell` tracks a real `std::path::PathBuf` working directory and touches the
//! real filesystem directly for every builtin, redirection, and glob — it has no virtual/pluggable
//! filesystem abstraction the way `just-bash`'s `IFileSystem` does. So instead of a true virtual
//! `/workspace` root, this backend roots a real, `cap_std`-opened scratch directory per session
//! (the same `.adam/sandbox/<backend>/{sessions,templates}/<key>` layout
//! `adam-sandbox-process` uses) and jails every path the interpreter or a hand-rolled coreutil
//! touches to stay inside it — see [`jail`] and `coreutils::support` for exactly how. The
//! logical `/workspace` mapping the plan calls for is honored at the
//! [`adam_definitions::sandbox::InternalSandboxSession::resolve_path`] layer (the file-read/
//! write/list/delete/stat surface every backend shares — identical to `adam-sandbox-process`'s
//! own mapping); the interpreter's own `pwd`/`$PWD` report the real on-disk jail path, since
//! faking a literal `/workspace` there would require an OS-level chroot (root-only,
//! non-portable, and out of scope for a "dependency-free fallback" backend). This is recorded as
//! a deliberate, documented scope decision, not a silent gap.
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
// enforce `SandboxRunOptions.timeout_ms` on an in-process interpreter call (there is no child
// process to `kill()` on timeout, only a future to stop polling).
#![allow(clippy::disallowed_methods)]

pub mod backend;
pub mod capture;
pub mod coreutils;
pub mod interpreter;
pub mod jail;
mod jailed_cd;
mod pi_filesystem;
pub mod registration;
pub mod shell_quote;
pub mod truncate_output;

pub use backend::{BACKEND_NAME, ShellBackend};
pub use interpreter::ShellInterpreter;
pub use jail::Jail;
