//! `adam-acp-buzz`: presents an adam agent to Buzz over ACP (port of
//! `packages/eve-buzz-acp-adapter`).
//!

// A standalone connector process (like `adam-host`), not a durable workflow body: it legitimately
// reads wall-clock time, `HOME`/`ADAM_*` environment variables, and uses `tokio::time::{sleep,
// timeout}` for real process/publication timeouts. The disallowed-methods lint (plan decision 14)
// targets `mod workflow_bodies` only.
#![allow(clippy::disallowed_methods)]
//!
//! Buzz launches an ACP agent as a custom harness subprocess and expects it to publish its own
//! reply, while a plain ACP agent (like the one [`adam_acp`] serves) instead streams assistant
//! text back to its client. This crate is the compatibility proxy that sits between Buzz and an
//! adam agent's ACP connection: it intercepts `session/prompt`/`session/update` traffic, parses
//! Buzz's prompt-framed routing context, collects the final assistant text, and publishes it
//! through the local Buzz CLI — exactly what `eve-buzz-acp-adapter` does for eve, with the same
//! idempotent-publication and owner-only author-gate safeguards. See each module for its eve
//! source file.
//!
//! ## Deviations from eve (recorded, not stubs)
//!
//! - **No spawned interpreter binary.** eve's adapter always spawns a subprocess of the shared
//!   `eve` CLI (`resolveBundledEveBin()`), for both local and deployed targets, because eve's own
//!   `eve acp` command already knows how to either boot a local dev server or dial a URL
//!   ([`cli/acp/command.ts`] in the eve source). adam has no such interpreter: an adam binary is
//!   one specific compiled agent, and the CLI that knows how to boot a local dev server is
//!   `adam-cli`, not this crate (`adam-acp-buzz` may only depend on `adam-acp`/`adam-client`/
//!   `adam-protocol` per the workspace's dependency-direction rules — the same reason `adam-host`
//!   is off limits to `adam-channel*`). So: a **local** target still spawns a subprocess, exactly
//!   like eve, but of the `adam` CLI binary (`--adam-bin`/`ADAM_BIN`, default `"adam"` on `PATH`)
//!   invoked with `acp`/`info --json` and `current_dir` set to the target directory — the literal
//!   counterpart of eve's `spawn(node, [eveBin, "acp"], {cwd})`. A **deployed** target skips the
//!   subprocess entirely and calls [`adam_acp::run_acp_on_streams`] in-process against the given
//!   URL over an in-memory duplex pipe, which eve could not do (no in-process ACP library to link
//!   against across a JS package boundary) but this crate's own dependency graph makes possible.
//! - **No Vercel.** eve's install flow can verify a Vercel-protected deployment (Trusted Sources,
//!   `VercelDeploymentProtectionError`, a recorded `vercelScope`) and its harness records that
//!   scope. adam has no Vercel deploy target (plan: "self-hosted... No Vercel dependency"), so
//!   `adam-target::read_target_info`'s remote path is a plain authenticated HTTP `GET /eve/v1/info`
//!   (via [`adam_client::Client::info`]) with no redirect-to-SSO special case and no scope field.
//! - **No wizard crate yet.** eve's interactive installer is built on `eve/setup`'s prompter
//!   framework, which has no adam counterpart in this workspace yet (`adam-setup` is a later
//!   phase). [`install_flow::TerminalPrompter`] is a small, self-contained stdin/stdout prompter
//!   implementing the same [`install_flow::InstallPrompter`] seam eve's `InstallPrompter`
//!   interface defines, so the non-interactive flags (`--local`/`--url`/`--yes`) and the
//!   interactive flow both work today and can be swapped for `adam-setup`'s prompter later without
//!   changing `install_flow`'s public functions.

pub mod buzz_context;
pub mod environment;
pub mod harness;
pub mod install_flow;
pub mod model;
pub mod proxy;
pub mod publication_state;
pub mod publisher;
pub mod target;
pub mod types;

pub use proxy::{ProxyOptions, run_proxy};

/// Error type used across this crate's public API.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
