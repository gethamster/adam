//! `agent/lib/fake-service.ts`: resolves this fixture's own HTTP origin for self-referential
//! calls (the outbound leg of the requester-auth and webhook tools) in local and deployed
//! workflow workers.
//!
//! eve's `WORKFLOW_LOCAL_BASE_URL`/`VERCEL_URL`/`PORT` chain assumes the process can always read
//! its own bind port back out of the environment. adam's `serve` takes `--port` as a CLI flag
//! (see `crates/adam/src/serve.rs::resolve_bind_addr`) and stamps nothing back into the
//! environment for the process to read, so this fixture's evals harness
//! (`evals/src/main.rs`) pins a fixed port and exports it as `WORKFLOW_LOCAL_BASE_URL` before
//! spawning the server, keeping eve's env-var seam intact end to end.

use anyhow::{Result, anyhow};

/// `fixtureUrl` (`agent/lib/fake-service.ts`).
///
/// The workspace's `clippy::disallowed_methods` lint bans a raw `std::env::var` read inside a
/// workflow body (non-deterministic on replay) and asks for one "inside a step" instead; adam has
/// no step-scoped primitive a workflow tool body can call into (the same gap
/// `agent/tools/authorize_service.rs` documents), so there is nowhere else to put this read. It
/// is allowed here because the value it reads is fixed for the life of the process (the fixed
/// port `evals/src/main.rs` pins before spawning the server), not live external state, so it
/// replays identically every time — the same justification `tests/http_session.rs` in the `hello`
/// fixture gives for its own use of this allow.
#[allow(clippy::disallowed_methods)]
pub fn fixture_url(path: &str) -> Result<String> {
    let origin = std::env::var("WORKFLOW_LOCAL_BASE_URL")
        .ok()
        .or_else(|| {
            std::env::var("PORT")
                .ok()
                .map(|port| format!("http://127.0.0.1:{port}"))
        })
        .ok_or_else(|| anyhow!("Fixture service origin is unavailable"))?;
    let prefix = std::env::var("EVE_PUBLIC_ROUTE_PREFIX").unwrap_or_default();
    Ok(format!("{}{prefix}{path}", origin.trim_end_matches('/')))
}
