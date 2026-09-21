//! `agent/sandbox/sandbox.ts`: sandbox lifecycle fixture. `bootstrap` runs once per template and
//! writes a marker file; `on_session` runs once per live session and writes a per-session marker.
//!
//! eve's version also installs a custom Python CLI onto PATH during bootstrap and starts a
//! Python HTTP "fanout barrier" server during `onSession`, exercised by
//! `evals/sandbox/cli-install.eval.ts` and `evals/sandbox/bash-curl-fanout.eval.ts`. Both are
//! intentionally left unported here (see this fixture's final report) — they add substantial
//! surface (a generated Python CLI script, a threaded HTTP server with a concurrency barrier)
//! for two evals that are `t.skip`'d anyway, so the marker-file core of the lifecycle (which
//! `bootstrap.eval.rs`/`session-setup.eval.rs` DO exercise) is what's ported.
//!
//! Backend is left as the framework default (`backend: None`) so this fixture works with
//! whatever backend `adam serve` resolves by default, mirroring eve's own `defaultBackend()`
//! framework-default indirection.
use std::sync::Arc;

pub const SANDBOX_MARKER_PATH: &str = "/workspace/smoke-marker.txt";
pub const SANDBOX_MARKER_TOKEN: &str = "sandbox-bootstrap-ok-J3Q";
pub const SANDBOX_SESSION_MARKER_PATH: &str = "/workspace/session-marker.txt";
pub const SANDBOX_SESSION_MARKER_TOKEN: &str = "sandbox-onsession-ok-X5T";

adam::export!(adam::SandboxDefinition::Own(adam::OwnSandboxDefinition {
    backend: None,
    description: Some("Sandbox lifecycle fixture exercising bootstrap/on_session.".to_string()),
    on_session: Some(Arc::new(|ctx: adam::SandboxSessionContext| {
        Box::pin(async move {
            let sandbox = (ctx.use_session)(None).await?;
            sandbox
                .write_text_file(
                    SANDBOX_SESSION_MARKER_PATH,
                    SANDBOX_SESSION_MARKER_TOKEN.to_string(),
                )
                .await?;
            Ok(())
        })
    })),
    bootstrap: Some(Arc::new(|ctx: adam::SandboxBootstrapContext| {
        Box::pin(async move {
            let sandbox = (ctx.use_template)(None).await?;
            sandbox
                .write_text_file(SANDBOX_MARKER_PATH, SANDBOX_MARKER_TOKEN.to_string())
                .await?;
            Ok(())
        })
    })),
    revalidation_key: Some(Arc::new(|| Ok("agent-tools-sandbox-bootstrap-v1".to_string()))),
}));
