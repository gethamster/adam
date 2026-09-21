//! Snippets for `docs/evals/targets.md`.

use adam_client::transport::Method;
use adam_evals::spawn::SpawnTargetOptions;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext};
use std::path::PathBuf;

adam::eval_config! {}

/// `t.target()` is always available; `dispatch_schedule` and `attach_session` bring events
/// from outside the eval (a dev-only schedule dispatch here) into the run-level assertions.
#[adam::eval]
async fn heartbeat(t: EvalContext) -> Result<(), EvalAbort> {
    let dispatched = t.target().dispatch_schedule("heartbeat").await?;
    t.target()
        .attach_session(&dispatched.session_ids[0], None)
        .await?;
    t.succeeded();
    t.called_tool("send_report", Default::default());
    Ok(())
}

/// `t.target().fetch(path, method, body)` performs an authenticated fetch against the target,
/// for exercising channel and webhook ingress directly.
#[adam::eval]
async fn webhook_ingress(t: EvalContext) -> Result<(), EvalAbort> {
    let response = t
        .target()
        .fetch("/webhooks/incoming", Method::Post, None)
        .await?;
    let status = response.status;
    t.check(
        serde_json::json!(status),
        adam_evals::expect::satisfies(
            |value| {
                value
                    .as_u64()
                    .is_some_and(|status| (200..300).contains(&status))
            },
            "webhook route accepted the request",
        ),
    );
    Ok(())
}

/// `t.target().watch_turn(session_id, start_index)` starts consuming an externally-created
/// turn immediately, for coordinating with mid-turn work before it settles. Written as a plain
/// helper (not `#[adam::eval]`, which takes only the context) so an eval can call it with a
/// session id discovered at runtime.
async fn watch_an_external_turn(t: &EvalContext, session_id: &str) -> Result<(), EvalAbort> {
    let live = t.target().watch_turn(session_id, None)?;
    live.wait_for_event("actions.requested", None).await?;
    let turn = live.result().await?;
    turn.event_order([adam_evals::EventMatch::new("turn.completed")]);
    Ok(())
}

/// Building (then starting) a package vs. starting an already-built binary.
pub fn build_then_spawn(app_root: PathBuf) -> SpawnTargetOptions {
    SpawnTargetOptions::new(app_root).cargo_package("weather-agent")
}

pub fn spawn_prebuilt(app_root: PathBuf, built_binary_path: PathBuf) -> SpawnTargetOptions {
    SpawnTargetOptions::new(app_root).binary(built_binary_path)
}
