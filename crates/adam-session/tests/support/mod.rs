//! Test-support harness that ports eve's `vi.mock`-based workflow-runtime fakes
//! (`execution/tasks/parent/*.test.ts`) to a real, in-memory `adam-workflow` engine.
//!
//! eve's parent-task tests mock the whole `#internal/workflow/runtime.js` module
//! (`sendCommand`, `getRun`, `cancelRun`, hook creation, …) and assert on the mock's recorded
//! calls. `adam_workflow::WorkflowCtx` has no such seam — its fields are private and it is only
//! ever constructed by the engine for a running workflow body — so there is no way to build a
//! *fake* `WorkflowCtx`. Instead this harness runs a real [`adam_workflow::Engine`] backed by
//! [`adam_workflow::MemoryStore`], registers one throwaway workflow per test whose body is the
//! test's own closure, and drives it to completion. The closure gets a real, live `WorkflowCtx`
//! to hand to the parent-task functions under test, and assertions are made either on the
//! closure's return value or on real engine/store state (`list_hooks`, run status, …) rather
//! than on a mocked call log.
#![allow(dead_code)]

use std::future::Future;
use std::sync::Arc;

use adam_workflow::{Engine, EngineConfig, MemoryStore, StartOptions, WorkflowCtx, WorkflowError};
use serde_json::Value as JsonValue;

/// Builds a fresh engine (`MemoryStore`, one deployment) with an empty registry. Callers
/// register their own throwaway workflows on the returned engine's registry before starting
/// any run — see [`run_ctx`] for the common case of "one workflow, one test".
pub fn build_engine() -> Arc<Engine> {
    let store: adam_workflow::store::SharedStore = Arc::new(MemoryStore::default());
    let registry = adam_workflow::WorkflowRegistry::new();
    Engine::new(
        store,
        registry,
        EngineConfig::for_deployment("adam-session-tests"),
    )
}

/// Registers `body` as a one-off workflow, starts a run of it with a fixed `run_id` (so callers
/// can address it from elsewhere, e.g. `engine.get_run(run_id)`), and drives it to completion.
///
/// Returns the engine (so the test can keep inspecting store state after the run settles) and
/// the run's outcome.
pub async fn run_ctx<F, Fut>(
    run_id: &str,
    body: F,
) -> (Arc<Engine>, Result<JsonValue, WorkflowError>)
where
    F: Fn(WorkflowCtx) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<JsonValue, WorkflowError>> + Send + 'static,
{
    let engine = build_engine();
    run_ctx_on(&engine, run_id, body).await
}

/// Same as [`run_ctx`] but reuses an existing engine (so the test can pre-seed other runs on
/// the same store before exercising the one under test).
pub async fn run_ctx_on<F, Fut>(
    engine: &Arc<Engine>,
    run_id: &str,
    body: F,
) -> (Arc<Engine>, Result<JsonValue, WorkflowError>)
where
    F: Fn(WorkflowCtx) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<JsonValue, WorkflowError>> + Send + 'static,
{
    let workflow_id = format!("workflow//adam-session-tests//{run_id}");
    engine
        .registry()
        .register_fn(workflow_id.clone(), move |ctx, _input| Box::pin(body(ctx)));
    let handle = engine
        .start(
            &workflow_id,
            JsonValue::Null,
            StartOptions {
                run_id: Some(run_id.to_string()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start harness workflow");
    let _ = engine
        .drive(&handle.run_id())
        .await
        .expect("drive harness workflow");
    let outcome = handle.return_value().await;
    (Arc::clone(engine), outcome)
}

/// Starts and drives a trivial workflow with the given `run_id` that immediately completes with
/// `output`. Useful for seeding a `getRun(run_id).status` read a test exercises without caring
/// about that other run's body.
pub async fn seed_completed_run(engine: &Arc<Engine>, run_id: &str, output: JsonValue) {
    let (_, result) = run_ctx_on(engine, run_id, move |_ctx| {
        let output = output.clone();
        async move { Ok(output) }
    })
    .await;
    result.expect("seed run completes");
}

/// Starts a workflow with the given `run_id` that fails immediately, so `getRun(run_id).status`
/// reads back `"failed"`.
pub async fn seed_failed_run(engine: &Arc<Engine>, run_id: &str) {
    let (_, result) = run_ctx_on(engine, run_id, |_ctx| async move {
        Err(WorkflowError::failed("seeded failure"))
    })
    .await;
    assert!(result.is_err(), "seed run fails");
}

/// Starts a workflow with the given `run_id` that parks forever on an unresolved hook, so
/// `getRun(run_id).status` reads back `"running"`.
pub async fn seed_running_run(engine: &Arc<Engine>, run_id: &str) {
    let workflow_id = format!("workflow//adam-session-tests//{run_id}");
    engine
        .registry()
        .register_fn(workflow_id.clone(), |ctx, _input| {
            Box::pin(async move {
                let hook = ctx.create_hook(adam_workflow::ctx::HookOptions::default());
                hook.get_conflict().await?;
                hook.next().await?;
                Ok(JsonValue::Null)
            })
        });
    let handle = engine
        .start(
            &workflow_id,
            JsonValue::Null,
            StartOptions {
                run_id: Some(run_id.to_string()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start seeded running workflow");
    let outcome = engine
        .drive(&handle.run_id())
        .await
        .expect("drive seeded running workflow");
    assert!(
        matches!(
            outcome,
            adam_workflow::executor::ExecutionOutcome::Parked { .. }
        ),
        "seeded run should park, got {outcome:?}"
    );
}

/// Cancels a run in place (so `getRun(run_id).status` reads back `"cancelled"`).
pub async fn seed_cancelled_run(engine: &Arc<Engine>, run_id: &str) {
    seed_running_run(engine, run_id).await;
    engine
        .cancel_run(run_id, None)
        .await
        .expect("cancel seeded run");
}
