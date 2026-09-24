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

pub mod bundle;
pub mod eve_harness;
pub mod observed_store;

use std::future::Future;
use std::sync::Arc;

use adam_workflow::Clock as _;
use adam_workflow::executor::ExecutionOutcome;
use adam_workflow::{
    Engine, EngineConfig, ManualClock, MemoryStore, StartOptions, WorkflowCtx, WorkflowError,
};
use serde_json::Value as JsonValue;

/// A virtual-time world: one engine whose store is an [`observed_store::ObservedStore`] over a
/// `MemoryStore`, both sharing one [`ManualClock`] (see [`build_engine_with_clock`] for why the
/// store must share it).
pub struct World {
    pub engine: Arc<Engine>,
    pub clock: Arc<ManualClock>,
    pub store: Arc<observed_store::ObservedStore>,
}

impl World {
    pub fn new() -> Self {
        let clock = Arc::new(ManualClock::new(chrono::Utc::now()));
        let store =
            observed_store::ObservedStore::new(Arc::new(MemoryStore::with_clock(clock.clone())));
        let shared: adam_workflow::store::SharedStore = store.clone();
        let engine = Engine::with_clock(
            shared,
            adam_workflow::WorkflowRegistry::new(),
            EngineConfig {
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("adam-session-tests")
            },
            clock.clone(),
        );
        Self {
            engine,
            clock,
            store,
        }
    }

    /// Drives every live run in the store until `primary` is terminal, in virtual time: each sweep
    /// executes every non-terminal run once (so a run started by another run's step, or one
    /// resumed by it, makes progress without a background worker); when a sweep appends nothing,
    /// the clock jumps straight to the earliest parked run's timer. Bounded by `max_sweeps`, and
    /// returns `primary`'s last outcome if the world goes quiet with no timer left to fire.
    pub async fn drive(&self, primary: &str, max_sweeps: usize) -> ExecutionOutcome {
        self.drive_with(primary, max_sweeps, true).await
    }

    /// [`Self::drive`] with the clock frozen: returns once the world goes quiet instead of
    /// firing the next timer, so a durable sleep never elapses (eve's tests that mock `sleep` to
    /// a promise that never settles).
    #[allow(dead_code)]
    pub async fn drive_frozen(&self, primary: &str, max_sweeps: usize) -> ExecutionOutcome {
        self.drive_with(primary, max_sweeps, false).await
    }

    async fn drive_with(
        &self,
        primary: &str,
        max_sweeps: usize,
        advance_clock: bool,
    ) -> ExecutionOutcome {
        let mut last = ExecutionOutcome::LeaseLost;
        for _ in 0..max_sweeps {
            let before = self.total_events().await;
            let mut next_wake: Option<chrono::DateTime<chrono::Utc>> = None;
            for run_id in self.live_runs().await {
                let outcome = pump(&self.engine, &run_id).await;
                if let ExecutionOutcome::Parked { wake_at: Some(at) } = &outcome {
                    next_wake = Some(next_wake.map_or(*at, |current| current.min(*at)));
                }
                if run_id == primary {
                    last = outcome;
                }
            }
            if let Ok(status) = self.engine.get_run(primary).status().await
                && status.is_terminal()
            {
                return ExecutionOutcome::Terminal(status);
            }
            if self.total_events().await != before {
                continue;
            }
            match next_wake {
                Some(at) if at > self.clock.now() && !advance_clock => return last,
                Some(at) if at > self.clock.now() => self.clock.set(at),
                Some(_) => {}
                None => return last,
            }
        }
        panic!("world did not settle {primary} within {max_sweeps} sweeps (last: {last:?})");
    }

    async fn live_runs(&self) -> Vec<String> {
        let page = self
            .engine
            .store()
            .list_runs(adam_workflow::store::ListRunsParams {
                limit: 1_000,
                ..Default::default()
            })
            .await
            .expect("list runs");
        let mut runs: Vec<_> = page
            .data
            .into_iter()
            .filter(|run| !run.status.is_terminal())
            .collect();
        runs.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then(a.run_id.cmp(&b.run_id))
        });
        runs.into_iter().map(|run| run.run_id).collect()
    }

    async fn total_events(&self) -> u64 {
        let page = self
            .engine
            .store()
            .list_runs(adam_workflow::store::ListRunsParams {
                limit: 1_000,
                ..Default::default()
            })
            .await
            .expect("list runs");
        page.data.iter().map(|run| run.event_count).sum()
    }

    /// Every run started of `workflow_id`, oldest first.
    pub async fn runs_of(&self, workflow_id: &str) -> Vec<adam_workflow::WorkflowRun> {
        let page = self
            .engine
            .store()
            .list_runs(adam_workflow::store::ListRunsParams {
                workflow_name: Some(workflow_id.to_string()),
                limit: 1_000,
                ..Default::default()
            })
            .await
            .expect("list runs");
        let mut runs = page.data;
        runs.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then(a.run_id.cmp(&b.run_id))
        });
        runs
    }
}

impl Default for World {
    fn default() -> Self {
        Self::new()
    }
}

/// Registers a stand-in for the background workflow-tool-run workflow
/// (`crates/adam-session/src/tools/workflow/workflow.rs`) under its real id, so
/// `BackgroundToolExecutionScope`'s fresh-dispatch path can start a real run and complete its
/// `ready` handshake (`wait_for_task_command_owner`: the run that claimed the task inbox token
/// accepts the command). The body claims `input.hookToken` and then accepts task commands
/// forever — eve's `vi.mock(run-parent.js)` `startTaskRun`/`waitForTaskCommandOwner` pair,
/// realized as an actual run whose started input the test reads back through
/// [`World::runs_of`]. Driving the whole owner body would pull in the model tier for nothing the
/// parent-side assertions look at.
pub fn register_workflow_tool_run_stub(engine: &Arc<Engine>) {
    engine.registry().register_fn(
        adam_session::tools::workflow::start::workflow_tool_run_workflow_id(),
        |ctx, input| {
            Box::pin(async move {
                let token = input
                    .get("hookToken")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                let hook = ctx.create_hook(adam_workflow::ctx::HookOptions {
                    token: Some(token),
                    ..Default::default()
                });
                hook.get_conflict().await?;
                loop {
                    hook.next().await?;
                }
                #[allow(unreachable_code)]
                Ok::<JsonValue, WorkflowError>(JsonValue::Null)
            })
        },
    );
}

/// Builds a fresh engine (`MemoryStore`, one deployment) with an empty registry. Callers
/// register their own throwaway workflows on the returned engine's registry before starting
/// any run — see [`run_ctx`] for the common case of "one workflow, one test".
pub fn build_engine() -> Arc<Engine> {
    let store: adam_workflow::store::SharedStore = Arc::new(MemoryStore::default());
    let registry = adam_workflow::WorkflowRegistry::new();
    Engine::new(
        store,
        registry,
        // Zero idle grace, as in `build_engine_with_clock`: with the default (30 real seconds) a
        // run parked on a hook stays claimed for the whole grace period before `drive` returns,
        // which made every test that seeds a parked run cost 30 wall-clock seconds.
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("adam-session-tests")
        },
    )
}

/// Builds a fresh engine (`MemoryStore`, one deployment) whose clock is the given
/// [`ManualClock`] instead of the system clock, so a test can jump virtual time forward (e.g. past
/// `WORKFLOW_CANCELLATION_SETTLE_MS`) without an equivalent real-time wait. `ctx.now()` inside a
/// workflow body tracks committed event timestamps, which the store stamps from this same clock, so
/// advancing it and re-driving the run (via [`pump`]) is enough to fire due `ctx.sleep`s.
pub fn build_engine_with_clock(clock: Arc<ManualClock>) -> Arc<Engine> {
    // The store must share the engine's clock: it stamps every event's `created_at`, and
    // `ctx.now()` is advanced from those stamps. A `MemoryStore::default()` stamps with the system
    // clock, so jumping only the engine's `ManualClock` fires due timers (the executor reads the
    // engine clock) while `ctx.now()` keeps crawling along in real time — a deadline loop such as
    // the cancellation watchdog's then spins through thousands of instantly-firing 250ms sleeps
    // for the full real-time settle window instead of observing the jump.
    let store: adam_workflow::store::SharedStore = Arc::new(MemoryStore::with_clock(clock.clone()));
    let registry = adam_workflow::WorkflowRegistry::new();
    Engine::with_clock(
        store,
        registry,
        // `park_after` defaults to 30 real seconds (an idle, hook/timer-only body stays claimed
        // that long before the executor gives the lease back), so a driver that only ever calls
        // `execute_once`/`pump` — never relying on the idle grace period to coalesce bursts — gets
        // nothing from it but up to 30 real seconds of internal spinning per virtual `ctx.sleep`
        // once its due timer is already satisfied by a jumped `ManualClock`. Zero it so `pump`
        // hands control back to the test the instant a run has nothing left to fire, matching the
        // "one virtual step per `pump` call" model the tests below are written against.
        EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..EngineConfig::for_deployment("adam-session-tests")
        },
        clock,
    )
}

/// Claims and executes `run_id` inline exactly once (no real-time wait between parks), unlike
/// [`Engine::drive`] which sleeps in real wall-clock time while waiting for a timed park. Callers
/// drive virtual time themselves by advancing a [`ManualClock`] between calls.
pub async fn pump(engine: &Arc<Engine>, run_id: &str) -> adam_workflow::executor::ExecutionOutcome {
    engine
        .execute_once(run_id)
        .await
        .expect("execute_once succeeds")
}

/// Registers `body` as a one-off workflow and starts a run of it with a fixed `run_id`, like
/// [`run_ctx_on`], but returns the started handle instead of driving it — for tests that need to
/// [`pump`] the run themselves between virtual-time advances instead of letting [`Engine::drive`]
/// sleep in real wall-clock time.
pub async fn start_ctx<F, Fut>(
    engine: &Arc<Engine>,
    run_id: &str,
    body: F,
) -> adam_workflow::RunHandle
where
    F: Fn(WorkflowCtx) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<JsonValue, WorkflowError>> + Send + 'static,
{
    let workflow_id = format!("workflow//adam-session-tests//{run_id}");
    engine
        .registry()
        .register_fn(workflow_id.clone(), move |ctx, _input| Box::pin(body(ctx)));
    engine
        .start(
            &workflow_id,
            JsonValue::Null,
            StartOptions {
                run_id: Some(run_id.to_string()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start harness workflow")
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
        .drive(handle.run_id())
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
        .drive(handle.run_id())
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

/// Starts a workflow with the given `run_id` that parks on a hook registered at the given
/// (caller-chosen) `token`, so `getRun(run_id).status` reads back `"running"` until the caller
/// resumes that token, at which point the run completes and status reads back `"completed"`.
/// Used to simulate a task run whose cooperative cleanup finishes partway through the cancellation
/// watchdog's settle window.
pub async fn seed_hook_gated_run(engine: &Arc<Engine>, run_id: &str, token: &str) {
    let workflow_id = format!("workflow//adam-session-tests//{run_id}");
    let token_owned = token.to_string();
    engine
        .registry()
        .register_fn(workflow_id.clone(), move |ctx, _input| {
            let token = token_owned.clone();
            Box::pin(async move {
                let hook = ctx.create_hook(adam_workflow::ctx::HookOptions {
                    token: Some(token),
                    ..Default::default()
                });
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
        .expect("start hook-gated workflow");
    let outcome = engine
        .drive(handle.run_id())
        .await
        .expect("drive hook-gated workflow to its park");
    assert!(
        matches!(
            outcome,
            adam_workflow::executor::ExecutionOutcome::Parked { .. }
        ),
        "hook-gated run should park waiting on its hook, got {outcome:?}"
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
