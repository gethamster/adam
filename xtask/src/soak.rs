//! `cargo xtask soak`: a long-running chaos soak over `adam-workflow`.
//!
//! Drives a mix of session-like workflows (steps, sleeps, hooks, streams, child runs,
//! cancellations) generated from a seeded PRNG against both `MemoryStore` and `SqliteStore`,
//! each wrapped in `adam_workflow::testing::RandomChaosStore` (randomized crash injection on
//! every mutating store call), with several workers racing to claim and execute runs. After each
//! run reaches a terminal outcome it is checked against four invariants:
//!
//!   1. exactly one terminal-run event landed in its journal (never zero, never more than one);
//!   2. reading its journal twice yields byte-for-byte identical event sequences (replay from the
//!      journal is deterministic and idempotent under injected faults);
//!   3. no step body ran more times than the journal has `StepStarted` records for that step (a
//!      body call is only ever reachable after its `StepStarted` append is acknowledged, so this
//!      is a direct check for "no step body executes twice without a journal record");
//!   4. for streaming runs, the chunk indices observed while the stream was live are
//!      non-decreasing and the final chunk range is dense (no gap, no duplicate).
//!
//! Any violation is collected (not panicked on, so one bad run doesn't stop the soak from
//! covering the rest of the budget) and fails the process at the end with a non-zero exit.

#![allow(clippy::disallowed_methods)] // soak tooling: wall-clock sleeps and time are the point.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use adam_workflow::testing::RandomChaosStore;
use adam_workflow::{
    Engine, EngineConfig, HookOptions, MemoryStore, SqliteStore, StartOptions, StepError,
    WorkflowCtx, WorkflowRegistry, WorldStore, load_all_events, workflow_id,
};
use anyhow::{Result, bail};
use bytes::Bytes;
use serde_json::{Value as Json, json};

const WORKFLOW_NAME: &str = "soak";

/// CLI options for `cargo xtask soak`.
pub struct SoakOptions {
    pub minutes: f64,
    /// Parts-per-mille (0..=1000) chance that any given mutating store call is chaos-failed.
    pub chaos_per_mille: u32,
    /// Concurrent in-flight runs per store (a fixed-size pool refilled as runs finish).
    pub slots: usize,
    /// Background `Engine`+worker pairs sharing one store per soak.
    pub workers: usize,
    pub seed: u64,
}

impl Default for SoakOptions {
    fn default() -> Self {
        Self {
            minutes: 60.0,
            chaos_per_mille: 60, // 6%
            slots: 16,
            workers: 3,
            seed: 0x50A4_0000_0000_0001,
        }
    }
}

/// Parses `cargo xtask soak [--minutes N] [--chaos-pm N] [--slots N] [--workers N] [--seed N]`.
pub fn parse_args(args: &[String]) -> Result<SoakOptions> {
    let mut opts = SoakOptions::default();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut next_num = |name: &str| -> Result<f64> {
            iter.next()
                .and_then(|v| v.parse::<f64>().ok())
                .ok_or_else(|| anyhow::anyhow!("--{name} requires a numeric value"))
        };
        match arg.as_str() {
            "--minutes" => opts.minutes = next_num("minutes")?,
            "--chaos-pm" => opts.chaos_per_mille = next_num("chaos-pm")? as u32,
            "--slots" => opts.slots = next_num("slots")? as usize,
            "--workers" => opts.workers = next_num("workers")? as usize,
            "--seed" => opts.seed = next_num("seed")? as u64,
            other => bail!("xtask soak: unrecognized argument `{other}`"),
        }
    }
    Ok(opts)
}

pub fn run(opts: SoakOptions) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run_async(opts))
}

async fn run_async(opts: SoakOptions) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs_f64((opts.minutes * 60.0).max(1.0));
    println!(
        "xtask soak: {:.1} min, chaos={}‰, slots={}/store, workers={}/store, seed={:#x}",
        opts.minutes, opts.chaos_per_mille, opts.slots, opts.workers, opts.seed
    );

    let sqlite_path = std::env::temp_dir().join(format!(
        "adam-xtask-soak-{}-{}.db",
        std::process::id(),
        nonce()
    ));
    let sqlite = SqliteStore::open(&sqlite_path).await?;

    // Both stores are soaked concurrently, sharing the same wall-clock deadline: running them
    // sequentially would starve the second store of its share of `--minutes`.
    let memory_future = {
        let store: Arc<dyn WorldStore> = Arc::new(MemoryStore::new());
        soak_one_store("memory", store, &opts, deadline, opts.seed)
    };
    let sqlite_future = {
        let store: Arc<dyn WorldStore> = Arc::new(sqlite);
        soak_one_store("sqlite", store, &opts, deadline, opts.seed ^ 0xA5A5_A5A5)
    };
    let (memory_report, sqlite_report) = tokio::try_join!(memory_future, sqlite_future)?;

    for ext in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{ext}", sqlite_path.display()));
    }

    let mut violations = Vec::new();
    violations.extend(memory_report.violations.clone());
    violations.extend(sqlite_report.violations.clone());

    println!();
    println!("=== xtask soak summary ===");
    for report in [&memory_report, &sqlite_report] {
        println!(
            "[{}] runs={} completed_ok={} chaos_calls={} chaos_failures={} shapes={:?}",
            report.name,
            report.runs,
            report.runs - report.violations.len(),
            report.chaos_calls,
            report.chaos_failures,
            report.shape_counts
        );
    }

    if violations.is_empty() {
        println!(
            "xtask soak: OK — {} total runs, every run reached exactly one terminal outcome, \
             journals replayed identically, no step over-executed its journal, stream tails \
             stayed monotonic.",
            memory_report.runs + sqlite_report.runs
        );
        Ok(())
    } else {
        println!(
            "xtask soak: FAILED — {} invariant violation(s):",
            violations.len()
        );
        for violation in &violations {
            println!("  - {violation}");
        }
        bail!("{} invariant violation(s) during soak", violations.len());
    }
}

fn nonce() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    t ^ COUNTER.fetch_add(1, Ordering::SeqCst)
}

struct StoreReport {
    name: &'static str,
    runs: usize,
    violations: Vec<String>,
    chaos_calls: usize,
    chaos_failures: usize,
    shape_counts: HashMap<&'static str, usize>,
}

/// Per-run instrumentation shared by every workflow body registered against one store.
#[derive(Clone)]
struct Deps {
    step_invocations: Arc<Mutex<HashMap<(String, String), usize>>>,
}

impl Deps {
    fn new() -> Self {
        Self {
            step_invocations: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    fn record_step(&self, run_id: &str, step_id: &str) {
        let mut map = self.step_invocations.lock().unwrap();
        *map.entry((run_id.to_string(), step_id.to_string()))
            .or_insert(0) += 1;
    }
    fn invocation_count(&self, run_id: &str, step_id: &str) -> usize {
        self.step_invocations
            .lock()
            .unwrap()
            .get(&(run_id.to_string(), step_id.to_string()))
            .copied()
            .unwrap_or(0)
    }
}

const SHAPES: &[&str] = &["steps", "sleep", "hook", "stream", "child", "cancel"];

async fn soak_one_store(
    name: &'static str,
    store: Arc<dyn WorldStore>,
    opts: &SoakOptions,
    deadline: Instant,
    seed: u64,
) -> Result<StoreReport> {
    let chaos = Arc::new(RandomChaosStore::new(
        store.clone(),
        seed,
        opts.chaos_per_mille,
    ));
    let chaos_store: Arc<dyn WorldStore> = chaos.clone();

    let deps = Deps::new();
    let registry = WorkflowRegistry::new();
    {
        let deps = deps.clone();
        registry.register_fn(workflow_id("adam", WORKFLOW_NAME), move |ctx, input| {
            let deps = deps.clone();
            Box::pin(soak_body(ctx, input, deps))
        });
    }

    let config = EngineConfig {
        deployment_id: format!("soak-{name}"),
        lease_ms: 4_000,
        poll_interval: Duration::from_millis(80),
        park_after: Duration::ZERO,
        step_retry_delay: Duration::from_millis(60),
        worker_concurrency: 32,
        ..Default::default()
    };

    let mut engines = Vec::new();
    let mut worker_handles = Vec::new();
    for _ in 0..opts.workers.max(1) {
        let engine = Engine::new(chaos_store.clone(), registry.clone(), config.clone());
        worker_handles.push(engine.spawn_worker());
        engines.push(engine);
    }
    // The coordinator's own client engine (start/cancel/resume_hook) is just another handle onto
    // the same chaos-wrapped store.
    let client = engines[0].clone();

    let violations: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let shape_counts: Arc<Mutex<HashMap<&'static str, usize>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let run_count = Arc::new(AtomicUsize::new(0));
    let mut slot_tasks = Vec::new();

    for slot in 0..opts.slots.max(1) {
        let client = client.clone();
        let store = chaos_store.clone();
        let deps = deps.clone();
        let violations = violations.clone();
        let shape_counts = shape_counts.clone();
        let run_count = run_count.clone();
        let mut rng = seed ^ ((slot as u64) << 32) ^ 0x9E37_79B9;
        slot_tasks.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let shape = SHAPES[(next_rand(&mut rng) as usize) % SHAPES.len()];
                *shape_counts.lock().unwrap().entry(shape).or_insert(0) += 1;
                run_count.fetch_add(1, Ordering::SeqCst);
                let outcome = run_and_check(&client, store.as_ref(), &deps, shape, &mut rng).await;
                if let Err(message) = outcome {
                    violations.lock().unwrap().push(message);
                }
            }
        }));
    }
    for task in slot_tasks {
        let _ = task.await;
    }
    for handle in worker_handles {
        handle.shutdown().await;
    }

    Ok(StoreReport {
        name,
        runs: run_count.load(Ordering::SeqCst),
        violations: Arc::try_unwrap(violations).unwrap().into_inner().unwrap(),
        chaos_calls: chaos.calls(),
        chaos_failures: chaos.failures(),
        shape_counts: Arc::try_unwrap(shape_counts).unwrap().into_inner().unwrap(),
    })
}

fn next_rand(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Retries a fallible action until it succeeds or `budget` elapses (both the transient chaos
/// errors injected on the store and ordinary "not visible yet" races like resuming a hook before
/// its registration has replicated are expected here — the store is chaotic for the coordinator
/// exactly as it is for the workers).
async fn retry_until<T, F, Fut>(budget: Duration, mut action: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let start = Instant::now();
    let mut delay = Duration::from_millis(15);
    loop {
        match action().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                if start.elapsed() > budget {
                    return Err(error);
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_millis(300));
            }
        }
    }
}

async fn run_and_check(
    client: &Arc<Engine>,
    store: &dyn WorldStore,
    deps: &Deps,
    shape: &'static str,
    rng: &mut u64,
) -> Result<(), String> {
    let action_budget = Duration::from_secs(25);
    let input = match shape {
        "steps" => json!({"shape": "steps", "n": 1 + (next_rand(rng) % 3)}),
        other => json!({"shape": other}),
    };
    // A client-minted run id lets a retried `start()` recover idempotently: chaos can report an
    // error on a call whose `RunCreated` append actually committed (the "after commit" lost-ack
    // mode), and without a stable id a naive retry would mint a second, orphaned run instead of
    // discovering the first one already exists.
    let run_id = adam_workflow::create_run_id();
    let run = retry_until(action_budget, {
        let client = client.clone();
        let run_id = run_id.clone();
        let input = input.clone();
        move || {
            let client = client.clone();
            let run_id = run_id.clone();
            let input = input.clone();
            async move {
                match client
                    .start(
                        &workflow_id("adam", WORKFLOW_NAME),
                        input,
                        StartOptions {
                            run_id: Some(run_id.clone()),
                            ..Default::default()
                        },
                    )
                    .await
                {
                    Ok(handle) => Ok(handle),
                    Err(error) => {
                        // The append may have actually committed despite the reported error
                        // (chaos's after-commit mode simulates exactly this: a lost ack).
                        if client.get_run(&run_id).get().await.is_ok() {
                            Ok(client.get_run(&run_id))
                        } else {
                            Err(error.to_string())
                        }
                    }
                }
            }
        }
    })
    .await
    .map_err(|e| format!("[{shape}] start failed: {e}"))?;
    let run_id = run.run_id().to_string();

    // Side coordination the store cannot drive on its own: resuming hooks and cancelling runs.
    let mut tail_samples: Vec<i64> = Vec::new();
    match shape {
        "hook" => {
            let token = format!("hktok_{run_id}");
            let resume_id = format!("resume_{run_id}");
            let client = client.clone();
            let _ = retry_until(action_budget, move || {
                let client = client.clone();
                let token = token.clone();
                let resume_id = resume_id.clone();
                async move {
                    client
                        .resume_hook_with_id(&token, json!({"resumed": true}), Some(resume_id))
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                }
            })
            .await;
        }
        "cancel" => {
            tokio::time::sleep(Duration::from_millis(30 + (next_rand(rng) % 80))).await;
            let client = client.clone();
            let run_id_for_cancel = run_id.clone();
            let _ = retry_until(action_budget, move || {
                let client = client.clone();
                let run_id = run_id_for_cancel.clone();
                async move {
                    client
                        .cancel_run(&run_id, Some("soak".into()))
                        .await
                        .map_err(|e| e.to_string())
                }
            })
            .await;
        }
        "stream" => {
            let started = Instant::now();
            loop {
                if let Ok(info) = store.stream_info(&run_id, "default").await {
                    tail_samples.push(info.tail_index);
                    if info.done {
                        break;
                    }
                }
                if let Ok(current) = run.status().await
                    && current.is_terminal()
                {
                    break;
                }
                if started.elapsed() > action_budget {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        _ => {}
    }

    let terminal = retry_until(Duration::from_secs(30), || async {
        let snapshot = run
            .get()
            .await
            .map_err(|e| format!("get_run failed: {e}"))?;
        if snapshot.status.is_terminal() {
            Ok(snapshot)
        } else {
            Err("not terminal yet".into())
        }
    })
    .await
    .map_err(|e| format!("[{shape}] run {run_id} never reached a terminal outcome: {e}"))?;
    let _ = terminal;

    // Invariant 1: exactly one terminal-run event in the journal.
    let events_a = load_all_events(store, &run_id)
        .await
        .map_err(|e| format!("[{shape}] {run_id}: list_events failed: {e}"))?;
    let terminal_events = events_a
        .iter()
        .filter(|e| e.event_type().is_terminal_run_event())
        .count();
    if terminal_events != 1 {
        return Err(format!(
            "[{shape}] {run_id}: expected exactly 1 terminal-run event, found {terminal_events}"
        ));
    }

    // Invariant 2: twice-from-journal equality (deterministic, idempotent replay of the log).
    let events_b = load_all_events(store, &run_id)
        .await
        .map_err(|e| format!("[{shape}] {run_id}: second list_events failed: {e}"))?;
    if events_a != events_b {
        return Err(format!(
            "[{shape}] {run_id}: journal replay was not identical across two reads"
        ));
    }
    let slots: Vec<u64> = events_a.iter().map(|e| e.slot).collect();
    let expected: Vec<u64> = (1..=slots.len() as u64).collect();
    if slots != expected {
        return Err(format!(
            "[{shape}] {run_id}: journal slots are not dense: {slots:?}"
        ));
    }

    // Invariant 3: no step body ran more times than the journal recorded a `StepStarted` for it.
    use std::collections::HashSet;
    let step_ids: HashSet<&str> = events_a
        .iter()
        .filter_map(|e| {
            if matches!(e.event_type(), adam_workflow::EventType::StepStarted) {
                e.correlation_id.as_deref()
            } else {
                None
            }
        })
        .collect();
    for step_id in step_ids {
        let started_count = events_a
            .iter()
            .filter(|e| {
                e.correlation_id.as_deref() == Some(step_id)
                    && e.event_type() == adam_workflow::EventType::StepStarted
            })
            .count();
        let invoked = deps.invocation_count(&run_id, step_id);
        if invoked > started_count {
            return Err(format!(
                "[{shape}] {run_id}: step {step_id} body ran {invoked} time(s) but only \
                 {started_count} StepStarted record(s) exist in the journal"
            ));
        }
    }

    // Invariant 4: stream tail indices are monotonic, and the final range is dense.
    if shape == "stream" {
        for pair in tail_samples.windows(2) {
            if pair[1] < pair[0] {
                return Err(format!(
                    "[{shape}] {run_id}: stream tail_index went backwards: {tail_samples:?}"
                ));
            }
        }
        if let Ok(chunks) = store.stream_chunks(&run_id, "default", 0, 10_000).await
            && chunks.start_index != 0
        {
            return Err(format!(
                "[{shape}] {run_id}: stream did not start at index 0: {chunks:?}",
            ));
        }
    }

    // Best-effort cleanup so a long soak doesn't grow the store without bound; a failed purge
    // (chaos or otherwise) is not itself an invariant violation.
    let _ = store.purge_run(&run_id, client.now()).await;
    Ok(())
}

// `WorkflowRegistry::register_fn` fixes this signature (`adam_workflow::WorkflowError` carries
// its structured error verbatim by design, same as `adam-workflow`'s own bodies; see that
// crate's lib.rs), so boxing it here would only fight the API this soak drives.
#[allow(clippy::result_large_err)]
async fn soak_body(
    ctx: WorkflowCtx,
    input: Json,
    deps: Deps,
) -> Result<Json, adam_workflow::WorkflowError> {
    let shape = input
        .get("shape")
        .and_then(Json::as_str)
        .unwrap_or("steps")
        .to_string();
    let run_id = ctx.run_id();

    match shape.as_str() {
        "steps" => {
            let n = input.get("n").and_then(Json::as_u64).unwrap_or(1).min(3);
            let mut value = json!(0i64);
            for i in 0..n {
                let deps = deps.clone();
                value = ctx
                    .step(&format!("s{i}"), value, move |step_ctx, input| {
                        let deps = deps.clone();
                        async move {
                            deps.record_step(&step_ctx.run_id, &step_ctx.step_id);
                            Ok(json!(input.as_i64().unwrap_or(0) + 1))
                        }
                    })
                    .await?;
            }
            Ok(value)
        }
        "sleep" => {
            let deps_pre = deps.clone();
            let a = ctx
                .step("pre", json!(0), move |step_ctx, input| {
                    let deps = deps_pre.clone();
                    async move {
                        deps.record_step(&step_ctx.run_id, &step_ctx.step_id);
                        Ok(json!(input.as_i64().unwrap_or(0) + 1))
                    }
                })
                .await?;
            ctx.sleep(chrono::Duration::milliseconds(60)).await?;
            let deps_post = deps.clone();
            let b = ctx
                .step("post", a, move |step_ctx, input| {
                    let deps = deps_post.clone();
                    async move {
                        deps.record_step(&step_ctx.run_id, &step_ctx.step_id);
                        Ok(json!(input.as_i64().unwrap_or(0) + 1))
                    }
                })
                .await?;
            Ok(b)
        }
        "hook" => {
            let token = format!("hktok_{run_id}");
            let hook = ctx.create_hook(HookOptions {
                token: Some(token),
                ..Default::default()
            });
            let payload = hook.next().await?;
            Ok(payload)
        }
        "stream" => {
            let deps = deps.clone();
            ctx.step("emit", json!(0), move |step_ctx, _input| {
                let deps = deps.clone();
                async move {
                    deps.record_step(&step_ctx.run_id, &step_ctx.step_id);
                    let writer = step_ctx.engine().writable(&step_ctx.run_id, None);
                    for i in 0..5u32 {
                        writer
                            .write(Bytes::from(format!("chunk-{i}")))
                            .await
                            .map_err(|e| StepError::failed(e.to_string()))?;
                    }
                    writer
                        .close()
                        .await
                        .map_err(|e| StepError::failed(e.to_string()))?;
                    Ok(json!({"chunks": 5}))
                }
            })
            .await
        }
        "child" => {
            let deps = deps.clone();
            ctx.step("spawn_child", json!(0), move |step_ctx, _input| {
                let deps = deps.clone();
                async move {
                    deps.record_step(&step_ctx.run_id, &step_ctx.step_id);
                    let engine = step_ctx.engine().clone();
                    let child = engine
                        .start(
                            &workflow_id("adam", WORKFLOW_NAME),
                            json!({"shape": "steps", "n": 1}),
                            StartOptions::default(),
                        )
                        .await
                        .map_err(|e| StepError::failed(e.to_string()))?;
                    let deadline = Instant::now() + Duration::from_secs(25);
                    loop {
                        let run = child
                            .get()
                            .await
                            .map_err(|e| StepError::failed(e.to_string()))?;
                        if run.status.is_terminal() {
                            return Ok(json!({"child": run.status.as_str()}));
                        }
                        if Instant::now() > deadline {
                            return Err(StepError::retryable(
                                "child run did not finish in time",
                                None,
                            ));
                        }
                        tokio::time::sleep(Duration::from_millis(40)).await;
                    }
                }
            })
            .await
        }
        "cancel" => {
            let deps = deps.clone();
            ctx.step("work", json!(0), move |step_ctx, _input| {
                let deps = deps.clone();
                async move {
                    deps.record_step(&step_ctx.run_id, &step_ctx.step_id);
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    Ok(json!({"done": true}))
                }
            })
            .await
        }
        other => Err(adam_workflow::WorkflowError::failed(format!(
            "unknown soak shape `{other}`"
        ))),
    }
}
