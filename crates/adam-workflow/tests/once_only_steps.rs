//! Once-only steps: a step that sends something outside the system is admitted to the journal
//! before it runs, gets one attempt, and is marked interrupted (never run again) when a resume
//! finds it started and unfinished.
//!
//! The property test is an oracle ported from AgentRun's TLA+ receipts model
//! (Parcha-ai/agentrun, `spec/receipts/Receipts.tla`, Apache-2.0). Each case runs a workflow of
//! once-only and repeatable steps through several "processes": each may fail one journal commit
//! (before or after it lands) or die with a step body in flight, and a final process drives the
//! run to its end; a case may also cancel the run between processes. The model's invariants are
//! then checked against what the world saw (how often each body ran) and the journal:
//!
//! - `I1_AdmitBeforeDispatch`: a body runs only once its attempt is on the journal;
//! - `I3_OneDispatchPerKey`: a once-only body runs at most once, whatever crashed;
//! - `I3_CallRefused`: the workflow never moves past a step that did not complete;
//! - `I7_CompletedDispatchedOnce`: a completed once-only step ran exactly once;
//! - `I7_DoneSettledEveryCall`: a completed run completed every step;
//! - `I7_ReceiptsNeverErased`: the journal only grows, and a completed step stays completed;
//! - `I10_CancelledNeverResumes`: nothing is admitted or run once the journal holds the cancel.
//!
//! Plus what adam adds on top: only a once-only step is ever marked interrupted, only after its
//! attempt was admitted and never settled, and a run with no crash never sees one.

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::*;
use proptest::prelude::*;
use serde_json::json;
use tokio::sync::Notify;

const WORKFLOW: &str = "onceOnly";

fn config() -> EngineConfig {
    EngineConfig {
        deployment_id: "dpl_test".into(),
        lease_ms: 5_000,
        poll_interval: Duration::from_millis(10),
        park_after: Duration::ZERO,
        step_retry_delay: Duration::from_millis(1),
        ..Default::default()
    }
}

#[derive(Clone, Copy, Debug)]
struct Spec {
    once_only: bool,
    /// The body returns an ordinary (retryable) error on every attempt.
    fails: bool,
}

#[derive(Clone, Copy, Debug)]
enum Crash {
    /// The `after`-th journal append from now fails, before or after it lands.
    Commit { after: usize, mode: ChaosMode },
    /// The process dies while this step's body is in flight (after its effect went out).
    InFlight { step: usize },
}

/// What the world saw, shared with every step body.
#[derive(Default)]
struct World {
    sent: Vec<AtomicUsize>,
    violations: Mutex<Vec<String>>,
    hang_on: Mutex<Option<usize>>,
    hung: Notify,
}

impl World {
    fn new(steps: usize) -> Arc<Self> {
        Arc::new(Self {
            sent: (0..steps).map(|_| AtomicUsize::new(0)).collect(),
            ..Default::default()
        })
    }

    fn sent(&self) -> Vec<usize> {
        self.sent.iter().map(|n| n.load(Ordering::SeqCst)).collect()
    }

    fn violation(&self, message: String) {
        self.violations.lock().unwrap().push(message);
    }
}

fn step_name(index: usize) -> String {
    format!("s{index}")
}

fn registry(specs: Arc<Vec<Spec>>, world: Arc<World>) -> WorkflowRegistry {
    let registry = WorkflowRegistry::new();
    registry.register_fn(workflow_id("adam", WORKFLOW), move |ctx, _input| {
        let (specs, world) = (specs.clone(), world.clone());
        Box::pin(async move {
            for (index, spec) in specs.iter().copied().enumerate() {
                let world = world.clone();
                let body = move |step: StepCtx, _input: serde_json::Value| {
                    let world = world.clone();
                    async move { dispatch(step, index, spec, &world).await }
                };
                let pending = if spec.once_only {
                    ctx.step_once(&step_name(index), json!(index), body)
                } else {
                    ctx.step(&step_name(index), json!(index), body)
                };
                pending.await?;
            }
            Ok(json!("done"))
        })
    });
    registry
}

/// One attempt of a step body: check its admission, send its effect, maybe die or fail.
async fn dispatch(
    step: StepCtx,
    index: usize,
    spec: Spec,
    world: &World,
) -> Result<serde_json::Value, StepError> {
    match step
        .engine()
        .store()
        .get_step(&step.run_id, &step.step_id)
        .await
    {
        Ok(native) if native.status == StepStatus::Running && native.attempt == step.attempt => {}
        other => world.violation(format!(
            "I1_AdmitBeforeDispatch: s{index} attempt {} ran without its admission: {other:?}",
            step.attempt
        )),
    }
    world.sent[index].fetch_add(1, Ordering::SeqCst);
    let hang = {
        let mut hang_on = world.hang_on.lock().unwrap();
        (*hang_on == Some(index)).then(|| hang_on.take()).is_some()
    };
    if hang {
        world.hung.notify_one();
        futures::future::pending::<()>().await;
    }
    if spec.fails {
        return Err(StepError::failed(format!("s{index} refused")));
    }
    Ok(json!(index))
}

/// The journal's view of each step, by name: whether it was admitted, completed, or failed with
/// which code, and the slots of its events.
#[derive(Debug, Default, Clone)]
struct StepRecord {
    created: bool,
    started: usize,
    completed: Option<serde_json::Value>,
    failed: Option<Option<String>>,
}

fn step_records(events: &[Event]) -> BTreeMap<String, StepRecord> {
    let mut names = BTreeMap::new();
    let mut records: BTreeMap<String, StepRecord> = BTreeMap::new();
    for event in events {
        let Some(correlation) = event.correlation_id.clone() else {
            continue;
        };
        if let EventData::StepCreated { step_name, .. } = &event.data {
            names.insert(correlation.clone(), step_name.clone());
        }
        let Some(name) = names.get(&correlation).cloned() else {
            continue;
        };
        let record = records.entry(name).or_default();
        match &event.data {
            EventData::StepCreated { .. } => record.created = true,
            EventData::StepStarted { .. } => record.started += 1,
            EventData::StepCompleted { result, .. } => record.completed = Some(result.clone()),
            EventData::StepFailed { error, .. } => record.failed = Some(error.code.clone()),
            _ => {}
        }
    }
    records
}

fn is_interrupted(record: &StepRecord) -> bool {
    record.failed.as_ref().and_then(Option::as_deref) == Some(STEP_INTERRUPTED)
}

/// Drives a run to its end under the given crashes and checks the receipts invariants.
async fn check_case(
    store: Arc<dyn WorldStore>,
    specs: Vec<Spec>,
    crashes: Vec<Crash>,
    cancel_after: Option<usize>,
) -> Result<(), String> {
    let specs = Arc::new(specs);
    let world = World::new(specs.len());
    let chaos = Arc::new(ChaosStore::new(
        store.clone(),
        usize::MAX,
        ChaosMode::BeforeCommit,
    ));
    let engine = Engine::new(
        chaos.clone(),
        registry(specs.clone(), world.clone()),
        config(),
    );
    let run = engine
        .start(
            &workflow_id("adam", WORKFLOW),
            json!({}),
            StartOptions::default(),
        )
        .await
        .map_err(|error| format!("start: {error}"))?;
    let run_id = run.run_id().to_string();

    let mut journal: Vec<Event> = Vec::new();
    let mut cancelled_at: Option<Vec<usize>> = None;
    let mut check_growth = |events: Vec<Event>| -> Result<(), String> {
        // I7_ReceiptsNeverErased: the journal only grows, and a completed step stays completed.
        if events.len() < journal.len()
            || events
                .iter()
                .zip(&journal)
                .any(|(now, before)| now.event_id != before.event_id)
        {
            return Err("I7_ReceiptsNeverErased: the journal lost or rewrote events".into());
        }
        journal = events;
        Ok(())
    };

    for (process, crash) in crashes.iter().copied().enumerate() {
        match crash {
            Crash::Commit { after, mode } => {
                chaos.rearm(chaos.calls() + after, mode);
                let _ = tokio::time::timeout(Duration::from_secs(5), engine.drive(&run_id)).await;
                chaos.disarm();
            }
            Crash::InFlight { step } => {
                *world.hang_on.lock().unwrap() = Some(step);
                tokio::select! {
                    _ = tokio::time::timeout(Duration::from_secs(5), engine.drive(&run_id)) => {}
                    _ = world.hung.notified() => {}
                }
                *world.hang_on.lock().unwrap() = None;
            }
        }
        check_growth(
            load_all_events(store.as_ref(), &run_id)
                .await
                .map_err(|e| e.to_string())?,
        )?;
        if cancel_after == Some(process) {
            engine
                .cancel_run(&run_id, Some("test".into()))
                .await
                .map_err(|error| format!("cancel: {error}"))?;
            cancelled_at = Some(world.sent());
        }
    }

    let mut outcome = None;
    for _ in 0..50 {
        match engine.drive(&run_id).await {
            Ok(ExecutionOutcome::Terminal(status)) => {
                outcome = Some(status);
                break;
            }
            _ => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    let status = outcome.ok_or("the run never reached an end")?;
    let events = load_all_events(store.as_ref(), &run_id)
        .await
        .map_err(|e| e.to_string())?;
    check_growth(events.clone())?;

    let violations = world.violations.lock().unwrap().clone();
    if !violations.is_empty() {
        return Err(violations.join("; "));
    }
    let sent = world.sent();
    let records = step_records(&events);
    let record = |index: usize| records.get(&step_name(index)).cloned().unwrap_or_default();

    for (index, spec) in specs.iter().enumerate() {
        let this = record(index);
        if spec.once_only {
            if sent[index] > 1 {
                return Err(format!(
                    "I3_OneDispatchPerKey: s{index} ran {} times",
                    sent[index]
                ));
            }
            if this.completed.is_some() && sent[index] != 1 {
                return Err(format!(
                    "I7_CompletedDispatchedOnce: s{index} completed after {} runs",
                    sent[index]
                ));
            }
            if is_interrupted(&this) && (this.started == 0 || this.completed.is_some()) {
                return Err(format!(
                    "s{index} marked interrupted without an unsettled admission"
                ));
            }
            // A once-only body that never returned an error ends completed or interrupted.
            if !spec.fails && this.failed.is_some() && !is_interrupted(&this) {
                return Err(format!(
                    "s{index} was cut off but failed as {:?}, not as interrupted",
                    this.failed
                ));
            }
        } else if is_interrupted(&this) {
            return Err(format!("repeatable s{index} was marked interrupted"));
        }
        if this.completed.is_some() && this.failed.is_some() {
            return Err(format!("s{index} both completed and failed"));
        }
        // I3_CallRefused: the next step exists only once this one completed.
        if index + 1 < specs.len() && record(index + 1).created && this.completed.is_none() {
            return Err(format!(
                "I3_CallRefused: moved past s{index}, which did not complete"
            ));
        }
    }
    // I7_DoneSettledEveryCall
    if status == RunStatus::Completed
        && (0..specs.len()).any(|index| record(index).completed.is_none())
    {
        return Err("I7_DoneSettledEveryCall: a completed run left a step unsettled".into());
    }
    // I10_CancelledNeverResumes: nothing is admitted or sent once the journal holds the cancel.
    if let Some(sent_at_cancel) = cancelled_at {
        if sent != sent_at_cancel {
            return Err(format!(
                "I10_CancelledNeverResumes: bodies ran after the cancel ({sent_at_cancel:?} -> {sent:?})"
            ));
        }
        if let Some(cancel) = events
            .iter()
            .position(|e| matches!(e.data, EventData::RunCancelled { .. }))
            && events[cancel..]
                .iter()
                .any(|e| matches!(e.data, EventData::StepStarted { .. }))
        {
            return Err("I10_CancelledNeverResumes: a step was admitted after the cancel".into());
        }
    }
    // With nothing cut off, nothing is interrupted and a run of good steps completes.
    if crashes.is_empty() {
        if (0..specs.len()).any(|index| is_interrupted(&record(index))) {
            return Err("a run with no crash marked a step interrupted".into());
        }
        if cancel_after.is_none()
            && specs.iter().all(|spec| !spec.fails)
            && status != RunStatus::Completed
        {
            return Err(format!("a clean run ended {status:?}"));
        }
    }
    Ok(())
}

fn spec() -> impl Strategy<Value = Spec> {
    (any::<bool>(), prop::bool::weighted(0.15))
        .prop_map(|(once_only, fails)| Spec { once_only, fails })
}

fn crash(steps: usize) -> impl Strategy<Value = Crash> {
    prop_oneof![
        (
            1usize..=16,
            prop_oneof![Just(ChaosMode::BeforeCommit), Just(ChaosMode::AfterCommit)]
        )
            .prop_map(|(after, mode)| Crash::Commit { after, mode }),
        (0..steps).prop_map(|step| Crash::InFlight { step }),
    ]
}

fn case() -> impl Strategy<Value = (Vec<Spec>, Vec<Crash>, Option<usize>)> {
    prop::collection::vec(spec(), 1..=4).prop_flat_map(|specs| {
        let steps = specs.len();
        (
            Just(specs),
            prop::collection::vec(crash(steps), 0..=3),
            prop::option::weighted(0.2, 0usize..3),
        )
    })
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 96, ..ProptestConfig::default() })]

    #[test]
    fn once_only_steps_keep_the_receipts_invariants((specs, crashes, cancel_after) in case()) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(check_case(
            Arc::new(MemoryStore::new()),
            specs.clone(),
            crashes.clone(),
            cancel_after,
        ));
        prop_assert!(result.is_ok(), "{specs:?} {crashes:?} cancel={cancel_after:?}: {}", result.unwrap_err());
    }
}

/// The same oracle over the durable store, at fixed cases: each commit of a two-step once-only
/// run failing in turn, before and after it lands, and each body dying in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_keeps_the_receipts_invariants_at_every_commit() {
    let specs = vec![
        Spec {
            once_only: true,
            fails: false,
        },
        Spec {
            once_only: false,
            fails: false,
        },
        Spec {
            once_only: true,
            fails: false,
        },
    ];
    let mut cases: Vec<Vec<Crash>> = (0..specs.len())
        .map(|step| vec![Crash::InFlight { step }])
        .collect();
    for after in 1..=14 {
        for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
            cases.push(vec![Crash::Commit { after, mode }]);
        }
    }
    for crashes in cases {
        let tempdir = tempfile::tempdir().unwrap();
        let store: Arc<dyn WorldStore> = Arc::new(
            SqliteStore::open(tempdir.path().join("world.db"))
                .await
                .unwrap(),
        );
        if let Err(error) = check_case(store, specs.clone(), crashes.clone(), None).await {
            panic!("{crashes:?}: {error}");
        }
    }
}

struct Outcome {
    status: RunStatus,
    output: Option<serde_json::Value>,
    sent: usize,
}

/// One step, optionally once-only, whose body fails or dies in flight on its first dispatch;
/// the workflow returns how the step ended, including an interrupted one.
async fn single_step(
    store: Arc<dyn WorldStore>,
    once_only: bool,
    fails: bool,
    die: bool,
) -> Outcome {
    let sent = Arc::new(AtomicUsize::new(0));
    let hung = Arc::new(Notify::new());
    let registry = WorkflowRegistry::new();
    {
        let (sent, hung) = (sent.clone(), hung.clone());
        registry.register_fn(workflow_id("adam", "single"), move |ctx, _input| {
            let (sent, hung) = (sent.clone(), hung.clone());
            Box::pin(async move {
                let body = move |_step: StepCtx, _input: serde_json::Value| {
                    let (sent, hung) = (sent.clone(), hung.clone());
                    async move {
                        let attempt = sent.fetch_add(1, Ordering::SeqCst) + 1;
                        if die && attempt == 1 {
                            hung.notify_one();
                            futures::future::pending::<()>().await;
                        }
                        if fails {
                            return Err(StepError::failed("the destination refused"));
                        }
                        Ok(json!("posted"))
                    }
                };
                let options = if once_only {
                    StepOptions::once_only()
                } else {
                    StepOptions::default()
                };
                match ctx.step_with("postComment", json!({}), options, body).await {
                    Ok(value) => Ok(json!({ "ok": value })),
                    Err(error) => Ok(json!({
                        "interrupted": error.is_interrupted(),
                        "code": error.to_structured().code,
                        "message": error.to_string(),
                    })),
                }
            })
        });
    }
    let engine = Engine::new(store, registry, config());
    let run = engine
        .start(
            &workflow_id("adam", "single"),
            json!({}),
            StartOptions::default(),
        )
        .await
        .unwrap();
    if die {
        tokio::select! {
            _ = engine.drive(run.run_id()) => panic!("the body should have died in flight"),
            _ = hung.notified() => {}
        }
    }
    let status = match engine.drive(run.run_id()).await.unwrap() {
        ExecutionOutcome::Terminal(status) => status,
        other => panic!("{other:?}"),
    };
    let output = engine.get_run(run.run_id()).get().await.unwrap().output;
    Outcome {
        status,
        output,
        sent: sent.load(Ordering::SeqCst),
    }
}

async fn stores() -> Vec<(Arc<dyn WorldStore>, Option<tempfile::TempDir>)> {
    let tempdir = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open(tempdir.path().join("world.db"))
        .await
        .unwrap();
    vec![
        (Arc::new(MemoryStore::new()), None),
        (Arc::new(sqlite), Some(tempdir)),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_once_only_step_cut_off_in_flight_is_marked_interrupted_not_rerun() {
    for (store, _dir) in stores().await {
        let outcome = single_step(store, true, false, true).await;
        assert_eq!(outcome.status, RunStatus::Completed);
        assert_eq!(
            outcome.sent, 1,
            "the comment went out once and was not sent again"
        );
        let output = outcome.output.unwrap();
        assert_eq!(output["interrupted"], json!(true));
        assert_eq!(output["code"], json!(STEP_INTERRUPTED));
        assert_eq!(
            output["message"],
            json!(
                "Step \"postComment\" was cut off before it finished, so it may or may not have \
                 happened. It was not run again: check before trying it again."
            )
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeatable_step_cut_off_in_flight_runs_again() {
    for (store, _dir) in stores().await {
        let outcome = single_step(store, false, false, true).await;
        assert_eq!(outcome.status, RunStatus::Completed);
        assert_eq!(outcome.sent, 2);
        assert_eq!(outcome.output.unwrap(), json!({ "ok": "posted" }));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_once_only_step_that_fails_is_not_retried_and_not_interrupted() {
    for (store, _dir) in stores().await {
        let once = single_step(store.clone(), true, true, false).await;
        assert_eq!(once.sent, 1, "one attempt only");
        let output = once.output.unwrap();
        assert_eq!(output["interrupted"], json!(false));
        assert_eq!(output["code"], json!("STEP_RETRIES_EXHAUSTED"));

        let repeatable = single_step(store, false, true, false).await;
        assert_eq!(repeatable.sent, 1 + DEFAULT_STEP_MAX_RETRIES as usize);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_once_only_step_that_completes_runs_once() {
    for (store, _dir) in stores().await {
        let outcome = single_step(store, true, false, false).await;
        assert_eq!(outcome.sent, 1);
        assert_eq!(outcome.output.unwrap(), json!({ "ok": "posted" }));
    }
}
