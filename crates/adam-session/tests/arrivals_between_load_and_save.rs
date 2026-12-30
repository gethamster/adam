//! A step saves with the state it has just loaded. Whatever arrives between that load and the
//! save is seen: the step loads again, the turn goes on, and nothing is saved from an old state.
//!
//! Every such moment gets a turn of its own. The moments of a test are shared out among a few
//! sessions that run side by side, and the tests do too.
#![allow(clippy::disallowed_methods)]

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "support/stopped_session.rs"]
#[allow(dead_code)]
mod stopped_session;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use adam_session::session::save_for_test;
use adam_workflow::store::{ExecutionOwner, RunLease, StepAttempt};
use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::{SharedStore, SqliteStore, StepCtx, WorldStore};
use drive_limit::DRIVE_LIMIT;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use stopped_session::{Host, Seen, TOOL_CALLS, install};
use tokio::sync::OnceCell;
use tokio::task::JoinSet;

/// How many sessions of one test run side by side.
const LANES: usize = 4;

/// The model and the compiled agent are process-wide: all tests share them.
static AGENT: OnceCell<Arc<Seen>> = OnceCell::const_new();

/// One of the sessions, or rows of sessions, that share the moments of a test.
struct Lane {
    name: String,
    next: Arc<AtomicUsize>,
    stride: usize,
}

impl Lane {
    /// The next moment that no lane has visited. A lane ends at the first one a turn does not
    /// have; every earlier moment was then taken by some lane.
    fn next(&self) -> usize {
        self.next.fetch_add(self.stride, Ordering::SeqCst)
    }
}

/// Visits every `stride`-th moment, and returns what each lane found.
async fn side_by_side<T: Send + 'static>(
    test: &str,
    stride: usize,
    visit: impl Fn(Lane) -> BoxFuture<'static, T>,
) -> Vec<T> {
    let next = Arc::new(AtomicUsize::new(0));
    let mut lanes = JoinSet::new();
    for lane in 0..LANES {
        lanes.spawn(visit(Lane {
            name: format!("{test}-{lane}"),
            next: next.clone(),
            stride,
        }));
    }
    lanes.join_all().await
}

/// One named session after a short first turn, with what its model and its tool see.
struct Session {
    host: Arc<Host>,
    store: Arc<ChaosStore>,
    id: String,
    seen: Arc<Seen>,
    _directory: tempfile::TempDir,
}

impl Session {
    async fn start(name: &str) -> Self {
        let seen = AGENT.get_or_init(install).await.session(name);
        let directory = tempfile::tempdir().unwrap();
        let (host, store) = open(&directory.path().join("session.sqlite")).await;
        let id = host.start_with(&Seen::first_message(name)).await;
        assert_eq!(seen.requests.lock().unwrap().len(), 1, "{name}");
        Self {
            host,
            store,
            id,
            seen,
            _directory: directory,
        }
    }

    /// Asks for a turn of [`TOOL_CALLS`] file reads, one model step each, and an answer.
    async fn go_on(&self) {
        self.seen.ask_for_reads(TOOL_CALLS);
        self.host.deliver(&self.id, "Please go on.").await;
    }

    /// Every file read of `turns` such turns ran exactly once, and none is missing. The model
    /// asks again for a read that did not run, so the number alone would hide a lost one: only a
    /// message may replace an answer, and then the conversation does not have its read either.
    /// Returns how many answers one of these `messages` replaced.
    fn each_tool_ran_once(&self, turns: usize, messages: &[String]) -> usize {
        let tools = self.seen.tools.lock().unwrap();
        assert_eq!(tools.len(), turns * TOOL_CALLS);
        let ran = tools.iter().collect::<BTreeSet<_>>();
        assert_eq!(ran.len(), tools.len());

        let requests = self.seen.requests.lock().unwrap();
        let requests: Vec<String> = requests.iter().map(Value::to_string).collect();
        let conversation = requests.last().unwrap();
        let mut replaced = 0;
        for (call, path) in self.seen.asked.lock().unwrap().iter() {
            let ran = ran.contains(path);
            assert_eq!(conversation.contains(path), ran, "{path} ran: {ran}");
            if !ran {
                let next = &requests[call + 1];
                let is_new =
                    |message: &String| next.contains(message) && !requests[*call].contains(message);
                assert!(messages.iter().any(is_new), "{path} was lost");
                replaced += 1;
            }
        }
        replaced
    }
}

/// A host whose store lets something else happen at an exact point of a save.
async fn open(path: &Path) -> (Arc<Host>, Arc<ChaosStore>) {
    let observed = Arc::new(OnceLock::new());
    let host = Host::open_through(path, {
        let observed = observed.clone();
        move |database| {
            let store = ChaosStore::new(database, usize::MAX, ChaosMode::BeforeCommit);
            let store = Arc::new(store.with_session_cursor());
            observed.set(store.clone()).ok();
            store as SharedStore
        }
    })
    .await;
    (Arc::new(host), observed.get().unwrap().clone())
}

async fn receipts(store: &SqliteStore, id: &str) -> i64 {
    store.session_projection_tail(id).await.unwrap().unwrap()
}

async fn events(store: &SqliteStore, id: &str) -> usize {
    store.list_events(id, 0, 100_000).await.unwrap().len()
}

/// Whether a refused publication was one whose step had just loaded the state to decide it.
fn had_its_state(binding: &[u8]) -> bool {
    let binding: Value = serde_json::from_slice(binding).unwrap();
    let detail = &binding["detail"];
    match detail["kind"].as_str().unwrap() {
        "normalized" => !detail["calls"].is_null(),
        kind => [
            "call-acknowledged",
            "call-suppressed",
            "model-started",
            "model-terminals",
            "native-call",
        ]
        .contains(&kind),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_between_a_load_and_its_save_makes_the_step_load_again() {
    // Three checks belong to each such save, so the step visits all of them.
    let lanes = side_by_side("message", 7, |lane| Box::pin(messages_arrive(lane))).await;
    let arrivals: usize = lanes.iter().map(|(arrivals, _)| arrivals).sum();
    assert!(arrivals > 3, "a turn has several such moments: {arrivals}");
    // Such a step noticed the message itself. Nothing was left for the save to refuse.
    assert!(
        !lanes.iter().any(|(_, refused)| *refused),
        "a step saved from an old state"
    );
}

/// Returns how many messages arrived, and whether a save with its state was refused.
async fn messages_arrive(lane: Lane) -> (usize, bool) {
    let session = Session::start(&lane.name).await;
    let mut messages = Vec::new();
    let mut replaced = 0;
    loop {
        let at = lane.next();
        let meanwhile = format!("Sent meanwhile, number {at}.");
        let arrived = Arc::new(AtomicBool::new(false));
        session.store.arm_after_owner_check(at, {
            let (host, id) = (session.host.clone(), session.id.clone());
            let (meanwhile, arrived) = (meanwhile.clone(), arrived.clone());
            move || {
                Box::pin(async move {
                    host.deliver(&id, &meanwhile).await;
                    arrived.store(true, Ordering::SeqCst);
                })
            }
        });
        session.go_on().await;
        session.host.finish(&session.id).await;
        if !arrived.load(Ordering::SeqCst) {
            break;
        }
        messages.push(meanwhile.clone());
        let so_far = session.each_tool_ran_once(messages.len(), &messages);
        assert!(so_far <= replaced + 1, "one message replaces one answer");
        println!(
            "moment {at}: both reads ran, answers replaced by the message: {}",
            so_far - replaced
        );
        replaced = so_far;
        let requests = session.seen.requests.lock().unwrap();
        let last = requests.last().unwrap().to_string();
        assert!(last.contains(&meanwhile), "check {at}: it is answered");
    }
    let refused = session.store.refused_publications();
    (
        messages.len(),
        refused.iter().any(|binding| had_its_state(binding)),
    )
}

/// Saves one record as another step of the running session would, with the same owner.
async fn another_step_saves(host: &Host, id: &str, number: usize) {
    let step_id = format!("another_step_{number}");
    let database = &host.database;
    let copied = sqlx::query(
        "INSERT INTO steps(run_id,step_id,data,encoding) SELECT run_id,?2,json_set(data,'$.stepId',?2,'$.stepName','anotherStep','$.input',json('{}')),encoding FROM steps WHERE run_id=?1 AND json_extract(data,'$.status')='running' LIMIT 1",
    )
    .bind(id)
    .bind(&step_id)
    .execute(database.pool())
    .await
    .unwrap();
    assert_eq!(copied.rows_affected(), 1, "a step of the session is saving");
    let (worker_id, generation): (String, String) =
        sqlx::query_as("SELECT lease_worker, lease_generation FROM runs WHERE run_id=?")
            .bind(id)
            .fetch_one(database.pool())
            .await
            .unwrap();
    let native = database.get_step(id, &step_id).await.unwrap();
    let step = StepCtx {
        run_id: id.into(),
        step_id: step_id.clone(),
        step_name: native.step_name.clone(),
        attempt: native.attempt,
        workflow_name: "another".into(),
        engine: host.engine.clone(),
        owner: Some(ExecutionOwner {
            lease: RunLease {
                run_id: id.into(),
                worker_id,
                generation,
                expires_at: chrono::Utc::now() + chrono::Duration::minutes(1),
            },
            step: Some(StepAttempt {
                step_id: step_id.clone(),
                attempt: native.attempt,
            }),
        }),
    };
    assert!(save_for_test(&step, &json!({})).await.unwrap());
    // The workflow never asked for this step, so it must not find it when it goes on.
    sqlx::query("DELETE FROM steps WHERE run_id=? AND step_id=?")
        .bind(id)
        .bind(&step_id)
        .execute(database.pool())
        .await
        .unwrap();
}

type Arm = fn(&ChaosStore, usize, Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>);

/// Lets another step save at every `stride`-th such moment of a turn, one turn each. Returns
/// whether a save that had just loaded its state was refused.
async fn another_step_saves_at(test: &str, arm: Arm, stride: usize) -> bool {
    let lanes = side_by_side(test, stride, |lane| {
        Box::pin(another_step_saves_in(lane, arm))
    })
    .await;
    let turns: usize = lanes.iter().map(|(turns, _)| turns).sum();
    assert!(turns > 3, "a turn has several such moments: {turns}");
    lanes.iter().any(|(_, refused)| *refused)
}

/// Returns in how many turns the other step saved, and whether a save with its state was refused.
async fn another_step_saves_in(lane: Lane, arm: Arm) -> (usize, bool) {
    let session = Session::start(&lane.name).await;
    let (host, id) = (&session.host, &session.id);
    let mut turns = 0;
    loop {
        let at = lane.next();
        let before = receipts(&host.database, id).await;
        let position = Arc::new(AtomicI64::new(-1));
        arm(&session.store, at, {
            let (host, id, position) = (host.clone(), id.clone(), position.clone());
            Box::new(move || {
                Box::pin(async move {
                    another_step_saves(&host, &id, at).await;
                    let saved = receipts(&host.database, &id).await;
                    position.store(saved, Ordering::SeqCst);
                })
            })
        });
        session.go_on().await;
        host.finish(id).await;
        // Every model call and every tool call ran once: no turn ended and none began again.
        session.each_tool_ran_once(turns + 1, &[]);
        let requests = session.seen.requests.lock().unwrap().len();
        assert_eq!(requests, 1 + (turns + 1) * (TOOL_CALLS + 1), "moment {at}");
        let position = position.load(Ordering::SeqCst);
        if position < 0 {
            break;
        }
        turns += 1;
        assert!(position > before, "moment {at}: the other step saved");
        assert!(
            receipts(&host.database, id).await > position,
            "moment {at}: the turn saved after it"
        );
    }
    let refused = session.store.refused_publications();
    (turns, refused.iter().any(|binding| had_its_state(binding)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_save_by_another_step_between_a_load_and_its_save_makes_the_step_load_again() {
    let refused = another_step_saves_at(
        "noticed",
        |store, skip, action| store.arm_after_owner_check(skip, action),
        11,
    )
    .await;
    assert!(!refused, "a step saved from an old state");
}

/// The other step saves after the last look at the position, so only the save itself notices.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_save_refused_because_another_step_saved_is_repeated() {
    let refused = another_step_saves_at(
        "refused",
        |store, skip, action| store.arm_before_publication(skip, action),
        5,
    )
    .await;
    assert!(refused, "a save with its state was refused and repeated");
}

/// Another worker takes the session between a load and its save. The old owner saves nothing
/// more, although the position in the session is still the one it knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_that_lost_the_session_between_a_load_and_its_save_saves_nothing() {
    let lanes = side_by_side("owner", 13, |lane| Box::pin(owners_lose_it(lane))).await;
    let takeovers: usize = lanes.iter().sum();
    assert!(takeovers > 3, "a turn has several such moments");
}

/// Uses a new session for each moment. Returns how many of them another worker took.
async fn owners_lose_it(lane: Lane) -> usize {
    let mut takeovers = 0;
    loop {
        let at = lane.next();
        let session = Session::start(&format!("{}-{at}", lane.name)).await;
        let taken = Arc::new(OnceLock::new());
        session.store.arm_after_owner_check(at, {
            let (host, id, taken) = (session.host.clone(), session.id.clone(), taken.clone());
            move || {
                Box::pin(async move {
                    let database = &host.database;
                    sqlx::query(
                        "UPDATE runs SET lease_expires_at='1970-01-01T00:00:00.000Z' WHERE run_id=?",
                    )
                    .bind(&id)
                    .execute(database.pool())
                    .await
                    .unwrap();
                    let now = chrono::Utc::now();
                    let lease = database.claim_run(&id, "another-worker", now, 600_000);
                    assert!(lease.await.unwrap().is_some());
                    let saved = (receipts(database, &id).await, events(database, &id).await);
                    taken.set(saved).ok();
                })
            }
        });
        session.go_on().await;
        let _ = session
            .host
            .drive(&session.id, DRIVE_LIMIT)
            .await
            .expect("the old owner stops");
        let Some(taken) = taken.get() else {
            return takeovers;
        };
        takeovers += 1;
        let (database, id) = (&session.host.database, &session.id);
        let after = (receipts(database, id).await, events(database, id).await);
        assert_eq!(after, *taken, "check {at}: the old owner saved something");
    }
}
