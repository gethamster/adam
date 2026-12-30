//! A step saves with the state it has just loaded. Whatever arrives between that load and the
//! save is seen: the step loads again, the turn goes on, and nothing is saved from an old state.
#![allow(clippy::disallowed_methods)]

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "support/stopped_session.rs"]
#[allow(dead_code)]
mod stopped_session;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};

use adam_session::session::save_for_test;
use adam_workflow::store::{ExecutionOwner, RunLease, StepAttempt};
use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::{SharedStore, SqliteStore, StepCtx, WorldStore};
use drive_limit::DRIVE_LIMIT;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use stopped_session::{Host, SERIAL, Seen, install};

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

fn each_tool_ran_once(seen: &Seen) {
    let tools = seen.tools.lock().unwrap();
    assert_eq!(tools.iter().collect::<BTreeSet<_>>().len(), tools.len());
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_between_a_load_and_its_save_makes_the_step_load_again() {
    let _serial = SERIAL.lock().await;
    let seen = install().await;
    let directory = tempfile::tempdir().unwrap();
    let (host, store) = open(&directory.path().join("message.sqlite")).await;
    let id = host.start().await;

    let mut arrivals = 0;
    // Three checks belong to each such save, so the step visits all of them.
    for at in (0..).step_by(7) {
        let meanwhile = format!("Sent meanwhile, number {at}.");
        let arrived = Arc::new(AtomicBool::new(false));
        store.arm_after_owner_check(at, {
            let (host, id) = (host.clone(), id.clone());
            let (meanwhile, arrived) = (meanwhile.clone(), arrived.clone());
            move || {
                Box::pin(async move {
                    host.deliver(&id, &meanwhile).await;
                    arrived.store(true, Ordering::SeqCst);
                })
            }
        });
        host.deliver(&id, "Please go on.").await;
        host.finish(&id).await;
        if !arrived.load(Ordering::SeqCst) {
            break;
        }
        arrivals += 1;
        each_tool_ran_once(&seen);
        let requests = seen.requests.lock().unwrap();
        let last = requests.last().unwrap().to_string();
        assert!(last.contains(&meanwhile), "check {at}: it is answered");
    }
    assert!(arrivals > 3, "a turn has several such moments: {arrivals}");
    // Such a step noticed the message itself. Nothing was left for the save to refuse.
    let refused = store.refused_publications();
    assert!(
        !refused.iter().any(|binding| had_its_state(binding)),
        "a step saved from an old state"
    );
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

/// Lets another step save at every `stride`-th such moment of a turn, one turn each. Returns the
/// host's store when a turn had no more of them.
async fn another_step_saves_at(arm: Arm, stride: usize) -> Arc<ChaosStore> {
    let _serial = SERIAL.lock().await;
    let seen = install().await;
    let directory = tempfile::tempdir().unwrap();
    let (host, store) = open(&directory.path().join("another.sqlite")).await;
    let id = host.start().await;

    let mut turns = 1;
    for at in (0..).step_by(stride) {
        let before = receipts(&host.database, &id).await;
        let position = Arc::new(AtomicI64::new(-1));
        arm(&store, at, {
            let (host, id, position) = (host.clone(), id.clone(), position.clone());
            Box::new(move || {
                Box::pin(async move {
                    another_step_saves(&host, &id, at).await;
                    let saved = receipts(&host.database, &id).await;
                    position.store(saved, Ordering::SeqCst);
                })
            })
        });
        host.deliver(&id, "Please go on.").await;
        host.finish(&id).await;
        turns += 1;
        // Every model call and every tool call ran once: no turn ended and none began again.
        seen.turns_ran_once(turns);
        let position = position.load(Ordering::SeqCst);
        if position < 0 {
            break;
        }
        assert!(position > before, "moment {at}: the other step saved");
        assert!(
            receipts(&host.database, &id).await > position,
            "moment {at}: the turn saved after it"
        );
    }
    assert!(turns > 4, "a turn has several such moments: {turns}");
    store
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_by_another_step_between_a_load_and_its_save_makes_the_step_load_again() {
    let store = another_step_saves_at(
        |store, skip, action| store.arm_after_owner_check(skip, action),
        11,
    )
    .await;
    let refused = store.refused_publications();
    assert!(!refused.iter().any(|binding| had_its_state(binding)));
}

/// The other step saves after the last look at the position, so only the save itself notices.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_save_refused_because_another_step_saved_is_repeated() {
    let store = another_step_saves_at(
        |store, skip, action| store.arm_before_publication(skip, action),
        5,
    )
    .await;
    let refused = store.refused_publications();
    assert!(refused.iter().any(|binding| had_its_state(binding)));
}

/// Another worker takes the session between a load and its save. The old owner saves nothing
/// more, although the position in the session is still the one it knows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owner_that_lost_the_session_between_a_load_and_its_save_saves_nothing() {
    let _serial = SERIAL.lock().await;
    let mut takeovers = 0;
    for at in (0..).step_by(13) {
        let _seen = install().await;
        let directory = tempfile::tempdir().unwrap();
        let (host, store) = open(&directory.path().join("owner.sqlite")).await;
        let id = host.start().await;
        let taken = Arc::new(OnceLock::new());
        store.arm_after_owner_check(at, {
            let (host, id, taken) = (host.clone(), id.clone(), taken.clone());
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
        host.deliver(&id, "Please go on.").await;
        let _ = host
            .drive(&id, DRIVE_LIMIT)
            .await
            .expect("the old owner stops");
        let Some(taken) = taken.get() else {
            break;
        };
        takeovers += 1;
        let database = &host.database;
        let after = (receipts(database, &id).await, events(database, &id).await);
        assert_eq!(after, *taken, "check {at}: the old owner saved something");
    }
    assert!(takeovers > 3, "a turn has several such moments");
}
