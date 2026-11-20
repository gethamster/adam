//! Compiled authored hooks through native SessionRuntime, workflow Engine and file-backed SQLite.
//! One installation owns the complete matrix; the only provider and remote peer are local fixtures.
#![allow(clippy::disallowed_methods)]

#[path = "cancellable_relay_hooks/authored.rs"]
mod authored;
#[path = "cancellable_relay_hooks/journeys.rs"]
mod journeys;
#[path = "cancellable_relay_hooks/peer.rs"]
mod peer;
#[path = "cancellable_relay_hooks/runtime.rs"]
mod runtime;

use futures::FutureExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Log = Arc<Mutex<Vec<Value>>>;

struct Observations {
    cancel_answers: Mutex<BTreeSet<String>>,
    cancel_reports: Mutex<BTreeSet<String>>,
    hooks: Log,
    models: Log,
    resumed: AtomicUsize,
    report_final: AtomicUsize,
    report_release: tokio::sync::Semaphore,
    report_finish: tokio::sync::Semaphore,
    background_release: tokio::sync::Semaphore,
    background_finish: tokio::sync::Semaphore,
}

impl Default for Observations {
    fn default() -> Self {
        Self {
            cancel_answers: Mutex::default(),
            cancel_reports: Mutex::default(),
            hooks: Arc::default(),
            models: Arc::default(),
            resumed: AtomicUsize::new(0),
            report_final: AtomicUsize::new(0),
            report_release: tokio::sync::Semaphore::new(0),
            report_finish: tokio::sync::Semaphore::new(0),
            background_release: tokio::sync::Semaphore::new(0),
            background_finish: tokio::sync::Semaphore::new(0),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authored_cancellation_precedes_native_answer_transport_and_waiting_report_result() {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("session.sqlite"))
            .await
            .unwrap(),
    );
    let observed = Arc::new(Observations::default());
    let peer = peer::Peer::start().await;
    let app = authored::app(&peer.origin, observed.clone()).with_store({
        let sqlite = sqlite.clone();
        move |_| sqlite
    });
    let owner = runtime::Owner::start(app).await;
    let fixture = runtime::Fixture::new(&owner);
    let outcome = std::panic::AssertUnwindSafe(async {
        journeys::ended_conversation_typed_control(&fixture, &observed).await;
        journeys::ended_conversation_plain_control(&fixture, &observed).await;
        journeys::direct_and_local(&fixture, &observed).await;
        journeys::remote(&fixture, &peer, &observed).await;
        journeys::reports(&fixture, &observed).await;
    })
    .catch_unwind()
    .await;
    if outcome.is_err() {
        let runs = fixture
            .engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap()
            .data;
        for run in runs {
            let steps = fixture
                .engine
                .store()
                .list_steps(&run.run_id)
                .await
                .unwrap();
            eprintln!(
                "PRE_CLOSE_RUN {}",
                json!({"id":run.run_id,"workflow":run.workflow_name,"status":format!("{:?}",run.status),
                "steps":steps.iter().map(|s|json!({"name":s.step_name,"status":format!("{:?}",s.status),"attempt":s.attempt,
                    "outputKind":s.output.as_ref().and_then(|o|o.get("ok")).and_then(|o|o.get("kind"))})).collect::<Vec<_>>() })
            );
        }
        eprintln!("PRE_CLOSE_HOOKS {}", json!(observed.hooks.lock().unwrap_or_else(|error|error.into_inner()).iter().map(|h|json!({
            "session":h["session"],"turn":h["turn"],"subscriber":h["subscriber"],"accepted":h["accepted"],
            "type":h["event"]["type"],"eventTurn":h["event"]["data"]["turnId"],"deliveryIds":h["event"]["meta"]["deliveryIds"]
        })).collect::<Vec<_>>()));
        eprintln!("PRE_CLOSE_MODELS {}", json!(observed.models.lock().unwrap_or_else(|error|error.into_inner()).iter().map(|model|json!({"session":model["session"],"turn":model["turn"],"lastLabel":model["last"],"resultIdentities":model["results"].as_array().map(|results|results.iter().map(|result|json!({"id":result["id"],"name":result["name"],"isError":result["isError"]})).collect::<Vec<_>>())})).collect::<Vec<_>>()));
        eprintln!(
            "PRE_CLOSE_COUNTERS {}",
            json!({"resumed":observed.resumed.load(Ordering::SeqCst),"reportFinal":observed.report_final.load(Ordering::SeqCst),"modelCalls":observed.models.lock().unwrap_or_else(|error|error.into_inner()).len()})
        );
    }
    drop(fixture);
    owner.shutdown().await;
    sqlite.pool().close().await;
    if let Err(error) = outcome {
        let retained = directory.keep();
        eprintln!("QUIESCENT_FAILED_SQLITE {}", retained.display());
        std::panic::resume_unwind(error);
    }
}
