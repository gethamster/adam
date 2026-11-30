//! Runs of a deployment no live worker claims are ended visibly after the grace period instead
//! of waiting forever; runs a live worker claims, and recently active runs, are kept.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::time::Duration;

use adam_workflow::model::{CreateEvent, CreateEventParams, EventData, RunStatus};
use adam_workflow::{
    DEPLOYMENT_RETIRED, Engine, EngineConfig, SqliteStore, WorkflowRegistry, WorldStore,
};
use chrono::Utc;
use serde_json::json;

const GRACE: Duration = Duration::from_millis(300);

async fn store() -> (tempfile::TempDir, Arc<SqliteStore>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open(dir.path().join("world.sqlite"))
            .await
            .unwrap(),
    );
    (dir, store)
}

fn engine(store: Arc<SqliteStore>, retire_after: Option<Duration>) -> Arc<Engine> {
    Engine::new(
        store,
        WorkflowRegistry::new(),
        EngineConfig {
            retire_unclaimed_after: retire_after,
            ..EngineConfig::for_deployment("build:new")
        },
    )
}

/// A started run waiting on `deployment`, as a parked session is.
async fn waiting_run(store: &SqliteStore, deployment: &str) -> String {
    let created = store
        .create_event(
            None,
            CreateEvent::new(
                None,
                EventData::RunCreated {
                    deployment_id: deployment.into(),
                    workflow_name: "session".into(),
                    input: json!({}),
                    attributes: None,
                    allow_reserved_attributes: false,
                    execution_context: None,
                },
            ),
            CreateEventParams::default(),
        )
        .await
        .unwrap();
    let run_id = created.run.run_id;
    store
        .create_event(
            Some(&run_id),
            CreateEvent::new(None, EventData::RunStarted {}),
            CreateEventParams::default(),
        )
        .await
        .unwrap();
    run_id
}

async fn claims(store: &SqliteStore, worker: &str, deployments: Option<&[&str]>) {
    let deployments: Option<Vec<String>> =
        deployments.map(|ids| ids.iter().map(|id| id.to_string()).collect());
    store
        .record_worker_claims(worker, deployments.as_deref(), Utc::now())
        .await
        .unwrap();
}

async fn status(store: &SqliteStore, run_id: &str) -> (RunStatus, Option<String>) {
    let run = store.get_run(run_id).await.unwrap();
    (run.status, run.cancel_reason)
}

#[tokio::test]
async fn only_idle_runs_of_deployments_no_live_worker_claims_are_retired() {
    let (_dir, store) = store().await;
    let engine = engine(store.clone(), Some(GRACE));
    let stranded = waiting_run(&store, "build:old").await;
    let blue_green = waiting_run(&store, "build:still-running").await;
    let own = waiting_run(&store, "build:new").await;
    // The old deployment's worker was last seen long ago.
    store
        .record_worker_claims(
            "worker-old",
            Some(&["build:old".to_string()]),
            Utc::now() - chrono::Duration::hours(1),
        )
        .await
        .unwrap();
    tokio::time::sleep(GRACE + Duration::from_millis(100)).await;

    // No live worker anywhere: a process without workers must never retire anything.
    assert_eq!(engine.retire_unclaimed_once(10).await.unwrap(), 0);

    claims(&store, "worker-new", Some(&["build:new"])).await;
    claims(&store, "worker-blue", Some(&["build:still-running"])).await;
    let recent = waiting_run(&store, "build:old").await;
    assert_eq!(engine.retire_unclaimed_once(10).await.unwrap(), 1);

    assert_eq!(
        status(&store, &stranded).await,
        (RunStatus::Cancelled, Some(DEPLOYMENT_RETIRED.to_string()))
    );
    for kept in [&blue_green, &own, &recent] {
        assert!(
            !status(&store, kept).await.0.is_terminal(),
            "{kept} was retired"
        );
    }
    // The ended run's history stays readable for its clients.
    assert!(store.list_events(&stranded, 0, 100).await.unwrap().len() >= 3);

    // Once it has been idle for the grace period, the recent run goes too.
    tokio::time::sleep(GRACE + Duration::from_millis(100)).await;
    claims(&store, "worker-new", Some(&["build:new"])).await;
    claims(&store, "worker-blue", Some(&["build:still-running"])).await;
    assert_eq!(engine.retire_unclaimed_once(10).await.unwrap(), 1);
    assert_eq!(status(&store, &recent).await.0, RunStatus::Cancelled);
    assert!(!status(&store, &blue_green).await.0.is_terminal());
}

#[tokio::test]
async fn a_live_worker_that_claims_every_deployment_keeps_every_run() {
    let (_dir, store) = store().await;
    let engine = engine(store.clone(), Some(GRACE));
    let run = waiting_run(&store, "build:old").await;
    tokio::time::sleep(GRACE + Duration::from_millis(100)).await;
    claims(&store, "worker-dev", None).await;
    assert_eq!(engine.retire_unclaimed_once(10).await.unwrap(), 0);
    assert!(!status(&store, &run).await.0.is_terminal());
}

#[tokio::test]
async fn retirement_is_off_without_a_grace_period() {
    let (_dir, store) = store().await;
    let engine = engine(store.clone(), None);
    let run = waiting_run(&store, "build:old").await;
    claims(&store, "worker-new", Some(&["build:new"])).await;
    assert_eq!(engine.retire_unclaimed_once(10).await.unwrap(), 0);
    assert!(!status(&store, &run).await.0.is_terminal());
}

#[tokio::test]
async fn a_worker_records_the_deployments_it_claims() {
    let (_dir, store) = store().await;
    let engine = Engine::new(
        store.clone(),
        WorkflowRegistry::new(),
        EngineConfig {
            compatible_deployments: vec!["build:admitted".into()],
            ..EngineConfig::for_deployment("build:new")
        },
    );
    let worker = engine.spawn_worker();
    let mut recorded = None;
    for _ in 0..100 {
        recorded = sqlx::query_scalar::<_, String>("SELECT deployments FROM worker_claims")
            .fetch_optional(store.pool())
            .await
            .unwrap();
        if recorded.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    worker.shutdown().await;
    let recorded: Vec<String> = serde_json::from_str(&recorded.expect("claims recorded")).unwrap();
    assert_eq!(recorded, vec!["build:new", "build:admitted"]);
}
