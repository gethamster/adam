//! SQLite commit-time authority and legacy lease migration controls.
//! Source-only fixture: no lost-ACK or exactly-once stream guarantee is inferred.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_workflow::*;
use bytes::Bytes;
use chrono::{DateTime, TimeZone, Utc};
use serde_json::json;

struct ExpiringClock {
    live: DateTime<Utc>,
    armed: AtomicBool,
    live_reads: AtomicUsize,
    reads: AtomicUsize,
}

impl ExpiringClock {
    fn new() -> Self {
        Self {
            live: Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap(),
            armed: AtomicBool::new(false),
            live_reads: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
        }
    }

    fn arm(&self, live_reads: usize) {
        self.live_reads.store(live_reads, Ordering::SeqCst);
        self.reads.store(0, Ordering::SeqCst);
        self.armed.store(true, Ordering::SeqCst);
    }
}

impl Clock for ExpiringClock {
    fn now(&self) -> DateTime<Utc> {
        if self.armed.load(Ordering::SeqCst)
            && self.reads.fetch_add(1, Ordering::SeqCst) >= self.live_reads.load(Ordering::SeqCst)
        {
            self.live + chrono::Duration::seconds(2)
        } else {
            self.live
        }
    }
}

async fn started_run(clock: SharedClock) -> (tempfile::TempDir, Arc<SqliteStore>, String) {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open(directory.path().join("fence.sqlite"))
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let registry = WorkflowRegistry::new();
    let name = workflow_id("attempt-fence", "store-commit");
    registry.register_fn(name.clone(), |_, _| Box::pin(async { Ok(json!("unused")) }));
    let engine = Engine::with_clock(
        store.clone(),
        registry,
        EngineConfig::for_deployment("attempt-fence"),
        clock,
    );
    let run = engine
        .start(&name, json!({"original":true}), StartOptions::default())
        .await
        .unwrap();
    (directory, store, run.run_id().to_owned())
}

#[tokio::test]
async fn sqlite_owned_append_close_and_terminal_roll_back_when_the_final_check_expires() {
    for operation in ["append", "close", "terminal"] {
        let clock = Arc::new(ExpiringClock::new());
        let (_directory, store, run_id) = started_run(clock.clone()).await;
        let lease = store
            .claim_run(&run_id, "actual-owner", clock.now(), 1_000)
            .await
            .unwrap()
            .unwrap();
        let owner = ExecutionOwner { lease, step: None };
        store
            .stream_write(&run_id, "default", vec![Bytes::from_static(b"prefix")])
            .await
            .unwrap();
        let before = store.get_run(&run_id).await.unwrap();
        let before_events = store.list_events(&run_id, 0, 100).await.unwrap();
        let mut notices = store.subscribe();
        // Stream operations read time in their initial and final guard. Event appends also
        // read their materialization timestamp before initial validation.
        let live_reads = if operation == "terminal" { 2 } else { 1 };
        clock.arm(live_reads);
        let result = match operation {
            "append" => store
                .stream_write_owned(
                    &run_id,
                    "default",
                    vec![Bytes::from_static(b"rejected")],
                    &owner,
                )
                .await
                .map(|_| ()),
            "close" => store.stream_close_owned(&run_id, "default", &owner).await,
            "terminal" => store
                .create_event_owned(
                    &run_id,
                    CreateEvent::new(
                        None,
                        EventData::RunCompleted {
                            output: Some(json!("rejected")),
                        },
                    ),
                    CreateEventParams::default(),
                    &owner,
                )
                .await
                .map(|_| ()),
            _ => unreachable!(),
        };
        assert!(
            matches!(result, Err(WorldError::ExecutionOwnershipLost)),
            "{operation}"
        );
        assert_eq!(
            clock.reads.load(Ordering::SeqCst),
            live_reads + 1,
            "initial guard passed, final guard expired: {operation}"
        );
        let after = store.get_run(&run_id).await.unwrap();
        assert_eq!(
            after, before,
            "terminal status/output/event count rolled back: {operation}"
        );
        assert_eq!(
            store.list_events(&run_id, 0, 100).await.unwrap(),
            before_events
        );
        let info = store.stream_info(&run_id, "default").await.unwrap();
        assert_eq!(info.tail_index, 0, "chunk count rolled back: {operation}");
        assert!(!info.done, "closed bit rolled back: {operation}");
        assert_eq!(
            store
                .stream_chunks(&run_id, "default", 0, 10)
                .await
                .unwrap()
                .chunks,
            vec![Bytes::from_static(b"prefix")]
        );
        assert!(
            matches!(
                notices.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty)
            ),
            "no refused mutation notification: {operation}"
        );
        store.pool().close().await;
    }
}

#[tokio::test]
async fn sqlite_migrated_live_null_generation_has_no_authority_until_real_expired_claim() {
    let start = Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap();
    let clock = Arc::new(ManualClock::new(start));
    let (directory, original, run_id) = started_run(clock.clone()).await;
    let legacy_expiry = start + chrono::Duration::seconds(1);
    sqlx::query("UPDATE runs SET lease_worker = ?, lease_expires_at = ? WHERE run_id = ?")
        .bind("legacy-worker")
        .bind(legacy_expiry.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
        .bind(&run_id)
        .execute(original.pool())
        .await
        .unwrap();
    // This fixture represents the actual previous schema. Reopening must add a nullable
    // column without bestowing a fabricated generation on its still-live legacy holder.
    sqlx::query("ALTER TABLE runs DROP COLUMN lease_generation")
        .execute(original.pool())
        .await
        .unwrap();
    original.pool().close().await;
    let store = SqliteStore::open(directory.path().join("fence.sqlite"))
        .await
        .unwrap()
        .with_clock(clock.clone());
    let generation: Option<String> =
        sqlx::query_scalar("SELECT lease_generation FROM runs WHERE run_id = ?")
            .bind(&run_id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(generation, None);
    for worker in ["foreign-worker", "legacy-worker"] {
        assert!(
            store
                .claim_run(&run_id, worker, clock.now(), 1_000)
                .await
                .unwrap()
                .is_none(),
            "a live NULL generation is not a new acquisition: {worker}"
        );
    }
    let legacy = ExecutionOwner {
        lease: RunLease {
            run_id: run_id.clone(),
            worker_id: "legacy-worker".into(),
            generation: "not-a-native-generation".into(),
            expires_at: legacy_expiry,
        },
        step: None,
    };
    assert!(matches!(
        store
            .stream_write_owned(
                &run_id,
                "default",
                vec![Bytes::from_static(b"not-owned")],
                &legacy
            )
            .await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    assert!(store.list_streams(&run_id).await.unwrap().is_empty());
    clock.advance(chrono::Duration::seconds(2));
    let acquired = store
        .claim_run(&run_id, "legacy-worker", clock.now(), 1_000)
        .await
        .unwrap()
        .expect("expired legacy row can be legitimately acquired");
    assert!(!acquired.generation.is_empty());
    let reentered = store
        .claim_run(&run_id, "legacy-worker", clock.now(), 1_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reentered.generation, acquired.generation);
    assert!(
        !store
            .renew_lease(
                &run_id,
                "legacy-worker",
                &legacy.lease.generation,
                clock.now(),
                1_000
            )
            .await
            .unwrap()
    );
    assert!(matches!(
        store
            .release_lease(
                &run_id,
                "legacy-worker",
                &legacy.lease.generation,
                None,
                u64::MAX
            )
            .await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    let owner = ExecutionOwner {
        lease: acquired,
        step: None,
    };
    assert_eq!(
        store
            .stream_write_owned(
                &run_id,
                "default",
                vec![Bytes::from_static(b"owned")],
                &owner
            )
            .await
            .unwrap(),
        0
    );
    store
        .stream_close_owned(&run_id, "default", &owner)
        .await
        .unwrap();
    assert!(store.stream_info(&run_id, "default").await.unwrap().done);
    store.pool().close().await;
}
