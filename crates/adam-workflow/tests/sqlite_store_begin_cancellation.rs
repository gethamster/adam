//! Cancel the public store append at the observed BEGIN boundary, then require a healthy append.
//! This isolates store continuity; it neither resumes a session nor identifies its historical race.

use adam_workflow::{
    CreateEvent, CreateEventParams, EventData, EventType, SqliteStore, WorldStore,
};
use serde_json::json;
use sqlx::{
    Connection, SqliteConnection, TransactionManager,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteTransactionManager},
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

#[derive(Default)]
struct Wakes(AtomicUsize);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Copy, Debug)]
enum Boundary {
    BeforeAcknowledgement,
    NaturallyCompleted,
    ValidationPending,
}

#[expect(
    clippy::disallowed_methods,
    reason = "native SQLite test host polls an external writer lock outside durable workflow bodies"
)]
async fn observe_subject_writer(observer: &mut SqliteConnection) {
    for _ in 0..100 {
        match observer.begin_with("BEGIN IMMEDIATE").await {
            Ok(tx) => tx.rollback().await.expect("release observer probe"),
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("5") => return,
            Err(error) => panic!("SETUP_INCONCLUSIVE observer: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("SETUP_INCONCLUSIVE subject writer was not observed");
}

#[expect(
    clippy::disallowed_methods,
    reason = "native SQLite test host polls an external driver notification outside durable workflow bodies"
)]
async fn await_begin_result(wakes: &Wakes) {
    for _ in 0..100 {
        if wakes.0.load(Ordering::SeqCst) > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("SETUP_INCONCLUSIVE BEGIN result was not observed ready");
}

async fn install_observer(store: &SqliteStore, entered: Arc<AtomicBool>) {
    let mut connection = store.pool().acquire().await.expect("sole store connection");
    let mut handle = connection.lock_handle().await.expect("public SQLx handle");
    handle.set_progress_handler(1, move || {
        // Observation only: no SQL, connection mutation, or resolver/transaction repair.
        entered.store(true, Ordering::SeqCst);
        true
    });
    drop(handle);
    drop(connection);
}

async fn inspect_and_remove_observer(store: &SqliteStore) -> usize {
    let mut connection = store
        .pool()
        .acquire()
        .await
        .expect("inspect sole connection");
    connection
        .ping()
        .await
        .expect("drain BEGIN cleanup/UnlockDb");
    let depth = SqliteTransactionManager::get_transaction_depth(&connection);
    let mut handle = connection
        .lock_handle()
        .await
        .expect("remove owned observation");
    handle.remove_progress_handler();
    drop(handle);
    drop(connection);
    depth
}

#[expect(
    clippy::disallowed_methods,
    reason = "native SQLite test host polls the observed BEGIN barrier outside durable workflow bodies"
)]
async fn cell(root: &Path, boundary: Boundary) {
    let directory = tempfile::Builder::new()
        .prefix("store-cancel-cell-")
        .tempdir_in(root)
        .expect("retained admitted scratch cell")
        .keep();
    eprintln!("STORE_CANCEL_RETAINED_CELL={}", directory.display());
    let path = directory.join("world.sqlite");
    let store = SqliteStore::open_with_pool_size(&path, 1)
        .await
        .expect("actual public store");
    let created = store
        .create_event(
            None,
            CreateEvent::new(
                None,
                EventData::RunCreated {
                    deployment_id: "store-cancel-test".into(),
                    workflow_name: "native-store-control".into(),
                    input: json!({"preserved":"original"}),
                    attributes: None,
                    allow_reserved_attributes: false,
                    execution_context: None,
                },
            ),
            CreateEventParams::default(),
        )
        .await
        .expect("public control RunCreated");
    let run_id = &created.run.run_id;
    let baseline = store
        .list_events(run_id, 0, 32)
        .await
        .expect("committed baseline");
    assert_eq!(baseline.len(), 1);
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(2));
    let mut blocker = SqliteConnection::connect_with(&options)
        .await
        .expect("external blocker");
    let mut observer =
        SqliteConnection::connect_with(&options.clone().busy_timeout(Duration::ZERO))
            .await
            .expect("zero-busy observer");
    let entered = Arc::new(AtomicBool::new(false));
    install_observer(&store, Arc::clone(&entered)).await;
    let held = blocker
        .begin_with("BEGIN IMMEDIATE")
        .await
        .expect("external write lock");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut context = Context::from_waker(&waker);
    let mut append = store.create_event(
        Some(run_id),
        CreateEvent::new(None, EventData::RunStarted {}),
        CreateEventParams::default(),
    );
    // Pool acquisition/ping may add Pending phases. The first actual SQL after handler
    // installation can only be this append's BEGIN; a worker Ping executes no SQL.
    for _ in 0..100 {
        assert!(
            matches!(append.as_mut().poll(&mut context), Poll::Pending),
            "SETUP_INCONCLUSIVE append must stay Pending behind the external writer"
        );
        if entered.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        entered.load(Ordering::SeqCst),
        "SETUP_INCONCLUSIVE progress handler never observed the actual BEGIN phase"
    );
    wakes.0.store(0, Ordering::SeqCst); // Discard completed pool-acquire/ping wakes.
    held.rollback()
        .await
        .expect("release blocker without polling append");
    observe_subject_writer(&mut observer).await;
    await_begin_result(&wakes).await;
    match boundary {
        Boundary::BeforeAcknowledgement => drop(append),
        Boundary::NaturallyCompleted => {
            let appended = append.await.expect("natural public append");
            assert_eq!(appended.event.slot, 2);
        }
        Boundary::ValidationPending => {
            assert!(
                matches!(append.as_mut().poll(&mut context), Poll::Pending),
                "SETUP_INCONCLUSIVE custom validation must stop before Transaction construction"
            );
            drop(append);
        }
    }
    let depth = inspect_and_remove_observer(&store).await;
    let after_cancel = store
        .list_events(run_id, 0, 32)
        .await
        .expect("read cancelled append history");
    let completed = matches!(boundary, Boundary::NaturallyCompleted);
    assert_eq!(
        after_cancel.len(),
        if completed { 2 } else { 1 },
        "cancelled append commits nothing"
    );
    assert_eq!(
        after_cancel.first(),
        baseline.first(),
        "prior event remains byte-equivalent"
    );
    eprintln!(
        "STORE_CANCEL_BOUNDARY_OBSERVED={boundary:?} handler=true writer=true ready=true depth={depth}"
    );
    let next_data = if completed {
        EventData::RunCompleted {
            output: Some(json!({"control":true})),
        }
    } else {
        EventData::RunStarted {}
    };
    let next = store
        .create_event(
            Some(run_id),
            CreateEvent::new(None, next_data),
            CreateEventParams::default(),
        )
        .await;
    let observations = json!({"boundary":format!("{boundary:?}"),"handlerObserved":true,
        "subjectWriterObserved":true,"beginResultReady":true,"depthAfterBoundary":depth,
        "priorEventUnchanged":true,"appendWasCancelled":!completed,"appendCommitted":completed,
        "nextWriteError":next.as_ref().err().map(ToString::to_string),
        "historicalInterleavingProven":false,"engineOrModelUsed":false});
    std::fs::write(
        directory.join("boundary-observations.json"),
        serde_json::to_vec_pretty(&observations).unwrap(),
    )
    .expect("retain before RED assertion");
    let next = next.expect("STORE_CONTINUITY_ASSERTION: a cancelled public append must not poison the next public write");
    let expected_count = if completed { 3 } else { 2 };
    assert_eq!(next.event.slot, expected_count);
    let final_events = store
        .list_events(run_id, 0, 32)
        .await
        .expect("dense final history");
    assert_eq!(final_events.len() as u64, expected_count);
    assert_eq!(
        final_events
            .iter()
            .map(|event| event.slot)
            .collect::<Vec<_>>(),
        (1..=expected_count).collect::<Vec<_>>()
    );
    assert_eq!(final_events.first(), baseline.first());
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event.event_type() == EventType::RunStarted)
            .count(),
        1
    );
    let current = store.get_run(run_id).await.expect("current Run");
    assert_eq!(current.event_count, expected_count);
    assert_eq!(current.input, created.run.input);
    assert_eq!(current.attributes, created.run.attributes);
    assert_eq!(current.workflow_name, created.run.workflow_name);
    assert_eq!(current.deployment_id, created.run.deployment_id);
    assert!(current.error.is_none());
    assert_eq!(inspect_and_remove_observer(&store).await, 0);
    std::fs::write(
        directory.join("continuity-pass.json"),
        serde_json::to_vec_pretty(&json!({"denseEventCount":expected_count,
            "exactlyOneRunStarted":true,"priorEventUnchanged":true}))
        .unwrap(),
    )
    .unwrap();
    store.pool().close().await;
    observer.close().await.expect("close observer");
    blocker.close().await.expect("close blocker");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an explicitly Root-admitted retained scratch directory; no Engine or model"]
#[expect(
    clippy::disallowed_methods,
    reason = "native Store test host bounds the complete regression outside durable workflow bodies"
)]
async fn sqlite_store_write_survives_cancelled_custom_begin() {
    let root = std::path::PathBuf::from(
        std::env::var_os("ADAM_STORE_CANCELLATION_ROOT")
            .expect("Root-owned counted scratch directory"),
    );
    assert!(root.is_absolute() && root.is_dir());
    tokio::time::timeout(Duration::from_secs(60), async {
        for boundary in [
            Boundary::BeforeAcknowledgement,
            Boundary::NaturallyCompleted,
            Boundary::ValidationPending,
        ] {
            cell(&root, boundary).await;
        }
    })
    .await
    .expect("finite Store-only diagnostic; setup failures are never behavioral RED");
}

#[expect(
    clippy::disallowed_methods,
    reason = "native Store host observes the actual BEGIN boundary outside durable workflow bodies"
)]
async fn atomic_start_cell(root: &Path, boundary: Boundary) {
    let directory = tempfile::Builder::new()
        .prefix("atomic-start-cancel-")
        .tempdir_in(root)
        .unwrap()
        .keep();
    eprintln!("ATOMIC_START_CANCEL_RETAINED_CELL={}", directory.display());
    let path = directory.join("world.sqlite");
    let store = SqliteStore::open_with_pool_size(&path, 1).await.unwrap();
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(2));
    let mut blocker = SqliteConnection::connect_with(&options).await.unwrap();
    let mut observer =
        SqliteConnection::connect_with(&options.clone().busy_timeout(Duration::ZERO))
            .await
            .unwrap();
    let entered = Arc::new(AtomicBool::new(false));
    install_observer(&store, entered.clone()).await;
    let held = blocker.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut context = Context::from_waker(&waker);
    let request = || {
        CreateEvent::new(
            None,
            EventData::RunCreated {
                deployment_id: "atomic-cancel-test".into(),
                workflow_name: "atomic-start".into(),
                input: json!({"original":true}),
                attributes: None,
                allow_reserved_attributes: false,
                execution_context: None,
            },
        )
    };
    let params = |id: &str| CreateEventParams {
        run_id: Some(id.into()),
        start_hook: Some(adam_workflow::StartHook {
            token: format!("address-{id}"),
            purpose: adam_workflow::HookPurpose::SessionInbox,
            metadata: Some(json!({"sessionId":id})),
        }),
        ..Default::default()
    };
    let mut admission = store.create_event(None, request(), params("subject"));
    for _ in 0..100 {
        assert!(matches!(
            admission.as_mut().poll(&mut context),
            Poll::Pending
        ));
        if entered.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        entered.load(Ordering::SeqCst),
        "SETUP_INCONCLUSIVE actual BEGIN not observed"
    );
    wakes.0.store(0, Ordering::SeqCst);
    held.rollback().await.unwrap();
    observe_subject_writer(&mut observer).await;
    await_begin_result(&wakes).await;
    match boundary {
        Boundary::BeforeAcknowledgement => drop(admission),
        Boundary::ValidationPending => {
            assert!(
                matches!(admission.as_mut().poll(&mut context), Poll::Pending),
                "SETUP_INCONCLUSIVE validation boundary was not Pending"
            );
            drop(admission);
        }
        Boundary::NaturallyCompleted => {
            let admitted = admission.await.unwrap();
            assert_eq!(admitted.event.slot, 1);
            assert_eq!(admitted.run.event_count, 2);
        }
    }
    let depth = inspect_and_remove_observer(&store).await;
    let completed = matches!(boundary, Boundary::NaturallyCompleted);
    if completed {
        assert_eq!(store.list_events("subject", 0, 10).await.unwrap().len(), 2);
        assert_eq!(
            store
                .get_hook(&adam_workflow::start_hook_id("subject"))
                .await
                .unwrap()
                .run_id,
            "subject"
        );
    } else {
        assert!(matches!(
            store.get_run("subject").await,
            Err(adam_workflow::WorldError::RunNotFound(_))
        ));
        assert!(
            store
                .get_hook(&adam_workflow::start_hook_id("subject"))
                .await
                .is_err()
        );
        assert!(store.list_hooks("subject").await.unwrap().is_empty());
        assert!(store.list_streams("subject").await.unwrap().is_empty());
    }
    let healthy = store
        .create_event(None, request(), params("healthy"))
        .await
        .expect("cancelled atomic start leaves writer usable");
    assert_eq!(healthy.run.event_count, 2);
    assert_eq!(
        store
            .get_hook_by_token("address-healthy")
            .await
            .unwrap()
            .run_id,
        "healthy"
    );
    assert_eq!(
        store
            .list_runs(Default::default())
            .await
            .unwrap()
            .data
            .len(),
        if completed { 2 } else { 1 }
    );
    assert_eq!(inspect_and_remove_observer(&store).await, 0);
    std::fs::write(directory.join("atomic-start-continuity.json"), serde_json::to_vec_pretty(&json!({
        "boundary":format!("{boundary:?}"), "beginObserved":true, "depthAfterBoundary":depth,
        "subjectPairCommitted":completed, "cancelledPairAbsent":!completed, "nextAtomicStartSucceeded":true,
        "engineOrModelUsed":false, "historicalInterleavingProven":false,
    })).unwrap()).unwrap();
    store.pool().close().await;
    observer.close().await.unwrap();
    blocker.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an explicitly Root-admitted retained scratch directory; no Engine or model"]
async fn sqlite_atomic_start_survives_cancelled_custom_begin() {
    let root = std::path::PathBuf::from(
        std::env::var_os("ADAM_STORE_CANCELLATION_ROOT")
            .expect("Root-owned counted scratch directory"),
    );
    assert!(root.is_absolute() && root.is_dir());
    #[expect(
        clippy::disallowed_methods,
        reason = "native Store test host bounds this proof outside durable workflow bodies"
    )]
    tokio::time::timeout(Duration::from_secs(60), async {
        for boundary in [
            Boundary::BeforeAcknowledgement,
            Boundary::NaturallyCompleted,
            Boundary::ValidationPending,
        ] {
            atomic_start_cell(&root, boundary).await;
        }
    })
    .await
    .expect("finite atomic Store-only boundary proof; setup failure is not RED");
}
