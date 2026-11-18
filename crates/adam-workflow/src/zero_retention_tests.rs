//! Explicit-zero deletion at native terminal commit, including paths outside executor finish.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::{Engine, EngineConfig, ExecutionOutcome, SqliteStore, StartOptions, WorkflowRegistry};
use serde_json::json;
use sqlx::Row;
use std::sync::atomic::{AtomicBool, Ordering};

const PRIVATE: &str = "owned-retention-fixture-request-4242";
const WORKFLOW: &str = "workflow//retention-tests//owner";

enum NativeStore {
    Memory(Arc<MemoryStore>),
    Sqlite(Arc<SqliteStore>, tempfile::TempDir),
}

impl NativeStore {
    fn shared(&self) -> SharedStore {
        match self {
            Self::Memory(store) => store.clone(),
            Self::Sqlite(store, _) => store.clone(),
        }
    }

    /// Bypass public expiry rejection solely to inspect the actual stored tombstone.
    async fn stored(&self, id: &str) -> JsonValue {
        match self {
            Self::Memory(store) => serde_json::to_value(&store.state.lock().runs[id].run).unwrap(),
            Self::Sqlite(store, directory) => {
                assert!(directory.path().exists());
                let row = sqlx::query("SELECT input, output, error, error_code, cancel_reason, execution_context, attributes, status, expired_at FROM runs WHERE run_id = ?")
                    .bind(id).fetch_one(store.pool()).await.unwrap();
                let decoded = |name| {
                    row.get::<Option<String>, _>(name)
                        .map(|s| serde_json::from_str::<JsonValue>(&s).unwrap())
                };
                json!({
                    "input": decoded("input"), "output": decoded("output"),
                    "error": decoded("error"), "errorCode": row.get::<Option<String>,_>("error_code"),
                    "cancelReason": row.get::<Option<String>,_>("cancel_reason"),
                    "executionContext": decoded("execution_context"), "attributes": decoded("attributes"),
                    "status": row.get::<String,_>("status"), "expiredAt": row.get::<Option<String>,_>("expired_at"),
                })
            }
        }
    }

    async fn assert_empty_payload_tables(&self, id: &str) {
        match self {
            Self::Memory(store) => {
                let state = store.state.lock();
                let record = &state.runs[id];
                assert!(
                    record.events.is_empty() && record.steps.is_empty() && record.waits.is_empty()
                );
                assert!(record.hook_ids.is_empty());
                assert!(state.hooks.values().all(|hook| hook.run_id != id));
                assert!(state.streams.keys().all(|(run_id, _)| run_id != id));
            }
            Self::Sqlite(store, _) => {
                for table in [
                    "events",
                    "steps",
                    "waits",
                    "hooks",
                    "streams",
                    "stream_chunks",
                ] {
                    let count: i64 = sqlx::query_scalar(&format!(
                        "SELECT COUNT(*) FROM {table} WHERE run_id = ?"
                    ))
                    .bind(id)
                    .fetch_one(store.pool())
                    .await
                    .unwrap();
                    assert_eq!(count, 0, "{table}");
                }
            }
        }
    }
}

async fn stores() -> Vec<NativeStore> {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open(directory.path().join("world.db"))
        .await
        .unwrap();
    vec![
        NativeStore::Memory(Arc::new(MemoryStore::new())),
        NativeStore::Sqlite(Arc::new(sqlite), directory),
    ]
}

fn engine(store: SharedStore, registry: WorkflowRegistry) -> Arc<Engine> {
    Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: Duration::ZERO,
            step_retry_delay: Duration::from_millis(1),
            ..EngineConfig::for_deployment("retention-test")
        },
    )
}

async fn start(engine: &Arc<Engine>, retention: RunRetention) -> crate::RunHandle {
    engine
        .start(
            WORKFLOW,
            json!({"request":PRIVATE}),
            StartOptions {
                attributes: BTreeMap::from([(
                    "$eve.session_owner".into(),
                    "preserved-owner".into(),
                )]),
                execution_context: Some(json!({"private":PRIVATE})),
                retention: Some(retention),
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

async fn assert_expired(native: &NativeStore, id: &str, status: &str) {
    let store = native.shared();
    assert!(matches!(
        store.get_run(id).await,
        Err(WorldError::RunExpired(_))
    ));
    let raw = native.stored(id).await;
    assert_eq!(raw["status"], status);
    assert_eq!(raw["attributes"]["$eve.session_owner"], "preserved-owner");
    assert!(raw["expiredAt"].is_string());
    for field in [
        "input",
        "output",
        "error",
        "errorCode",
        "cancelReason",
        "executionContext",
    ] {
        assert!(
            raw.get(field).is_none_or(JsonValue::is_null),
            "{field}: {raw}"
        );
    }
    assert!(!raw.to_string().contains(PRIVATE));
    native.assert_empty_payload_tables(id).await;
    // All payload writers must still respect the same tombstone after terminal deletion.
    assert!(matches!(
        store
            .stream_write(id, "late", vec![Bytes::from_static(PRIVATE.as_bytes())])
            .await,
        Err(WorldError::StreamExpired { .. })
    ));
    assert!(matches!(
        store
            .create_event(
                Some(id),
                CreateEvent::new(
                    None,
                    EventData::RunFailed {
                        error: crate::StructuredError::new(PRIVATE),
                        error_code: Some(PRIVATE.into()),
                    }
                ),
                CreateEventParams::default()
            )
            .await,
        Err(WorldError::RunExpired(_))
    ));
    let retry = engine(store.clone(), WorkflowRegistry::new())
        .start(
            WORKFLOW,
            json!(PRIVATE),
            StartOptions {
                run_id: Some(id.into()),
                execution_context: Some(json!(PRIVATE)),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(
        retry,
        Err(crate::WorkflowError::World(WorldError::EntityConflict(_)))
    ));
    store
        .purge_run(id, Utc::now() + chrono::Duration::days(1))
        .await
        .unwrap();
    assert_eq!(
        native.stored(id).await,
        raw,
        "idempotent purge preserves tombstone identity/time"
    );
    native.assert_empty_payload_tables(id).await;
}

#[tokio::test]
async fn explicit_zero_terminal_append_atomically_deletes_payloads_but_default_retains() {
    for native in stores().await {
        for retention in [RunRetention::Zero, RunRetention::Default] {
            for status in ["completed", "failed", "cancelled"] {
                let registry = WorkflowRegistry::new();
                registry.register_fn(WORKFLOW, |ctx, input| {
                    Box::pin(async move {
                        ctx.step("checkpoint", input, |_, value| async move { Ok(value) })
                            .await?;
                        let hook = ctx.create_hook(crate::HookOptions::default());
                        let (_answer, _timer) =
                            futures::join!(hook.next(), ctx.sleep(chrono::Duration::days(1)));
                        Ok(JsonValue::Null)
                    })
                });
                let engine = engine(native.shared(), registry);
                let run = start(&engine, retention).await;
                assert!(matches!(
                    engine.execute_once(run.run_id()).await.unwrap(),
                    ExecutionOutcome::Parked { .. }
                ));
                let active = run.get().await.unwrap();
                assert_eq!(active.input["request"], PRIVATE);
                assert_eq!(active.execution_context.unwrap()["private"], PRIVATE);
                engine
                    .writable(run.run_id(), None)
                    .write(PRIVATE)
                    .await
                    .unwrap();
                let store = native.shared();
                assert!(!store.list_steps(run.run_id()).await.unwrap().is_empty());
                assert!(!store.list_waits(run.run_id()).await.unwrap().is_empty());
                assert!(!store.list_hooks(run.run_id()).await.unwrap().is_empty());
                let data = match status {
                    "completed" => EventData::RunCompleted {
                        output: Some(json!(PRIVATE)),
                    },
                    "failed" => EventData::RunFailed {
                        error: crate::StructuredError::new(PRIVATE).with_code(PRIVATE),
                        error_code: Some(PRIVATE.into()),
                    },
                    _ => EventData::RunCancelled {
                        cancel_reason: Some(PRIVATE.into()),
                    },
                };
                // This direct terminal append bypasses every executor/Engine cleanup helper.
                store
                    .create_event(
                        Some(run.run_id()),
                        CreateEvent::new(None, data),
                        CreateEventParams::default(),
                    )
                    .await
                    .unwrap();
                if retention == RunRetention::Zero {
                    assert_expired(&native, run.run_id(), status).await;
                } else {
                    let raw = native.stored(run.run_id()).await;
                    assert!(raw.to_string().contains(PRIVATE));
                    assert_eq!(raw["status"], status);
                    assert!(run.get().await.unwrap().expired_at.is_none());
                    assert!(
                        !store
                            .list_events(run.run_id(), 0, 100)
                            .await
                            .unwrap()
                            .is_empty()
                    );
                    assert_eq!(
                        store
                            .stream_info(run.run_id(), &crate::stream_name(None))
                            .await
                            .unwrap()
                            .tail_index,
                        0
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn metadata_reads_ownership_and_expiry_without_resolving_payloads() {
    for native in stores().await {
        let engine = engine(native.shared(), WorkflowRegistry::new());
        let run = start(&engine, RunRetention::Zero).await;
        engine
            .set_attributes(
                run.run_id(),
                vec![AttributeChange {
                    key: "$eve.title".into(),
                    value: Some(PRIVATE.into()),
                }],
                true,
            )
            .await
            .unwrap();
        if let NativeStore::Sqlite(store, _) = &native {
            // An unreadable payload must not obstruct metadata-only admission/ownership.
            sqlx::query("UPDATE runs SET input = 'invalid payload JSON', error = 'invalid error JSON', execution_context = 'invalid context JSON' WHERE run_id = ?")
                .bind(run.run_id()).execute(store.pool()).await.unwrap();
        }
        let before = engine.store().get_run_metadata(run.run_id()).await.unwrap();
        assert_eq!(before.attributes.len(), 1);
        assert_eq!(before.attributes["$eve.session_owner"], "preserved-owner");
        assert!(!format!("{before:?}").contains(PRIVATE));
        assert!(before.expired_at.is_none());
        if let NativeStore::Sqlite(store, _) = &native {
            sqlx::query("UPDATE runs SET input = 'null', error = NULL, execution_context = NULL WHERE run_id = ?")
                .bind(run.run_id()).execute(store.pool()).await.unwrap();
        }
        run.cancel(None).await.unwrap();
        let after = engine.store().get_run_metadata(run.run_id()).await.unwrap();
        assert_eq!(after.status, RunStatus::Cancelled);
        assert_eq!(after.attributes, before.attributes);
        assert_eq!(after.created_at, before.created_at);
        assert!(after.expired_at.is_some());
        assert!(matches!(
            engine.store().get_run(run.run_id()).await,
            Err(WorldError::RunExpired(_))
        ));
    }
}

#[tokio::test]
async fn sqlite_terminal_append_rolls_back_if_explicit_zero_deletion_fails() {
    let native = stores().await.pop().unwrap();
    let NativeStore::Sqlite(store, _) = &native else {
        panic!("SQLite fixture");
    };
    let engine = engine(native.shared(), WorkflowRegistry::new());
    let run = start(&engine, RunRetention::Zero).await;
    // Fail inside payload deletion, after the transaction has materialized terminal state.
    sqlx::query("CREATE TRIGGER reject_owned_purge BEFORE DELETE ON events BEGIN SELECT RAISE(FAIL, 'owned purge failure'); END")
        .execute(store.pool()).await.unwrap();
    let complete = || {
        CreateEvent::new(
            None,
            EventData::RunCompleted {
                output: Some(json!(PRIVATE)),
            },
        )
    };
    assert!(matches!(
        store
            .create_event(Some(run.run_id()), complete(), CreateEventParams::default())
            .await,
        Err(WorldError::Storage(_))
    ));
    let active = run.get().await.unwrap();
    assert_eq!(active.status, RunStatus::Pending);
    assert_eq!(active.input["request"], PRIVATE);
    assert_eq!(active.execution_context.unwrap()["private"], PRIVATE);
    assert_eq!(
        store.list_events(run.run_id(), 0, 100).await.unwrap().len(),
        1
    );
    sqlx::query("DROP TRIGGER reject_owned_purge")
        .execute(store.pool())
        .await
        .unwrap();
    store
        .create_event(Some(run.run_id()), complete(), CreateEventParams::default())
        .await
        .unwrap();
    assert_expired(&native, run.run_id(), "completed").await;
}

#[tokio::test]
async fn explicit_zero_executor_success_failure_and_early_failures_preserve_default_behavior() {
    for native in stores().await {
        for retention in [RunRetention::Zero, RunRetention::Default] {
            for kind in ["success", "failure", "missing", "suspended", "divergent"] {
                let registry = WorkflowRegistry::new();
                let generation = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                if kind != "missing" {
                    registry.register_fn(WORKFLOW, move |ctx, input| {
                        let generation = generation.clone();
                        Box::pin(async move {
                            match kind {
                                "failure" => Err(crate::WorkflowError::failed(PRIVATE)),
                                "suspended" => std::future::pending().await,
                                "divergent" => {
                                    let name = format!(
                                        "checkpoint-{}",
                                        generation.fetch_add(1, Ordering::SeqCst)
                                    );
                                    ctx.step(&name, input, |_, value| async move { Ok(value) })
                                        .await?;
                                    ctx.create_hook(crate::HookOptions::default()).next().await
                                }
                                _ => Ok(input),
                            }
                        })
                    });
                }
                let engine = engine(native.shared(), registry);
                let run = start(&engine, retention).await;
                if kind == "divergent" {
                    assert!(matches!(
                        engine.execute_once(run.run_id()).await.unwrap(),
                        ExecutionOutcome::Parked { .. }
                    ));
                }
                let expected = if kind == "success" {
                    RunStatus::Completed
                } else {
                    RunStatus::Failed
                };
                assert_eq!(
                    engine.execute_once(run.run_id()).await.unwrap(),
                    ExecutionOutcome::Terminal(expected)
                );
                if retention == RunRetention::Zero {
                    assert_expired(
                        &native,
                        run.run_id(),
                        if kind == "success" {
                            "completed"
                        } else {
                            "failed"
                        },
                    )
                    .await;
                } else {
                    let kept = run.get().await.unwrap();
                    assert_eq!(kept.status, expected);
                    assert_eq!(kept.execution_context.unwrap()["private"], PRIVATE);
                    if kind == "success" {
                        assert_eq!(run.return_value().await.unwrap()["request"], PRIVATE);
                    } else {
                        assert!(kept.error.is_some());
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn explicit_zero_live_cancellation_joins_owned_tasks_and_rejects_late_writes() {
    for native in stores().await {
        for retention in [RunRetention::Zero, RunRetention::Default] {
            let entered = Arc::new(tokio::sync::Notify::new());
            let dropped = Arc::new(AtomicBool::new(false));
            let registry = WorkflowRegistry::new();
            let (signal, seen) = (entered.clone(), dropped.clone());
            registry.register_fn(WORKFLOW, move |ctx, input| {
                let (signal, seen) = (signal.clone(), seen.clone());
                Box::pin(async move {
                    ctx.step("owned-running-step", input, move |_, _| {
                        let (signal, seen) = (signal.clone(), seen.clone());
                        async move {
                            struct DropNotice(Arc<AtomicBool>);
                            impl Drop for DropNotice {
                                fn drop(&mut self) {
                                    self.0.store(true, Ordering::SeqCst);
                                }
                            }
                            let _guard = DropNotice(seen);
                            signal.notify_one();
                            std::future::pending().await
                        }
                    })
                    .await
                })
            });
            let engine = engine(native.shared(), registry);
            let run = start(&engine, retention).await;
            let (driver, id) = (engine.clone(), run.run_id().to_string());
            let task = tokio::spawn(async move { driver.execute_once(&id).await });
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .unwrap();
            run.cancel(Some(PRIVATE.into())).await.unwrap();
            let result = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            assert!(
                dropped.load(Ordering::SeqCst),
                "executor returns only after owned futures drop"
            );
            if retention == RunRetention::Zero {
                assert!(matches!(
                    result,
                    Err(WorldError::RunExpired(_))
                        | Ok(ExecutionOutcome::Terminal(RunStatus::Cancelled))
                ));
                assert_expired(&native, run.run_id(), "cancelled").await;
            } else {
                assert_eq!(
                    result.unwrap(),
                    ExecutionOutcome::Terminal(RunStatus::Cancelled)
                );
                assert_eq!(
                    run.get().await.unwrap().cancel_reason.as_deref(),
                    Some(PRIVATE)
                );
            }
            run.cancel(None).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_childs_committed_reply_survives_its_explicit_zero_terminal_deletion() {
    for native in stores().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn("parent", |ctx, _| {
            Box::pin(async move {
                ctx.create_hook(crate::HookOptions {
                    token: Some("retention-parent-reply".into()),
                    ..Default::default()
                })
                .next()
                .await
            })
        });
        registry.register_fn(WORKFLOW, |ctx, input| {
            Box::pin(async move {
                ctx.step("commit-child-reply", input, |step, input| async move {
                    step.engine()
                        .resume_hook("retention-parent-reply", input)
                        .await
                        .map_err(|error| crate::StepError::fatal(error.to_string()))?;
                    Ok(JsonValue::Null)
                })
                .await
            })
        });
        let engine = engine(native.shared(), registry);
        let parent = engine
            .start("parent", JsonValue::Null, StartOptions::default())
            .await
            .unwrap();
        engine.execute_once(parent.run_id()).await.unwrap();
        let child = start(&engine, RunRetention::Zero).await;
        assert_eq!(
            engine.execute_once(child.run_id()).await.unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Completed)
        );
        assert_expired(&native, child.run_id(), "completed").await;
        engine.execute_once(parent.run_id()).await.unwrap();
        assert_eq!(parent.return_value().await.unwrap()["request"], PRIVATE);
    }
}
