//! Native acquisition/attempt authority, exercised with actual Workflow step bodies.
//! These tests do not claim append lost-ACK deduplication or unknown paid-result recovery.
#![allow(clippy::disallowed_methods)]

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_workflow::store::ExecutionOwner;
use adam_workflow::*;
use bytes::Bytes;
use chrono::TimeZone;
use serde_json::json;

#[path = "attempt_fencing/gated_store.rs"]
mod gated_store;
use gated_store::{GatedStore, Pause, UnfencedStore};

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("native acquisition/attempt gate timed out")
}

fn config() -> EngineConfig {
    EngineConfig {
        deployment_id: "attempt-fence".into(),
        lease_ms: 300,
        park_after: Duration::ZERO,
        step_retry_delay: Duration::ZERO,
        ..Default::default()
    }
}

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(
        chrono::Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap(),
    ))
}

#[derive(Clone, Copy, Debug)]
enum LateOutcome {
    Success,
    Retryable,
    Fatal,
}

async fn two_engines_refuse_old_actual_body(outcome: LateOutcome, before_replacement_start: bool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("attempt-fence.sqlite");
    let clock = clock();
    // Independent pools: a per-SqliteStore semaphore cannot provide this authority.
    let database_a = Arc::new(
        SqliteStore::open(&path)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let database_b = Arc::new(
        SqliteStore::open(&path)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let renewal = Arc::new(Pause::default());
    let queued_write = Arc::new(Pause::default());
    let store_a = Arc::new(GatedStore {
        inner: database_a.clone(),
        renewal: Some(renewal.clone()),
        replacement_start: None,
        initial_start: None,
        queued_write: Some(queued_write.clone()),
        old_outcome_rejected: tokio::sync::Notify::new(),
    });
    let replacement_start = Arc::new(Pause::default());
    let store_b = Arc::new(GatedStore {
        inner: database_b.clone(),
        renewal: None,
        replacement_start: before_replacement_start.then(|| replacement_start.clone()),
        initial_start: None,
        queued_write: None,
        old_outcome_rejected: tokio::sync::Notify::new(),
    });
    let first_body = Arc::new(Pause::default());
    let second_body = Arc::new(Pause::default());
    let body_calls = Arc::new(AtomicUsize::new(0));
    let old_writer = Arc::new(Mutex::new(None::<RunWritable>));
    let replacement_lease = Arc::new(Mutex::new(None::<RunLease>));
    let registry = WorkflowRegistry::new();
    let workflow = workflow_id("attempt-fence", "takeover");
    registry.register_fn(workflow.clone(), {
        let replacement_lease = replacement_lease.clone();
        let (first_body, second_body, body_calls, old_writer) = (
            first_body.clone(),
            second_body.clone(),
            body_calls.clone(),
            old_writer.clone(),
        );
        move |ctx, _| {
            let replacement_lease = replacement_lease.clone();
            let (first_body, second_body, body_calls, old_writer) = (
                first_body.clone(),
                second_body.clone(),
                body_calls.clone(),
                old_writer.clone(),
            );
            Box::pin(async move {
                ctx.step("actual", json!({"original":"request"}), move |step, _| {
                    let replacement_lease = replacement_lease.clone();
                    let (first_body, second_body, body_calls, old_writer) = (
                        first_body.clone(),
                        second_body.clone(),
                        body_calls.clone(),
                        old_writer.clone(),
                    );
                    async move {
                        body_calls.fetch_add(1, Ordering::SeqCst);
                        let writer = step.writable(None).unwrap();
                        match step.attempt {
                            1 => {
                                assert_eq!(
                                    writer.write("committed-before-takeover").await.unwrap(),
                                    0
                                );
                                *old_writer.lock().unwrap() = Some(writer.clone());
                                let (queued, ()) = futures::join!(
                                    writer.write("queued-before-expiry"),
                                    first_body.stop(),
                                );
                                assert!(matches!(queued, Err(WorldError::ExecutionOwnershipLost)),
                                    "an append requested live but queued across takeover must be refused");
                                assert!(matches!(
                                    writer.write("stale").await,
                                    Err(WorldError::ExecutionOwnershipLost)
                                ));
                                assert!(matches!(
                                    writer
                                        .write_many(vec![Bytes::from_static(b"stale-many")])
                                        .await,
                                    Err(WorldError::ExecutionOwnershipLost)
                                ));
                                assert!(matches!(
                                    writer.close().await,
                                    Err(WorldError::ExecutionOwnershipLost)
                                ));
                                // Return the actual body outcome: the executor must fence its
                                // Completed/Retrying/Failed append, not just the public writer.
                                match outcome {
                                    LateOutcome::Success => Ok(json!("old-result")),
                                    LateOutcome::Retryable => {
                                        Err(StepError::failed("old retryable failure"))
                                    }
                                    LateOutcome::Fatal => {
                                        Err(StepError::fatal("old fatal failure"))
                                    }
                                }
                            }
                            2 => {
                                *replacement_lease.lock().unwrap() = Some(step.owner.as_ref().unwrap().lease.clone());
                                assert_eq!(writer.write("replacement").await.unwrap(), 1);
                                second_body.stop().await;
                                Ok(json!("replacement-result"))
                            }
                            other => panic!("unexpected native body attempt {other}"),
                        }
                    }
                })
                .await
            })
        }
    });
    let engine_a = Engine::with_clock(store_a.clone(), registry.clone(), config(), clock.clone());
    let engine_b = Engine::with_clock(store_b, registry.clone(), config(), clock.clone());
    assert_ne!(engine_a.worker_id(), engine_b.worker_id());
    let run = engine_a
        .start(&workflow, json!(null), StartOptions::default())
        .await
        .unwrap();
    let run_id = run.run_id().to_string();
    let a = tokio::spawn({
        let (engine, run_id) = (engine_a.clone(), run_id.clone());
        async move { engine.execute_once(&run_id).await }
    });
    bounded(first_body.entered.notified()).await;
    bounded(queued_write.entered.notified()).await;
    bounded(renewal.entered.notified()).await;
    // A is still awaiting renewal in its executor; its spawned native step remains live.
    // Expiry/reclaim is driven by the real store's clock, with no manually seeded step state.
    clock.advance(chrono::Duration::milliseconds(301));
    let b = tokio::spawn({
        let (engine, run_id) = (engine_b.clone(), run_id.clone());
        async move { engine.execute_once(&run_id).await }
    });
    if before_replacement_start {
        bounded(replacement_start.entered.notified()).await;
        queued_write.release();
        first_body.release();
        bounded(store_a.old_outcome_rejected.notified()).await;
        let prior = database_b.list_steps(&run_id).await.unwrap();
        assert_eq!(
            prior[0].attempt, 1,
            "replacement has not changed native step identity"
        );
        assert_eq!(prior[0].status, StepStatus::Running);
        assert!(prior[0].output.is_none());
        assert_eq!(
            database_b
                .stream_info(&run_id, "default")
                .await
                .unwrap()
                .tail_index,
            0
        );
        replacement_start.release();
        bounded(second_body.entered.notified()).await;
    } else {
        bounded(second_body.entered.notified()).await;
        queued_write.release();
        first_body.release();
        bounded(store_a.old_outcome_rejected.notified()).await;
    }
    let running = database_b.list_steps(&run_id).await.unwrap();
    assert_eq!(running.len(), 1);
    assert_eq!(running[0].attempt, 2);
    assert_eq!(running[0].status, StepStatus::Running);
    assert!(running[0].output.is_none());
    assert_eq!(
        database_b.get_run(&run_id).await.unwrap().status,
        RunStatus::Running
    );
    assert!(
        !database_b
            .stream_info(&run_id, "default")
            .await
            .unwrap()
            .done
    );
    let chunks = database_b
        .stream_chunks(&run_id, "default", 0, 10)
        .await
        .unwrap()
        .chunks;
    assert_eq!(
        chunks,
        vec![
            Bytes::from_static(b"committed-before-takeover"),
            Bytes::from_static(b"replacement")
        ]
    );
    renewal.release();
    assert_eq!(
        bounded(a).await.unwrap().unwrap(),
        ExecutionOutcome::LeaseLost
    );
    let lease = replacement_lease.lock().unwrap().clone().unwrap();
    assert!(
        database_b
            .renew_lease(
                &run_id,
                &lease.worker_id,
                &lease.generation,
                clock.now(),
                config().lease_ms
            )
            .await
            .unwrap(),
        "stale executor cleanup must not release the successor acquisition"
    );
    assert_eq!(
        database_b.get_run(&run_id).await.unwrap().status,
        RunStatus::Running
    );
    let after_old_exit = load_all_events(database_b.as_ref(), &run_id).await.unwrap();
    assert!(
        !after_old_exit.iter().any(|event| matches!(
            &event.data,
            EventData::RunCompleted { .. }
                | EventData::RunFailed { .. }
                | EventData::RunCancelled { .. }
        )),
        "stale success/failure must not escape through an outer terminal fallback"
    );
    let stream = database_b.stream_info(&run_id, "default").await.unwrap();
    assert!(
        !stream.done,
        "stale cleanup must not close the successor stream"
    );
    assert_eq!(stream.tail_index, 1);
    let current = database_b.list_steps(&run_id).await.unwrap();
    assert_eq!(current[0].status, StepStatus::Running);
    assert_eq!(current[0].attempt, 2);
    assert!(current[0].output.is_none());
    second_body.release();
    assert_eq!(
        bounded(b).await.unwrap().unwrap(),
        ExecutionOutcome::Terminal(RunStatus::Completed)
    );
    assert_eq!(
        run.return_value().await.unwrap(),
        json!("replacement-result")
    );
    assert_eq!(body_calls.load(Ordering::SeqCst), 2);
    let events = load_all_events(database_b.as_ref(), &run_id).await.unwrap();
    let terminal_steps = events
        .iter()
        .filter(|event| {
            matches!(
                &event.data,
                EventData::StepCompleted { .. }
                    | EventData::StepFailed { .. }
                    | EventData::StepRetrying { .. }
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(terminal_steps.len(), 1);
    assert!(
        matches!(&terminal_steps[0].data, EventData::StepCompleted { result, .. } if result == &json!("replacement-result"))
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.event_type() == EventType::RunCompleted)
            .count(),
        1
    );
    assert!(!events.iter().any(|event| matches!(
        &event.data,
        EventData::RunFailed { .. } | EventData::RunCancelled { .. }
    )));
    let stale = old_writer.lock().unwrap().clone().unwrap();
    drop(engine_a);
    drop(engine_b);
    drop(run);
    let reopened = Arc::new(
        SqliteStore::open(&path)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let engine_c = Engine::with_clock(reopened.clone(), registry, config(), clock);
    assert_eq!(
        engine_c.drive(&run_id).await.unwrap(),
        ExecutionOutcome::Terminal(RunStatus::Completed)
    );
    assert_eq!(
        load_all_events(reopened.as_ref(), &run_id).await.unwrap(),
        events
    );
    assert!(matches!(
        stale.write("after-terminal").await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    assert!(matches!(
        stale.close().await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    assert_eq!(body_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn sqlite_two_engines_reject_stale_append_close_and_actual_completion() {
    two_engines_refuse_old_actual_body(LateOutcome::Success, false).await;
}

#[tokio::test]
async fn sqlite_new_acquisition_fences_old_body_before_replacement_attempt_starts() {
    two_engines_refuse_old_actual_body(LateOutcome::Success, true).await;
}

#[tokio::test]
async fn sqlite_two_engines_reject_stale_retryable_and_fatal_body_outcomes() {
    two_engines_refuse_old_actual_body(LateOutcome::Retryable, false).await;
    two_engines_refuse_old_actual_body(LateOutcome::Fatal, false).await;
}

#[tokio::test]
async fn sqlite_expired_same_worker_acquisition_cannot_be_renewed_released_or_closed_by_old_generation()
 {
    let directory = tempfile::tempdir().unwrap();
    let clock = clock();
    let database = Arc::new(
        SqliteStore::open(directory.path().join("same-worker.sqlite"))
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let engine = Engine::with_clock(
        database.clone(),
        WorkflowRegistry::new(),
        config(),
        clock.clone(),
    );
    let run = engine
        .start(
            "workflow//attempt-fence//not-executed",
            json!(null),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let id = run.run_id();
    let first = database
        .claim_run(id, "same-worker", clock.now(), 300)
        .await
        .unwrap()
        .unwrap();
    let live = database
        .claim_run(id, "same-worker", clock.now(), 300)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.generation, live.generation);
    assert!(!first.generation.is_empty());
    assert!(
        database
            .claim_run(id, "different-worker", clock.now(), 300)
            .await
            .unwrap()
            .is_none()
    );
    clock.advance(chrono::Duration::milliseconds(301));
    let next = database
        .claim_run(id, "same-worker", clock.now(), 300)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first.generation, next.generation);
    assert!(
        !database
            .renew_lease(id, "same-worker", &first.generation, clock.now(), 300)
            .await
            .unwrap()
    );
    // Either an explicit lost-owner refusal or a no-op release is acceptable; the
    // successor must remain owned. Native renewal below proves the old release did not win.
    let _old_release = database
        .release_lease(id, "same-worker", &first.generation, None, u64::MAX)
        .await;
    assert!(
        database
            .renew_lease(id, "same-worker", &next.generation, clock.now(), 300)
            .await
            .unwrap()
    );
    let old_owner = ExecutionOwner {
        lease: first,
        step: None,
    };
    assert!(matches!(
        database
            .stream_write_owned(id, "default", vec![Bytes::from_static(b"old")], &old_owner)
            .await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    assert!(matches!(
        database.stream_close_owned(id, "default", &old_owner).await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    let next_owner = ExecutionOwner {
        lease: next.clone(),
        step: None,
    };
    assert_eq!(
        database
            .stream_write_owned(id, "default", vec![Bytes::from_static(b"new")], &next_owner)
            .await
            .unwrap(),
        0
    );
    assert!(!database.stream_info(id, "default").await.unwrap().done);
    database
        .release_lease(id, "same-worker", &next.generation, None, u64::MAX)
        .await
        .unwrap();
    let third = database
        .claim_run(id, "same-worker", clock.now(), 300)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(next.generation, third.generation);
    assert!(
        !database
            .renew_lease(id, "same-worker", &next.generation, clock.now(), 300)
            .await
            .unwrap()
    );
    // Explicit unbound transport remains available; it claims no execution authority.
    let raw = engine.writable(id, Some("external-control"));
    assert_eq!(raw.write("unbound-transport").await.unwrap(), 0);
    raw.close().await.unwrap();
}

#[tokio::test]
async fn unsupported_guarded_store_refuses_before_body_and_keeps_unbound_transport() {
    let raw = Arc::new(MemoryStore::new());
    let store = Arc::new(UnfencedStore { inner: raw.clone() });
    let body_calls = Arc::new(AtomicUsize::new(0));
    let registry = WorkflowRegistry::new();
    let observed = body_calls.clone();
    let workflow = workflow_id("attempt-fence", "unsupported");
    registry.register_fn(workflow.clone(), move |ctx, _| {
        let observed = observed.clone();
        Box::pin(async move {
            ctx.step("must-not-run", json!(null), move |_, _| {
                let observed = observed.clone();
                async move {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Ok(json!("unreachable"))
                }
            })
            .await
        })
    });
    let engine = Engine::new(store, registry, config());
    let run = engine
        .start(&workflow, json!(null), StartOptions::default())
        .await
        .unwrap();
    assert!(matches!(
        engine.execute_once(run.run_id()).await,
        Err(WorldError::ExecutionFencingUnsupported)
    ));
    assert_eq!(body_calls.load(Ordering::SeqCst), 0);
    let raw_writer = engine.writable(run.run_id(), Some("public-unbound"));
    assert_eq!(raw_writer.write("external transport").await.unwrap(), 0);
    raw_writer.close().await.unwrap();
}

#[tokio::test]
async fn retry_within_live_acquisition_rejects_old_attempt_writer() {
    let store = Arc::new(MemoryStore::new());
    let old = Arc::new(Mutex::new(None::<RunWritable>));
    let generation = Arc::new(Mutex::new(None::<String>));
    let calls = Arc::new(AtomicUsize::new(0));
    let registry = WorkflowRegistry::new();
    let workflow = workflow_id("attempt-fence", "same-acquisition");
    registry.register_fn(workflow.clone(), {
        let (old, generation, calls) = (old.clone(), generation.clone(), calls.clone());
        move |ctx, _| {
            let (old, generation, calls) = (old.clone(), generation.clone(), calls.clone());
            Box::pin(async move {
                ctx.step("retry", json!(null), move |step, _| {
                    let (old, generation, calls) = (old.clone(), generation.clone(), calls.clone());
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let writer = step.writable(None).unwrap();
                        let actual_generation =
                            step.owner.as_ref().unwrap().lease.generation.clone();
                        if step.attempt == 1 {
                            *old.lock().unwrap() = Some(writer);
                            *generation.lock().unwrap() = Some(actual_generation);
                            return Err(StepError::failed("ordinary retry, not takeover"));
                        }
                        assert_eq!(step.attempt, 2);
                        assert_eq!(
                            generation.lock().unwrap().as_ref(),
                            Some(&actual_generation)
                        );
                        let prior = old.lock().unwrap().clone().unwrap();
                        assert!(matches!(
                            prior.write("old attempt").await,
                            Err(WorldError::ExecutionOwnershipLost)
                        ));
                        assert!(matches!(
                            prior.close().await,
                            Err(WorldError::ExecutionOwnershipLost)
                        ));
                        assert_eq!(writer.write("current attempt").await.unwrap(), 0);
                        writer.close().await.unwrap();
                        Ok(json!("current-result"))
                    }
                })
                .await
            })
        }
    });
    let engine = Engine::new(store.clone(), registry, config());
    let run = engine
        .start(&workflow, json!(null), StartOptions::default())
        .await
        .unwrap();
    assert_eq!(
        engine.drive(run.run_id()).await.unwrap(),
        ExecutionOutcome::Terminal(RunStatus::Completed)
    );
    assert_eq!(run.return_value().await.unwrap(), json!("current-result"));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        store
            .stream_chunks(run.run_id(), "default", 0, 10)
            .await
            .unwrap()
            .chunks,
        vec![Bytes::from_static(b"current attempt")]
    );
}

#[tokio::test]
async fn control_cancel_without_execution_lease_fences_live_body_and_its_late_outcome() {
    struct ActiveBody(Arc<AtomicUsize>);
    impl Drop for ActiveBody {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    let clock = clock();
    let database = Arc::new(MemoryStore::with_clock(clock.clone()));
    let renewal = Arc::new(Pause::default());
    let store = Arc::new(GatedStore {
        inner: database.clone(),
        renewal: Some(renewal.clone()),
        replacement_start: None,
        initial_start: None,
        queued_write: None,
        old_outcome_rejected: tokio::sync::Notify::new(),
    });
    let body = Arc::new(Pause::default());
    let active = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let writer = Arc::new(Mutex::new(None::<RunWritable>));
    let registry = WorkflowRegistry::new();
    let workflow = workflow_id("attempt-fence", "control-cancel");
    registry.register_fn(workflow.clone(), {
        let (body, active, calls, writer) =
            (body.clone(), active.clone(), calls.clone(), writer.clone());
        move |ctx, _| {
            let (body, active, calls, writer) =
                (body.clone(), active.clone(), calls.clone(), writer.clone());
            Box::pin(async move {
                ctx.step("live", json!(null), move |step, _| {
                    let (body, active, calls, writer) =
                        (body.clone(), active.clone(), calls.clone(), writer.clone());
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        active.fetch_add(1, Ordering::SeqCst);
                        let _active = ActiveBody(active);
                        let bound = step.writable(None).unwrap();
                        assert_eq!(bound.write("before-control-cancel").await.unwrap(), 0);
                        *writer.lock().unwrap() = Some(bound.clone());
                        body.stop().await;
                        assert!(matches!(
                            bound.write("after-control-cancel").await,
                            Err(WorldError::ExecutionOwnershipLost)
                        ));
                        assert!(matches!(
                            bound.close().await,
                            Err(WorldError::ExecutionOwnershipLost)
                        ));
                        Ok(json!("late-success-must-not-publish"))
                    }
                })
                .await
            })
        }
    });
    let engine = Engine::with_clock(store.clone(), registry, config(), clock);
    let run = engine
        .start(&workflow, json!(null), StartOptions::default())
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    let executing = tokio::spawn({
        let (engine, run_id) = (engine.clone(), run_id.clone());
        async move { engine.execute_once(&run_id).await }
    });
    bounded(body.entered.notified()).await;
    bounded(renewal.entered.notified()).await;
    assert_eq!(active.load(Ordering::SeqCst), 1);
    // This is the real control API: it intentionally receives no RunLease or ExecutionOwner.
    engine
        .cancel_run(&run_id, Some("fixture-control".into()))
        .await
        .unwrap();
    assert_eq!(
        database.get_run(&run_id).await.unwrap().status,
        RunStatus::Cancelled
    );
    body.release();
    bounded(store.old_outcome_rejected.notified()).await;
    renewal.release();
    let execution = bounded(executing).await.unwrap().unwrap();
    assert!(matches!(
        execution,
        ExecutionOutcome::LeaseLost | ExecutionOutcome::Terminal(RunStatus::Cancelled)
    ));
    assert_eq!(
        active.load(Ordering::SeqCst),
        0,
        "actual gated body has retired"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let stale = writer.lock().unwrap().clone().unwrap();
    assert!(matches!(
        stale.write("after-exit").await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    assert!(matches!(
        stale.close().await,
        Err(WorldError::ExecutionOwnershipLost)
    ));
    let events = load_all_events(database.as_ref(), &run_id).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(&event.data, EventData::RunCancelled { .. }))
            .count(),
        1
    );
    assert!(
        !events.iter().any(|event| matches!(
            &event.data,
            EventData::RunCompleted { .. }
                | EventData::RunFailed { .. }
                | EventData::StepCompleted { .. }
        )),
        "cancelled body success cannot become a step or outer terminal fallback"
    );
    let stream = database.stream_info(&run_id, "default").await.unwrap();
    assert!(!stream.done);
    assert_eq!(stream.tail_index, 0);
    assert_eq!(
        database
            .stream_chunks(&run_id, "default", 0, 10)
            .await
            .unwrap()
            .chunks,
        vec![Bytes::from_static(b"before-control-cancel")]
    );
    assert_eq!(
        database.get_run(&run_id).await.unwrap().status,
        RunStatus::Cancelled
    );
}
