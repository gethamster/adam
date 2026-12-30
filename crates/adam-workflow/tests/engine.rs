//! Engine behavior against both stores: replay memoization, retries, hooks, sleeps, cancellation,
//! streams, attributes, retention, the worker, crash injection, and divergence detection.

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_workflow::testing::{ChaosMode, ChaosStore, write_earlier_order};
use adam_workflow::*;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use pretty_assertions::assert_eq;
use serde_json::json;

struct Fixture {
    name: &'static str,
    store: Arc<dyn WorldStore>,
    _tempdir: Option<tempfile::TempDir>,
}

async fn fixtures() -> Vec<Fixture> {
    let tempdir = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open(tempdir.path().join("world.db"))
        .await
        .unwrap();
    vec![
        Fixture {
            name: "memory",
            store: Arc::new(MemoryStore::new()),
            _tempdir: None,
        },
        Fixture {
            name: "sqlite",
            store: Arc::new(sqlite),
            _tempdir: Some(tempdir),
        },
    ]
}

fn config() -> EngineConfig {
    EngineConfig {
        deployment_id: "dpl_test".into(),
        lease_ms: 5_000,
        poll_interval: Duration::from_millis(20),
        park_after: Duration::ZERO,
        step_retry_delay: Duration::from_millis(5),
        ..Default::default()
    }
}

fn engine(store: Arc<dyn WorldStore>, registry: WorkflowRegistry) -> Arc<Engine> {
    Engine::new(store, registry, config())
}

fn event_types(events: &[Event]) -> Vec<&'static str> {
    events.iter().map(|e| e.event_type().as_str()).collect()
}

#[tokio::test]
async fn runs_steps_in_order_and_records_the_log() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "twoSteps"), |ctx, input| {
            Box::pin(async move {
                let a = ctx
                    .step("first", input.clone(), |_step, input| async move {
                        Ok(json!({"a": input["n"].as_i64().unwrap() + 1}))
                    })
                    .await?;
                let b = ctx
                    .step("second", a.clone(), |step, input| async move {
                        Ok(json!({"b": input["a"].as_i64().unwrap() * 2, "attempt": step.attempt}))
                    })
                    .await?;
                Ok(json!({"a": a["a"], "b": b["b"], "attempt": b["attempt"]}))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "twoSteps"),
                json!({"n": 1}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        assert!(run.run_id().starts_with("wrun_"));
        let outcome = engine.drive(run.run_id()).await.unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Terminal(RunStatus::Completed),
            "{}",
            fixture.name
        );
        assert_eq!(
            run.return_value().await.unwrap(),
            json!({"a": 2, "b": 4, "attempt": 1})
        );
        let events = load_all_events(fixture.store.as_ref(), run.run_id())
            .await
            .unwrap();
        assert_eq!(
            event_types(&events),
            vec![
                "run_created",
                "run_started",
                "step_created",
                "step_started",
                "step_completed",
                "step_created",
                "step_started",
                "step_completed",
                "run_completed"
            ],
            "{}",
            fixture.name
        );
        assert_eq!(
            events.iter().map(|e| e.slot).collect::<Vec<_>>(),
            (1..=9).collect::<Vec<_>>()
        );
        let run_ulid = run.run_id().strip_prefix("wrun_").unwrap();
        assert_eq!(
            events[2].correlation_id.as_deref(),
            Some(format!("step_{run_ulid}_000001").as_str())
        );
        assert_eq!(
            events[5].correlation_id.as_deref(),
            Some(format!("step_{run_ulid}_000002").as_str())
        );
        let steps = fixture.store.list_steps(run.run_id()).await.unwrap();
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].status, StepStatus::Completed);
        assert_eq!(steps[0].attempt, 1);
        let listed = fixture
            .store
            .list_runs(ListRunsParams::default())
            .await
            .unwrap();
        assert_eq!(listed.data.len(), 1);
        assert_eq!(listed.data[0].status, RunStatus::Completed);
    }
}

#[tokio::test]
async fn replays_memoized_steps_after_parking_on_a_hook() {
    for fixture in fixtures().await {
        let executions = Arc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        let counter = executions.clone();
        registry.register_fn(workflow_id("adam", "hooked"), move |ctx, _input| {
            let counter = counter.clone();
            Box::pin(async move {
                let first = ctx
                    .step("prepare", json!({}), move |_step, _input| {
                        let counter = counter.clone();
                        async move {
                            counter.fetch_add(1, Ordering::SeqCst);
                            Ok(json!("prepared"))
                        }
                    })
                    .await?;
                let hook = ctx.create_hook(HookOptions {
                    token: Some("hooked-token".into()),
                    metadata: Some(json!({"sessionId": "s1"})),
                    ..Default::default()
                });
                assert_eq!(hook.get_conflict().await?, None);
                let payload = hook.next().await?;
                let second = ctx
                    .step("finish", payload.clone(), |_step, input| async move {
                        Ok(json!({"echo": input}))
                    })
                    .await?;
                Ok(json!({"first": first, "second": second}))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "hooked"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        let outcome = engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Parked { wake_at: None },
            "{}",
            fixture.name
        );
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        assert_eq!(run.status().await.unwrap(), RunStatus::Running);

        let hook = engine.get_hook_by_token("hooked-token").await.unwrap();
        assert_eq!(hook.run_id, run.run_id());
        assert_eq!(hook.metadata, Some(json!({"sessionId": "s1"})));
        let resumed = engine
            .resume_hook("hooked-token", json!({"answer": 42}))
            .await
            .unwrap();
        assert_eq!(resumed.run_id, run.run_id());

        let outcome = engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Terminal(RunStatus::Completed),
            "{}",
            fixture.name
        );
        // The first step was replayed from the log, not re-executed.
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        assert_eq!(
            run.return_value().await.unwrap(),
            json!({"first": "prepared", "second": {"echo": {"answer": 42}}})
        );
        let events = load_all_events(fixture.store.as_ref(), run.run_id())
            .await
            .unwrap();
        assert_eq!(
            event_types(&events),
            vec![
                "run_created",
                "run_started",
                "step_created",
                "step_started",
                "step_completed",
                "hook_created",
                "hook_received",
                "step_created",
                "step_started",
                "step_completed",
                "run_completed"
            ],
            "{}",
            fixture.name
        );
        // The hook's token is released once the run ends.
        assert!(matches!(
            engine.get_hook_by_token("hooked-token").await,
            Err(WorldError::HookNotFound(_))
        ));
        assert!(matches!(
            engine.resume_hook("hooked-token", json!(1)).await,
            Err(WorldError::HookNotFound(_))
        ));
    }
}

#[tokio::test]
async fn retries_failed_steps_and_reports_exhaustion_like_eve() {
    for fixture in fixtures().await {
        let attempts = Arc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        let flaky_attempts = attempts.clone();
        registry.register_fn(workflow_id("adam", "flaky"), move |ctx, _input| {
            let attempts = flaky_attempts.clone();
            Box::pin(async move {
                let value = ctx
                    .step("flaky", json!({}), move |step, _input| {
                        let attempts = attempts.clone();
                        async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            if step.attempt < 3 {
                                Err(StepError::retryable("not yet", None))
                            } else {
                                Ok(json!({"attempt": step.attempt}))
                            }
                        }
                    })
                    .await?;
                Ok(value)
            })
        });
        registry.register_fn(workflow_id("adam", "exhausted"), |ctx, _input| {
            Box::pin(async move {
                let result = ctx
                    .step_with(
                        "doomed",
                        json!({}),
                        StepOptions {
                            max_retries: 1,
                            ..Default::default()
                        },
                        |_step, _input| async move { Err(StepError::failed("boom")) },
                    )
                    .await;
                match result {
                    Err(WorkflowError::StepFailed { error, .. }) => {
                        Ok(json!({"caught": error.message, "code": error.code}))
                    }
                    other => Ok(json!({"unexpected": format!("{other:?}")})),
                }
            })
        });
        registry.register_fn(workflow_id("adam", "fatal"), |ctx, _input| {
            Box::pin(async move {
                ctx.step("fatal", json!({}), |_step, _input| async move {
                    Err(StepError::fatal("no retry"))
                })
                .await?;
                Ok(json!("unreachable"))
            })
        });
        let engine = engine(fixture.store.clone(), registry);

        let run = engine
            .start(
                &workflow_id("adam", "flaky"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(
            run.return_value().await.unwrap(),
            json!({"attempt": 3}),
            "{}",
            fixture.name
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        let events = load_all_events(fixture.store.as_ref(), run.run_id())
            .await
            .unwrap();
        assert_eq!(
            event_types(&events),
            vec![
                "run_created",
                "run_started",
                "step_created",
                "step_started",
                "step_retrying",
                "step_started",
                "step_retrying",
                "step_started",
                "step_completed",
                "run_completed"
            ]
        );

        let run = engine
            .start(
                &workflow_id("adam", "exhausted"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(
            run.return_value().await.unwrap(),
            json!({"caught": "Step \"doomed\" failed after 1 retry: boom", "code": "STEP_RETRIES_EXHAUSTED"}),
            "{}",
            fixture.name
        );

        let run = engine
            .start(
                &workflow_id("adam", "fatal"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        let error = run.return_value().await.unwrap_err();
        match error {
            WorkflowError::RunFailed { error, .. } => {
                assert_eq!(error.message, "no retry");
                assert_eq!(error.name.as_deref(), Some("FatalError"));
            }
            other => panic!("unexpected {other:?}"),
        }
        let steps = fixture.store.list_steps(run.run_id()).await.unwrap();
        assert_eq!(steps[0].attempt, 1);
        assert_eq!(steps[0].status, StepStatus::Failed);
    }
}

#[tokio::test]
async fn hook_tokens_conflict_across_active_runs_and_free_after_completion() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "claimer"), |ctx, input| {
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some(input["token"].as_str().unwrap().to_string()),
                    ..Default::default()
                });
                if let Some(owner) = hook.get_conflict().await? {
                    let next = hook.next().await;
                    return Ok(json!({"conflict": owner, "next_is_conflict": next.as_ref().err().is_some_and(|e| e.is_hook_conflict())}));
                }
                let payload = hook.next().await?;
                Ok(json!({"payload": payload}))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let first = engine
            .start(
                &workflow_id("adam", "claimer"),
                json!({"token": "shared"}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            engine.execute_once(first.run_id()).await.unwrap(),
            ExecutionOutcome::Parked { wake_at: None }
        );

        let second = engine
            .start(
                &workflow_id("adam", "claimer"),
                json!({"token": "shared"}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(second.run_id()).await.unwrap();
        assert_eq!(
            second.return_value().await.unwrap(),
            json!({"conflict": first.run_id(), "next_is_conflict": true}),
            "{}",
            fixture.name
        );
        let events = load_all_events(fixture.store.as_ref(), second.run_id())
            .await
            .unwrap();
        assert!(event_types(&events).contains(&"hook_conflict"));

        engine.resume_hook("shared", json!("done")).await.unwrap();
        engine.execute_once(first.run_id()).await.unwrap();
        assert_eq!(
            first.return_value().await.unwrap(),
            json!({"payload": "done"})
        );

        // The token is free again once its owner ended.
        let third = engine
            .start(
                &workflow_id("adam", "claimer"),
                json!({"token": "shared"}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            engine.execute_once(third.run_id()).await.unwrap(),
            ExecutionOutcome::Parked { wake_at: None }
        );
        assert_eq!(
            engine.get_hook_by_token("shared").await.unwrap().run_id,
            third.run_id()
        );
        third.cancel(Some("cleanup".into())).await.unwrap();
        assert_eq!(
            third
                .wait_for_terminal(Duration::from_secs(1))
                .await
                .unwrap()
                .cancel_reason
                .as_deref(),
            Some("cleanup")
        );
    }
}

#[tokio::test]
async fn sleeps_durably_and_resumes_after_the_deadline() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "sleeper"), |ctx, _input| {
            Box::pin(async move {
                // The fixtures run on the system clock and the test asserts the wait is *not*
                // due right after parking, so the sleep must outlast a slow (CI)
                // park + list_waits round trip; 120ms did not.
                let before = ctx.now();
                ctx.sleep(chrono::Duration::milliseconds(1_000)).await?;
                let after = ctx.now();
                Ok(json!({"advanced": after >= before + chrono::Duration::milliseconds(1_000)}))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "sleeper"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        let outcome = engine.execute_once(run.run_id()).await.unwrap();
        assert!(
            matches!(outcome, ExecutionOutcome::Parked { wake_at: Some(_) }),
            "{}: {outcome:?}",
            fixture.name
        );
        let waits = fixture.store.list_waits(run.run_id()).await.unwrap();
        assert_eq!(waits.len(), 1);
        assert_eq!(waits[0].status, WaitStatus::Waiting);
        // Not due yet: nothing to claim.
        let due = fixture
            .store
            .claim_due_runs("other", None, engine.now(), 1_000, 10)
            .await
            .unwrap();
        assert!(due.is_empty(), "{}", fixture.name);
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(run.return_value().await.unwrap(), json!({"advanced": true}));
        let events = load_all_events(fixture.store.as_ref(), run.run_id())
            .await
            .unwrap();
        assert_eq!(
            event_types(&events),
            vec![
                "run_created",
                "run_started",
                "wait_created",
                "wait_completed",
                "run_completed"
            ]
        );
    }
}

#[tokio::test]
async fn cancellation_ends_a_parked_run_and_its_return_value() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "waiter"), |ctx, _input| {
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions::default());
                let payload = hook.next().await?;
                Ok(payload)
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "waiter"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();
        run.cancel(Some("user asked".into())).await.unwrap();
        assert_eq!(
            engine.execute_once(run.run_id()).await.unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Cancelled)
        );
        assert!(
            matches!(run.return_value().await, Err(WorkflowError::Cancelled(_))),
            "{}",
            fixture.name
        );
        // Cancelling again is a no-op; resuming its hook reports the run as gone.
        run.cancel(None).await.unwrap();
        let hooks = fixture.store.list_hooks(run.run_id()).await.unwrap();
        assert_eq!(hooks.len(), 1);
        assert!(matches!(
            engine.resume_hook(&hooks[0].token, json!(1)).await,
            Err(WorldError::HookNotFound(_))
        ));
    }
}

#[tokio::test]
async fn a_waiting_stream_reader_wakes_on_each_write_not_on_the_fallback_timer() {
    for fixture in fixtures().await {
        let engine = engine(fixture.store.clone(), WorkflowRegistry::new());
        let writable = engine.writable("wrun_wake", None);
        let mut live = engine.readable(
            "wrun_wake",
            RunReadableOptions {
                // Far longer than the bound below: only a write notice can wake the reader.
                poll_interval: Some(Duration::from_secs(60)),
                ..Default::default()
            },
        );
        for piece in ["a", "b", "c"] {
            let writer = writable.clone();
            let write = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                writer.write(piece).await.unwrap();
            });
            let chunk = tokio::time::timeout(Duration::from_secs(2), live.next())
                .await
                .unwrap_or_else(|_| panic!("{}: reader slept through write {piece}", fixture.name))
                .unwrap()
                .unwrap();
            assert_eq!(chunk.as_ref(), piece.as_bytes(), "{}", fixture.name);
            write.await.unwrap();
        }
        writable.close().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), live.next())
                .await
                .unwrap()
                .is_none(),
            "{}",
            fixture.name
        );
    }
}

#[tokio::test]
async fn streams_support_absolute_and_tail_relative_reads_and_live_tailing() {
    for fixture in fixtures().await {
        let engine = engine(fixture.store.clone(), WorkflowRegistry::new());
        let writable = engine.writable("wrun_stream", None);
        assert_eq!(writable.tail_index().await.unwrap(), -1);
        writable.write("a").await.unwrap();
        writable
            .write_many(vec!["b".into(), "c".into()])
            .await
            .unwrap();
        assert_eq!(writable.tail_index().await.unwrap(), 2);

        let tail_reader = engine.readable(
            "wrun_stream",
            RunReadableOptions {
                start_index: Some(-2),
                ..Default::default()
            },
        );
        assert_eq!(tail_reader.get_tail_index().await.unwrap(), 2);

        let all_reader = engine.readable("wrun_stream", RunReadableOptions::default());
        let mut all = all_reader
            .take(3)
            .map(|c| c.unwrap())
            .collect::<Vec<_>>()
            .await;
        assert_eq!(
            all.drain(..)
                .map(|b| String::from_utf8(b.to_vec()).unwrap())
                .collect::<Vec<_>>(),
            vec!["a", "b", "c"],
            "{}",
            fixture.name
        );

        let live = engine.readable(
            "wrun_stream",
            RunReadableOptions {
                start_index: Some(3),
                ..Default::default()
            },
        );
        let collector = tokio::spawn(async move {
            live.map(|c| String::from_utf8(c.unwrap().to_vec()).unwrap())
                .collect::<Vec<_>>()
                .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        writable.write("d").await.unwrap();
        writable.close().await.unwrap();
        assert_eq!(collector.await.unwrap(), vec!["d"], "{}", fixture.name);
        assert!(matches!(
            writable.write("e").await,
            Err(WorldError::EntityConflict(_))
        ));

        // Resolved at first poll, when the stream held a..d: the last two are c and d.
        let last_two = tail_reader
            .map(|c| String::from_utf8(c.unwrap().to_vec()).unwrap())
            .collect::<Vec<_>>()
            .await;
        assert_eq!(last_two, vec!["c", "d"]);
        assert_eq!(
            fixture
                .store
                .stream_info("wrun_stream", "default")
                .await
                .unwrap(),
            StreamInfo {
                tail_index: 3,
                done: true
            }
        );
    }
}

#[tokio::test]
async fn attributes_retention_and_expiry() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "attrs"), |ctx, _input| {
            Box::pin(async move {
                ctx.set_attributes(
                    vec![AttributeChange {
                        key: "phase".into(),
                        value: Some("done".into()),
                    }],
                    false,
                )
                .await?;
                Ok(json!("ok"))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let mut attributes = BTreeMap::new();
        attributes.insert("$rootRunId".to_string(), "root".to_string());
        attributes.insert("session".to_string(), "s1".to_string());
        let run = engine
            .start(
                &workflow_id("adam", "attrs"),
                json!({}),
                StartOptions {
                    attributes: attributes.clone(),
                    allow_reserved_attributes: true,
                    retention: Some(RunRetention::Zero),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let created = run.get().await.unwrap();
        assert_eq!(
            created.attributes.get("$retention").map(String::as_str),
            Some("0")
        );
        assert_eq!(created.retention, RunRetention::Zero);
        // Reserved keys need explicit permission.
        let rejected = engine
            .start(
                &workflow_id("adam", "attrs"),
                json!({}),
                StartOptions {
                    attributes,
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(
                rejected,
                Err(WorkflowError::World(WorldError::InvalidRequest(_)))
            ),
            "{}",
            fixture.name
        );

        engine.drive(run.run_id()).await.unwrap();
        // Retention zero: the run expired at completion and its log is gone.
        assert!(
            matches!(run.get().await, Err(WorldError::RunExpired(_))),
            "{}",
            fixture.name
        );
        assert!(matches!(
            fixture.store.list_events(run.run_id(), 0, 10).await,
            Err(WorldError::RunExpired(_))
        ));

        let kept = engine
            .start(
                &workflow_id("adam", "attrs"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(kept.run_id()).await.unwrap();
        let snapshot = kept.get().await.unwrap();
        assert_eq!(
            snapshot.attributes.get("phase").map(String::as_str),
            Some("done")
        );
        let merged = engine
            .set_attributes(
                kept.run_id(),
                vec![AttributeChange {
                    key: "phase".into(),
                    value: None,
                }],
                false,
            )
            .await
            .unwrap();
        assert!(merged.is_empty());
    }
}

#[tokio::test]
async fn worker_executes_runs_and_wakes_parked_runs_on_resume() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "worked"), |ctx, _input| {
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some("worker-token".into()),
                    ..Default::default()
                });
                let payload = hook.next().await?;
                let out = ctx
                    .step("finish", payload, |_s, input| async move {
                        Ok(json!({"got": input}))
                    })
                    .await?;
                Ok(out)
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let worker = engine.spawn_worker();
        let run = engine
            .start(
                &workflow_id("adam", "worked"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        // Wait for the worker to register the hook.
        let mut hook = None;
        for _ in 0..200 {
            if let Ok(found) = engine.get_hook_by_token("worker-token").await {
                hook = Some(found);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(hook.is_some(), "{}", fixture.name);
        engine
            .resume_hook("worker-token", json!("hi"))
            .await
            .unwrap();
        assert_eq!(
            run.return_value().await.unwrap(),
            json!({"got": "hi"}),
            "{}",
            fixture.name
        );
        worker.shutdown().await;
    }
}

#[tokio::test]
async fn worker_only_claims_runs_pinned_to_its_deployment() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "pinned"), |_ctx, _input| {
            Box::pin(async move { Ok(json!("done")) })
        });
        let engine = engine(fixture.store.clone(), registry);
        let other = engine
            .start(
                &workflow_id("adam", "pinned"),
                json!({}),
                StartOptions {
                    deployment_id: Some("dpl_other".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mine = engine
            .start(
                &workflow_id("adam", "pinned"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        let claimed = fixture
            .store
            .claim_due_runs("w", Some("dpl_test"), engine.now(), 1_000, 10)
            .await
            .unwrap();
        assert_eq!(
            claimed
                .iter()
                .map(|l| l.run_id.as_str())
                .collect::<Vec<_>>(),
            vec![mine.run_id()],
            "{}",
            fixture.name
        );
        // A live lease blocks a second claim; an expired one does not.
        let again = fixture
            .store
            .claim_due_runs("w2", None, engine.now(), 1_000, 10)
            .await
            .unwrap();
        assert_eq!(
            again.iter().map(|l| l.run_id.as_str()).collect::<Vec<_>>(),
            vec![other.run_id()]
        );
        let later = engine.now() + chrono::Duration::seconds(5);
        let expired = fixture
            .store
            .claim_due_runs("w3", None, later, 1_000, 10)
            .await
            .unwrap();
        assert_eq!(expired.len(), 2);
        assert!(
            !fixture
                .store
                .renew_lease(mine.run_id(), "w", &claimed[0].generation, later, 1_000)
                .await
                .unwrap()
        );
        assert!(
            fixture
                .store
                .renew_lease(
                    mine.run_id(),
                    "w3",
                    &expired
                        .iter()
                        .find(|lease| lease.run_id == mine.run_id())
                        .unwrap()
                        .generation,
                    later,
                    1_000
                )
                .await
                .unwrap()
        );
        assert!(matches!(
            engine
                .start(
                    "",
                    json!({}),
                    StartOptions {
                        deployment_id: Some(String::new()),
                        ..Default::default()
                    }
                )
                .await,
            Err(WorkflowError::Failed(_))
        ));
    }
}

#[test]
fn claims_deployment_covers_own_and_admitted_deployments_or_any() {
    let pinned = EngineConfig {
        compatible_deployments: vec!["build:old".into(), "build:older".into()],
        ..config()
    };
    let any = EngineConfig {
        claim_any_deployment: true,
        ..pinned.clone()
    };
    for (deployment, claimed) in [
        ("dpl_test", true),
        ("build:old", true),
        ("build:older", true),
        ("build:unlisted", false),
    ] {
        assert_eq!(
            pinned.claims_deployment(deployment),
            claimed,
            "{deployment}"
        );
        assert!(any.claims_deployment(deployment), "{deployment}");
    }
}

/// The worker rotates through these selectors and the session gate asks `claims_deployment`,
/// which is defined over them, so the two cannot disagree.
#[test]
fn the_worker_claims_its_own_deployment_then_each_admitted_one() {
    let pinned = EngineConfig {
        compatible_deployments: vec!["build:old".into(), "build:older".into()],
        ..config()
    };
    assert_eq!(
        pinned
            .claimed_deployments()
            .map(Iterator::collect::<Vec<_>>),
        Some(vec!["dpl_test", "build:old", "build:older"])
    );
    let any = EngineConfig {
        claim_any_deployment: true,
        ..pinned
    };
    assert!(any.claimed_deployments().is_none());
}

#[tokio::test]
async fn compatible_worker_resumes_original_hooks_without_claiming_unlisted_or_leased_runs() {
    for fixture in fixtures().await {
        let calls = Arc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        let body_calls = calls.clone();
        registry.register_fn(workflow_id("adam", "compatible"), move |ctx, _input| {
            let calls = body_calls.clone();
            Box::pin(async move {
                ctx.step("prepare", json!({}), move |_step, _input| {
                    let calls = calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok(json!("prepared"))
                    }
                })
                .await?;
                let hook = ctx.create_hook(HookOptions {
                    token: Some(format!("compatible:{}", ctx.run_id())),
                    ..Default::default()
                });
                hook.get_conflict().await?;
                let first = hook.next().await?;
                ctx.step("answered", first.clone(), |_step, input| async move {
                    Ok(input)
                })
                .await?;
                let second = hook.next().await?;
                Ok(json!([first, second]))
            })
        });
        let old = Engine::new(
            fixture.store.clone(),
            registry.clone(),
            EngineConfig {
                deployment_id: "build:old".into(),
                ..config()
            },
        );
        let retained = old
            .start(
                &workflow_id("adam", "compatible"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        assert!(matches!(
            old.execute_once(retained.run_id()).await.unwrap(),
            ExecutionOutcome::Parked { .. }
        ));
        let before = fixture
            .store
            .list_events(retained.run_id(), 0, 100)
            .await
            .unwrap();
        let unlisted = old
            .start(
                &workflow_id("adam", "compatible"),
                json!({}),
                StartOptions {
                    deployment_id: Some("build:unlisted".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let leased = old
            .start(
                &workflow_id("adam", "compatible"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        fixture
            .store
            .claim_run(leased.run_id(), "foreign-worker", old.now(), 60_000)
            .await
            .unwrap()
            .unwrap();
        let upgraded = Engine::new(
            fixture.store.clone(),
            registry,
            EngineConfig {
                compatible_deployments: vec!["build:old".into()],
                ..config()
            },
        );
        assert!(!upgraded.config().claim_any_deployment);
        let current = upgraded
            .start(
                &workflow_id("adam", "compatible"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        let worker = upgraded.spawn_worker();
        let token = format!("compatible:{}", retained.run_id());
        upgraded.resume_hook(&token, json!("answer")).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let events = fixture
                    .store
                    .list_events(retained.run_id(), 0, 100)
                    .await
                    .unwrap();
                if events
                    .iter()
                    .filter(|e| e.event_type() == EventType::StepCompleted)
                    .count()
                    == 2
                    && calls.load(Ordering::SeqCst) == 2
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        worker.shutdown().await;
        upgraded
            .resume_hook(&token, json!("later answer"))
            .await
            .unwrap();
        let worker = upgraded.spawn_worker();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if retained.status().await.unwrap() == RunStatus::Completed {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        worker.shutdown().await;
        assert_eq!(
            retained.return_value().await.unwrap(),
            json!(["answer", "later answer"])
        );
        let run = fixture.store.get_run(retained.run_id()).await.unwrap();
        assert_eq!(run.deployment_id, "build:old");
        let after = fixture
            .store
            .list_events(retained.run_id(), 0, 100)
            .await
            .unwrap();
        assert_eq!(&after[..before.len()], before.as_slice());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "completed prepare must stay memoized"
        );
        assert_eq!(unlisted.status().await.unwrap(), RunStatus::Pending);
        assert_eq!(leased.status().await.unwrap(), RunStatus::Pending);
        assert_eq!(current.status().await.unwrap(), RunStatus::Running);
    }
}

#[tokio::test]
async fn deployment_claim_is_not_starved_by_an_unlisted_backlog() {
    for fixture in fixtures().await {
        let engine = engine(fixture.store.clone(), WorkflowRegistry::new());
        let mut unlisted = Vec::new();
        for _ in 0..8 {
            unlisted.push(
                engine
                    .start(
                        "workflow//adam//backlog",
                        json!({}),
                        StartOptions {
                            deployment_id: Some("build:unlisted".into()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap(),
            );
        }
        let admitted = engine
            .start(
                "workflow//adam//backlog",
                json!({}),
                StartOptions {
                    deployment_id: Some("build:admitted".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let leases = fixture
            .store
            .claim_due_runs(
                "compatible-worker",
                Some("build:admitted"),
                engine.now(),
                5_000,
                1,
            )
            .await
            .unwrap();
        assert_eq!(leases.len(), 1, "{}", fixture.name);
        assert_eq!(leases[0].run_id, admitted.run_id());
        for run in unlisted {
            assert_eq!(run.status().await.unwrap(), RunStatus::Pending);
            assert!(
                fixture
                    .store
                    .claim_run(run.run_id(), "original-worker", engine.now(), 5_000)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }
}

#[tokio::test]
async fn crash_injection_at_every_append_yields_exactly_one_terminal_outcome() {
    for fixture in fixtures().await {
        let step_runs = Arc::new(AtomicUsize::new(0));
        let make_registry = |step_runs: Arc<AtomicUsize>| {
            let registry = WorkflowRegistry::new();
            registry.register_fn(workflow_id("adam", "chaos"), move |ctx, _input| {
                let step_runs = step_runs.clone();
                Box::pin(async move {
                    let a = ctx
                        .step("a", json!(1), {
                            let step_runs = step_runs.clone();
                            move |_s, input| {
                                let step_runs = step_runs.clone();
                                async move {
                                    step_runs.fetch_add(1, Ordering::SeqCst);
                                    Ok(json!(input.as_i64().unwrap() + 1))
                                }
                            }
                        })
                        .await?;
                    ctx.sleep(chrono::Duration::milliseconds(1)).await?;
                    let b = ctx
                        .step("b", a, |_s, input| async move {
                            Ok(json!(input.as_i64().unwrap() * 10))
                        })
                        .await?;
                    ctx.set_attributes(
                        vec![AttributeChange {
                            key: "b".into(),
                            value: Some(b.to_string()),
                        }],
                        false,
                    )
                    .await?;
                    Ok(json!({"b": b}))
                })
            });
            registry
        };
        // Measure the append count of a clean run.
        let probe = Arc::new(ChaosStore::new(
            fixture.store.clone(),
            usize::MAX,
            ChaosMode::AfterCommit,
        ));
        let engine = Engine::new(probe.clone(), make_registry(step_runs.clone()), config());
        let run = engine
            .start(
                &workflow_id("adam", "chaos"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(run.return_value().await.unwrap(), json!({"b": 20}));
        let total_appends = probe.calls();
        assert!(total_appends >= 10, "{}: {total_appends}", fixture.name);

        for fail_at in 1..=total_appends {
            for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
                let chaos = Arc::new(ChaosStore::new(fixture.store.clone(), fail_at, mode));
                let engine = Engine::new(chaos.clone(), make_registry(step_runs.clone()), config());
                let started = engine
                    .start(
                        &workflow_id("adam", "chaos"),
                        json!({}),
                        StartOptions::default(),
                    )
                    .await;
                let run_id = match started {
                    Ok(run) => run.run_id().to_string(),
                    Err(_) => {
                        assert_eq!(
                            fail_at, 1,
                            "{}: only the first append can fail the start",
                            fixture.name
                        );
                        continue;
                    }
                };
                // Drive until the injected failure surfaces or the run ends; then recover.
                let _ = engine.drive(&run_id).await;
                chaos.disarm();
                let mut outcome = engine.drive(&run_id).await.unwrap();
                for _ in 0..5 {
                    if matches!(outcome, ExecutionOutcome::Terminal(_)) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    outcome = engine.drive(&run_id).await.unwrap();
                }
                assert_eq!(
                    outcome,
                    ExecutionOutcome::Terminal(RunStatus::Completed),
                    "{} fail_at={fail_at} {mode:?}",
                    fixture.name
                );
                let run = engine.get_run(&run_id).get().await.unwrap();
                assert_eq!(
                    run.output,
                    Some(json!({"b": 20})),
                    "{} fail_at={fail_at} {mode:?}",
                    fixture.name
                );
                assert_eq!(run.attributes.get("b").map(String::as_str), Some("20"));
                let events = load_all_events(fixture.store.as_ref(), &run_id)
                    .await
                    .unwrap();
                let terminal = events
                    .iter()
                    .filter(|e| e.event_type().is_terminal_run_event())
                    .count();
                assert_eq!(
                    terminal,
                    1,
                    "{} fail_at={fail_at} {mode:?}: {:?}",
                    fixture.name,
                    event_types(&events)
                );
                // The armed append was always reached, and it failed at most once. An
                // `AfterCommit` failure can go unobserved: when the armed append is a step task's
                // `step_completed`, the store notice for the committed event can reach the
                // executor before the task resumes, and the executor then (correctly) aborts the
                // settled step's task, dropping the chaos wrapper before it records the lost ack.
                // Whether that happens depends on scheduling (it shows up under CPU contention),
                // so the count is only pinned where it is deterministic: a `BeforeCommit` failure
                // is recorded before the inner store is touched.
                assert!(
                    chaos.calls() >= fail_at,
                    "{} fail_at={fail_at} {mode:?}: armed append never reached ({} calls)",
                    fixture.name,
                    chaos.calls()
                );
                match mode {
                    ChaosMode::BeforeCommit => assert_eq!(
                        chaos.failures(),
                        1,
                        "{} fail_at={fail_at} {mode:?}",
                        fixture.name
                    ),
                    ChaosMode::AfterCommit => assert!(
                        chaos.failures() <= 1,
                        "{} fail_at={fail_at} {mode:?}",
                        fixture.name
                    ),
                }
                // Slots stay dense.
                assert_eq!(
                    events.iter().map(|e| e.slot).collect::<Vec<_>>(),
                    (1..=events.len() as u64).collect::<Vec<_>>()
                );
            }
        }
    }
}

#[tokio::test]
async fn replay_divergence_fails_the_run() {
    for fixture in fixtures().await {
        let generation = Arc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        let seen = generation.clone();
        registry.register_fn(workflow_id("adam", "diverging"), move |ctx, _input| {
            let seen = seen.clone();
            Box::pin(async move {
                let name = format!("step-{}", seen.fetch_add(1, Ordering::SeqCst));
                ctx.step(&name, json!({}), |_s, _i| async move { Ok(json!(1)) })
                    .await?;
                let hook = ctx.create_hook(HookOptions {
                    token: Some("div".into()),
                    ..Default::default()
                });
                hook.next().await?;
                Ok(json!("done"))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "diverging"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            engine.execute_once(run.run_id()).await.unwrap(),
            ExecutionOutcome::Parked { wake_at: None }
        );
        engine.resume_hook("div", json!(1)).await.unwrap();
        assert_eq!(
            engine.execute_once(run.run_id()).await.unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Failed)
        );
        let failed = run.get().await.unwrap();
        assert_eq!(
            failed.error_code.as_deref(),
            Some("REPLAY_DIVERGENCE"),
            "{}",
            fixture.name
        );
        assert!(
            failed
                .error
                .unwrap()
                .message
                .contains("belongs to \"step-0\"")
        );
    }
}

/// A body whose order changed behind a mark replays each history in the order it was written in.
#[tokio::test]
async fn an_order_mark_keeps_the_order_history_was_written_in() {
    fn reordered() -> WorkflowRegistry {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "reordered"), |ctx, _input| {
            Box::pin(async move {
                let ready = ctx.create_hook(HookOptions {
                    token: Some("ready".into()),
                    ..Default::default()
                });
                ready.next().await?;
                let names = if let Some(mark) = ctx.order_mark("second-first") {
                    mark.await?;
                    ["second", "first"]
                } else {
                    ["first", "second"]
                };
                for name in names {
                    ctx.step(name, json!({}), |_s, _i| async move { Ok(json!(1)) })
                        .await?;
                }
                let done = ctx.create_hook(HookOptions {
                    token: Some("done".into()),
                    ..Default::default()
                });
                done.next().await?;
                Ok(json!(names))
            })
        });
        registry
    }
    // The build that writes up to the first hook, and the one that writes behind it.
    for (earlier_start, earlier_steps, expected) in [
        (true, true, json!(["first", "second"])),
        (true, false, json!(["second", "first"])),
        (false, false, json!(["second", "first"])),
    ] {
        for fixture in fixtures().await {
            let build = |earlier: bool| {
                let engine = engine(fixture.store.clone(), reordered());
                if earlier {
                    write_earlier_order(&engine);
                }
                engine
            };
            let parked = ExecutionOutcome::Parked { wake_at: None };
            let first = build(earlier_start);
            let run = first
                .start(
                    &workflow_id("adam", "reordered"),
                    json!({}),
                    StartOptions::default(),
                )
                .await
                .unwrap();
            assert_eq!(first.execute_once(run.run_id()).await.unwrap(), parked);
            let second = build(earlier_steps);
            second.resume_hook("ready", json!(1)).await.unwrap();
            assert_eq!(second.execute_once(run.run_id()).await.unwrap(), parked);
            let updated = build(false);
            updated.resume_hook("done", json!(1)).await.unwrap();
            assert_eq!(
                updated.execute_once(run.run_id()).await.unwrap(),
                ExecutionOutcome::Terminal(RunStatus::Completed),
                "{}: {expected}",
                fixture.name
            );
            assert_eq!(
                run.get().await.unwrap().output,
                Some(expected.clone()),
                "{}",
                fixture.name
            );
        }
    }
}

#[tokio::test]
async fn unregistered_workflows_and_non_durable_waits_fail_loudly() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "stuck"), |_ctx, _input| {
            Box::pin(async move {
                std::future::pending::<()>().await;
                Ok(json!(0))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let missing = engine
            .start(
                &workflow_id("adam", "nope"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            engine.execute_once(missing.run_id()).await.unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Failed)
        );
        assert_eq!(
            missing.get().await.unwrap().error_code.as_deref(),
            Some("WORKFLOW_NOT_REGISTERED")
        );

        let stuck = engine
            .start(
                &workflow_id("adam", "stuck"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            engine.execute_once(stuck.run_id()).await.unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Failed),
            "{}",
            fixture.name
        );
        assert!(
            stuck
                .get()
                .await
                .unwrap()
                .error
                .unwrap()
                .message
                .contains("without a pending durable operation")
        );
    }
}

#[tokio::test]
async fn resume_ids_deduplicate_repeated_deliveries() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "dedup"), |ctx, _input| {
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some("dedup".into()),
                    ..Default::default()
                });
                let first = hook.next().await?;
                let second = hook.next().await?;
                Ok(json!([first, second]))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "dedup"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();
        let a = engine
            .resume_hook_with_id("dedup", json!("one"), Some("resume-1".into()))
            .await
            .unwrap();
        let a_again = engine
            .resume_hook_with_id("dedup", json!("one"), Some("resume-1".into()))
            .await
            .unwrap();
        assert_eq!(a.event.slot, a_again.event.slot, "{}", fixture.name);
        // The generic token API deliberately retains historical first-write-wins semantics.
        let changed = engine
            .resume_hook_with_id("dedup", json!("changed"), Some("resume-1".into()))
            .await
            .unwrap();
        assert_eq!(changed.event, a.event, "{}", fixture.name);
        engine
            .resume_hook_with_id("dedup", json!("two"), Some("resume-2".into()))
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(run.return_value().await.unwrap(), json!(["one", "two"]));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guarded_resume_ids_atomically_acknowledge_one_exact_delivery() {
    for fixture in fixtures().await {
        let engine = engine(fixture.store.clone(), WorkflowRegistry::new());
        let run = engine
            .start(
                "guarded-owner",
                json!(null),
                atomic_start_options("guarded-owner", "guarded-address"),
            )
            .await
            .unwrap();
        let hook_id = start_hook_id(run.run_id());
        let payload = json!({"text":"same message", "auth":{"principal":{"id":"alice"}}});
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut contenders = Vec::new();
        for _ in 0..8 {
            let engine = engine.clone();
            let barrier = barrier.clone();
            let hook_id = hook_id.clone();
            let payload = payload.clone();
            contenders.push(tokio::spawn(async move {
                barrier.wait().await;
                engine
                    .resume_hook_by_id_for_purpose_with_id(
                        "guarded-owner",
                        &hook_id,
                        "guarded-address",
                        payload,
                        HookPurpose::SessionInbox,
                        Some("guarded-delivery".into()),
                    )
                    .await
                    .unwrap()
            }));
        }
        let mut receipts = Vec::new();
        for contender in contenders {
            receipts.push(contender.await.unwrap());
        }
        let first = &receipts[0];
        for receipt in &receipts {
            assert_eq!(receipt.event, first.event, "{}", fixture.name);
            assert_eq!(receipt.hook_id, hook_id, "{}", fixture.name);
            assert_eq!(receipt.metadata, Some(json!({"sessionId":"guarded-owner"})));
        }
        let after_repeat = fixture
            .store
            .list_events(run.run_id(), 0, 100)
            .await
            .unwrap();
        assert_eq!(
            after_repeat
                .iter()
                .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
                .count(),
            1,
            "{}",
            fixture.name
        );

        let mut distinct = Vec::new();
        for resume_id in [Some("another-id".into()), None, None] {
            distinct.push(
                engine
                    .resume_hook_by_id_for_purpose_with_id(
                        run.run_id(),
                        &hook_id,
                        "guarded-address",
                        payload.clone(),
                        HookPurpose::SessionInbox,
                        resume_id,
                    )
                    .await
                    .unwrap()
                    .event,
            );
        }
        let mut slots = std::collections::BTreeSet::from([first.event.slot]);
        for event in distinct {
            assert!(slots.insert(event.slot), "{}", fixture.name);
        }
        let events = fixture
            .store
            .list_events(run.run_id(), 0, 100)
            .await
            .unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
                .count(),
            4,
            "{}",
            fixture.name
        );
    }
}

/// A store paired with the [`ManualClock`] driving both its `retention_expires_at` stamping and
/// (via [`Engine::with_clock`]) the sweeper's own notion of "now" -- the two have to agree for a
/// deterministic test, so `fixtures()`'s default `SystemClock` stores are no use here.
struct ClockFixture {
    name: &'static str,
    store: Arc<dyn WorldStore>,
    clock: Arc<ManualClock>,
    _tempdir: Option<tempfile::TempDir>,
}

async fn clock_fixtures(
    start: DateTime<Utc>,
    retention_ttl: chrono::Duration,
) -> Vec<ClockFixture> {
    let tempdir = tempfile::tempdir().unwrap();
    let sqlite_clock = Arc::new(ManualClock::new(start));
    let sqlite = SqliteStore::open(tempdir.path().join("world.db"))
        .await
        .unwrap()
        .with_clock(sqlite_clock.clone())
        .with_retention_ttl(retention_ttl);
    let memory_clock = Arc::new(ManualClock::new(start));
    let memory = MemoryStore::with_clock(memory_clock.clone()).with_retention_ttl(retention_ttl);
    vec![
        ClockFixture {
            name: "memory",
            store: Arc::new(memory),
            clock: memory_clock,
            _tempdir: None,
        },
        ClockFixture {
            name: "sqlite",
            store: Arc::new(sqlite),
            clock: sqlite_clock,
            _tempdir: Some(tempdir),
        },
    ]
}

#[tokio::test]
async fn retention_sweep_purges_runs_only_once_their_ttl_elapses() {
    let ttl = chrono::Duration::milliseconds(50);
    for fixture in clock_fixtures(Utc::now(), ttl).await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "swept"), |_ctx, _input| {
            Box::pin(async move { Ok(json!("done")) })
        });
        let engine = Engine::with_clock(
            fixture.store.clone(),
            registry,
            config(),
            fixture.clock.clone(),
        );
        let run = engine
            .start(
                &workflow_id("adam", "swept"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        let completed = run.get().await.unwrap();
        assert_eq!(completed.status, RunStatus::Completed, "{}", fixture.name);
        assert!(
            completed.retention_expires_at.is_some(),
            "{}: a terminal, non-zero-retention run is stamped with a sweep deadline",
            fixture.name
        );

        // Not due yet: the sweep leaves it alone.
        assert_eq!(
            engine.sweep_once(10).await.unwrap(),
            0,
            "{}: ttl has not elapsed",
            fixture.name
        );
        assert!(run.get().await.is_ok(), "{}", fixture.name);

        // Past the ttl: one sweep purges it...
        fixture
            .clock
            .advance(ttl + chrono::Duration::milliseconds(10));
        assert_eq!(
            engine.sweep_once(10).await.unwrap(),
            1,
            "{}: ttl has elapsed",
            fixture.name
        );
        assert!(
            matches!(run.get().await, Err(WorldError::RunExpired(_))),
            "{}",
            fixture.name
        );
        assert!(matches!(
            fixture.store.list_events(run.run_id(), 0, 10).await,
            Err(WorldError::RunExpired(_))
        ));
        // ...and purge_run is idempotent, so sweeping again finds nothing left to do.
        assert_eq!(
            engine.sweep_once(10).await.unwrap(),
            0,
            "{}: already purged",
            fixture.name
        );
    }
}

#[tokio::test]
async fn zero_retention_runs_never_appear_in_the_retention_sweep() {
    // `RunRetention::Zero` runs are purged synchronously at completion (see
    // `executor::Executor::finish`); they must never surface from `list_retention_due` too, or a
    // sweeper racing the synchronous purge could double-purge (harmless, since `purge_run` is
    // idempotent, but it would mean the store is handing out ids for runs that no longer exist).
    for fixture in clock_fixtures(Utc::now(), chrono::Duration::milliseconds(1)).await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "zero"), |_ctx, _input| {
            Box::pin(async move { Ok(json!("done")) })
        });
        let engine = Engine::with_clock(
            fixture.store.clone(),
            registry,
            config(),
            fixture.clock.clone(),
        );
        let run = engine
            .start(
                &workflow_id("adam", "zero"),
                json!({}),
                StartOptions {
                    retention: Some(RunRetention::Zero),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        fixture.clock.advance(chrono::Duration::seconds(1));
        assert_eq!(
            engine.sweep_once(10).await.unwrap(),
            0,
            "{}: already purged synchronously at completion",
            fixture.name
        );
    }
}

#[tokio::test]
async fn worker_shutdown_is_cooperative_not_an_abort() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "slow"), |ctx, _input| {
            Box::pin(async move {
                let out = ctx
                    .step("slow", json!(1), |_s, input| async move {
                        // Long enough that the test's shutdown() call always lands mid-attempt.
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        Ok(json!(input.as_i64().unwrap() + 1))
                    })
                    .await?;
                Ok(json!({"out": out}))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let worker = engine.spawn_worker();
        let run = engine
            .start(
                &workflow_id("adam", "slow"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        // Wait until the worker is genuinely mid-step (a `step_started` event landed), not just
        // about to claim the run.
        let mut started = false;
        for _ in 0..200 {
            let events = load_all_events(fixture.store.as_ref(), run.run_id())
                .await
                .unwrap();
            if events
                .iter()
                .any(|e| e.event_type() == EventType::StepStarted)
            {
                started = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(started, "{}: step never started", fixture.name);

        let shutdown_started = tokio::time::Instant::now();
        worker.shutdown().await;
        let elapsed = shutdown_started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "{}: cooperative shutdown must not block on the 5s step, took {elapsed:?}",
            fixture.name
        );

        // Cooperative, not an abort: the run is still mid-flight (the step never completed)...
        let snapshot = run.get().await.unwrap();
        assert_ne!(snapshot.status, RunStatus::Completed, "{}", fixture.name);
        // ...but its lease was released at the step boundary, so another worker can claim it
        // right away instead of waiting out the dead worker's full lease TTL.
        let reclaimed = fixture
            .store
            .claim_run(run.run_id(), "w2", engine.now(), 5_000)
            .await
            .unwrap();
        assert!(
            reclaimed.is_some(),
            "{}: lease should be free after a cooperative shutdown",
            fixture.name
        );
    }
}

/// Two workers sharing one store, driven through a [`ChaosStore`] that injects one failure
/// somewhere in the combined append traffic of many concurrent runs. Verifies the multi-worker
/// leasing contract: every run reaches exactly one terminal outcome, every step's journal shows
/// exactly one completion (however many at-least-once retries it took), and -- checked directly
/// with a live in-process guard around every step body, not inferred after the fact -- no two
/// workers are ever executing the same run's step at the same time. `MemoryStore` is excluded:
/// two `Worker`s over one `Arc<MemoryStore>` only exercise the same in-process lease code path
/// `SqliteStore` does with real cross-connection contention, so it adds nothing here.
#[tokio::test]
async fn two_workers_share_one_store_without_double_executing_a_run() {
    let fixtures: Vec<Fixture> = fixtures()
        .await
        .into_iter()
        .filter(|f| f.name != "memory")
        .collect();
    for fixture in fixtures {
        let runs_n: i64 = 16;
        // Guards the "no two workers execute the same run's step concurrently" property directly:
        // every step body attempt inserts its run id on entry and removes it on exit, and any
        // attempt that finds its own run id already present proves an overlap actually happened
        // (as opposed to inferring it never happened from the journal alone).
        let concurrent_runs: Arc<Mutex<std::collections::HashSet<String>>> =
            Arc::new(Mutex::new(std::collections::HashSet::new()));
        let overlaps = Arc::new(AtomicUsize::new(0));
        let make_registry = |concurrent_runs: Arc<Mutex<std::collections::HashSet<String>>>,
                             overlaps: Arc<AtomicUsize>| {
            let registry = WorkflowRegistry::new();
            registry.register_fn(workflow_id("adam", "shared"), move |ctx, input| {
                let concurrent_runs_a = concurrent_runs.clone();
                let overlaps_a = overlaps.clone();
                let concurrent_runs_b = concurrent_runs.clone();
                let overlaps_b = overlaps.clone();
                Box::pin(async move {
                    let a = ctx
                        .step("a", input["n"].clone(), move |step, input| {
                            let concurrent_runs = concurrent_runs_a.clone();
                            let overlaps = overlaps_a.clone();
                            async move {
                                if !concurrent_runs.lock().unwrap().insert(step.run_id.clone()) {
                                    overlaps.fetch_add(1, Ordering::SeqCst);
                                }
                                // Widen the race window so a real overlap would actually be caught.
                                tokio::time::sleep(Duration::from_millis(5)).await;
                                concurrent_runs.lock().unwrap().remove(&step.run_id);
                                Ok(json!(input.as_i64().unwrap() + 1))
                            }
                        })
                        .await?;
                    ctx.sleep(chrono::Duration::milliseconds(1)).await?;
                    let b = ctx
                        .step("b", a, move |step, input| {
                            let concurrent_runs = concurrent_runs_b.clone();
                            let overlaps = overlaps_b.clone();
                            async move {
                                if !concurrent_runs.lock().unwrap().insert(step.run_id.clone()) {
                                    overlaps.fetch_add(1, Ordering::SeqCst);
                                }
                                tokio::time::sleep(Duration::from_millis(5)).await;
                                concurrent_runs.lock().unwrap().remove(&step.run_id);
                                Ok(json!(input.as_i64().unwrap() * 10))
                            }
                        })
                        .await?;
                    Ok(json!({"b": b}))
                })
            });
            registry
        };
        // A single injected failure somewhere in the combined append traffic from both workers
        // across all `runs_n` runs, exercising the same at-least-once retry path
        // `crash_injection_at_every_append_yields_exactly_one_terminal_outcome` proves exhaustively
        // for one run and one worker, but now with two real workers racing `claim_due_runs`
        // against each other instead of one sequential `drive`.
        // Seed all runs through a plain (un-chaosed) engine first: chaos targets execution-time
        // resilience under two-worker concurrency here, and `start()`'s own vulnerability to a
        // chaos-injected failure is already covered exhaustively (every append, both failure
        // modes) by `crash_injection_at_every_append_yields_exactly_one_terminal_outcome`.
        let seed_engine = Engine::new(
            fixture.store.clone(),
            make_registry(concurrent_runs.clone(), overlaps.clone()),
            config(),
        );
        let mut runs = Vec::new();
        for i in 0..runs_n {
            let run = seed_engine
                .start(
                    &workflow_id("adam", "shared"),
                    json!({"n": i}),
                    StartOptions::default(),
                )
                .await
                .unwrap();
            runs.push((run, i));
        }
        let chaos = Arc::new(ChaosStore::new(
            fixture.store.clone(),
            7,
            ChaosMode::AfterCommit,
        ));
        let engine_a = Engine::new(
            chaos.clone(),
            make_registry(concurrent_runs.clone(), overlaps.clone()),
            config(),
        );
        let engine_b = Engine::new(
            chaos.clone(),
            make_registry(concurrent_runs.clone(), overlaps.clone()),
            config(),
        );
        let worker_a = engine_a.spawn_worker();
        let worker_b = engine_b.spawn_worker();

        for (run, _) in &runs {
            let final_run = run
                .wait_for_terminal(Duration::from_secs(30))
                .await
                .unwrap();
            assert!(
                final_run.is_terminal(),
                "{}: run {} never reached a terminal state",
                fixture.name,
                run.run_id()
            );
        }
        worker_a.stop();
        worker_b.stop();
        worker_a.shutdown().await;
        worker_b.shutdown().await;
        chaos.disarm();

        assert_eq!(
            overlaps.load(Ordering::SeqCst),
            0,
            "{}: a step body ran concurrently with another attempt of the same run",
            fixture.name
        );
        for (run, i) in &runs {
            let run_id = run.run_id();
            let final_run = fixture.store.get_run(run_id).await.unwrap();
            assert_eq!(
                final_run.status,
                RunStatus::Completed,
                "{} {run_id}: {:?}",
                fixture.name,
                final_run.error
            );
            assert_eq!(final_run.output, Some(json!({"b": (i + 1) * 10})));
            let events = load_all_events(fixture.store.as_ref(), run_id)
                .await
                .unwrap();
            let terminal = events
                .iter()
                .filter(|e| e.event_type().is_terminal_run_event())
                .count();
            assert_eq!(
                terminal,
                1,
                "{} {run_id}: exactly one terminal event, got {:?}",
                fixture.name,
                event_types(&events)
            );
            for correlation_prefix in ["a", "b"] {
                let completions = events
                    .iter()
                    .filter(|e| {
                        e.event_type() == EventType::StepCompleted
                            && matches!(&e.data, EventData::StepCompleted { step_name: Some(n), .. } if n.as_str() == correlation_prefix)
                    })
                    .count();
                assert_eq!(
                    completions, 1,
                    "{} {run_id} step {correlation_prefix}: exactly one completion in the journal",
                    fixture.name
                );
            }
        }
    }
}

/// A resume "nested" inside another still-in-flight resume must not deadlock: eve's workflow
/// runtime lets a hook resume enqueue another resume, and adam's `Engine::resume_hook_with_id`
/// must tolerate the same shape — a child session's own inbox hook being resumed while a parent's
/// hook resume for a *different* run is still in flight (`agent-cancellation/generated-program-
/// child-hitl` hits this: answering the parent's proxied `ask_question` resumes the child
/// session's inbox hook while the parent's own resume of its proxy hook has not returned yet).
///
/// This drives many runs' hooks through concurrent, overlapping `resume_hook` calls on one
/// engine/store and asserts every resume completes well inside a bound that a genuine deadlock
/// would blow through. Honesty check on this test: it passes both with and without
/// `SqliteStore::write_lock` (added alongside this test) in the plain 24-run shape below —
/// `SqliteStore`'s per-connection `BEGIN IMMEDIATE` racing only misbehaves under a load/timing
/// window this test does not reliably reproduce (the real eval hang it models reproduced live in
/// roughly 1 of every 15-30 runs, even after the `write_lock` change). It is kept as a real
/// concurrency regression guard for `resume_hook`, not as a proven deadlock reproduction.
#[tokio::test]
async fn concurrent_hook_resumes_across_many_runs_do_not_deadlock() {
    const RUN_COUNT: usize = 24;

    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "nested-resume"), move |ctx, input| {
            Box::pin(async move {
                let token = input
                    .get("token")
                    .and_then(|v| v.as_str())
                    .unwrap()
                    .to_string();
                let hook = ctx.create_hook(HookOptions {
                    token: Some(token),
                    ..Default::default()
                });
                let payload = hook.next().await?;
                Ok(payload)
            })
        });
        let engine = engine(fixture.store.clone(), registry);

        let mut run_ids = Vec::with_capacity(RUN_COUNT);
        for i in 0..RUN_COUNT {
            let token = format!("nested-resume-token-{i}");
            let run = engine
                .start(
                    &workflow_id("adam", "nested-resume"),
                    json!({ "token": token }),
                    StartOptions::default(),
                )
                .await
                .unwrap();
            // Park each run on its hook before racing the resumes below.
            engine.execute_once(run.run_id()).await.unwrap();
            run_ids.push((run.run_id().to_string(), token));
        }

        // Fire every resume concurrently: this is the "nested" shape — a resume for run N can
        // still be in flight (its `create_event` not yet committed) when a resume for run M
        // starts, exactly as answering a parent's proxied HITL request resumes the child
        // session's own hook while the parent's own resume of its proxy hook is still pending.
        let resumes = run_ids.iter().map(|(_, token)| {
            let engine = engine.clone();
            let token = token.clone();
            tokio::spawn(async move { engine.resume_hook(&token, json!("answer")).await })
        });

        let outcome =
            tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(resumes)).await;
        let results = outcome.unwrap_or_else(|_| {
            panic!(
                "{}: {RUN_COUNT} concurrent hook resumes did not all complete within 30s (deadlock)",
                fixture.name
            )
        });
        for (i, result) in results.into_iter().enumerate() {
            result
                .unwrap_or_else(|e| panic!("{}: resume task {i} panicked: {e}", fixture.name))
                .unwrap_or_else(|e| panic!("{}: resume {i} failed: {e}", fixture.name));
        }

        // Every run must actually have progressed past its hook.
        for (run_id, _) in &run_ids {
            engine.execute_once(run_id).await.unwrap();
            let run = fixture.store.get_run(run_id).await.unwrap();
            assert_eq!(
                run.status,
                RunStatus::Completed,
                "{} {run_id}: {:?}",
                fixture.name,
                run.error
            );
        }
    }
}

/// Fixtures for [`nested_resume_from_within_a_resumed_step_does_not_deadlock`]: `memory` plus a
/// `sqlite` store opened with a pool of exactly one connection, so any code path that (directly
/// or via a second, concurrently-scheduled task) needs a second pooled connection while already
/// holding one deadlocks deterministically instead of merely being slow. Kept separate from
/// [`fixtures`] (pool size 8) because forcing pool size 1 is a deadlock-detection tool, not
/// representative of how `SqliteStore` is actually configured.
async fn nested_fixtures() -> Vec<Fixture> {
    let tempdir = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open_with_pool_size(tempdir.path().join("world.db"), 1)
        .await
        .unwrap();
    vec![
        Fixture {
            name: "memory",
            store: Arc::new(MemoryStore::new()),
            _tempdir: None,
        },
        Fixture {
            name: "sqlite-pool1",
            store: Arc::new(sqlite),
            _tempdir: Some(tempdir),
        },
    ]
}

/// The real shape behind `agent-cancellation/generated-program-child-hitl`'s ~1-in-20 hang:
/// answering a parent run's own hook drives the parent, whose body runs a *step* (its own spawned
/// task, per `Executor`'s `JoinSet`) that itself calls `resume_hook` for a **different** run's
/// hook (the child session's inbox) before the parent's own resume has returned to its caller.
/// `resume_hook_with_id` -> `get_hook_by_token`/`create_event` must tolerate this nesting: a
/// resume for run B starting while a resume for run A (whose own drive spawned it) is still
/// in flight. Unlike `concurrent_hook_resumes_across_many_runs_do_not_deadlock` (flat, sibling
/// resumes only -- doesn't reliably reproduce), this drives many (parent, child) pairs where each
/// parent's *own* resume causes the nested child resume, and runs every pair concurrently so the
/// nesting genuinely overlaps across runs.
#[tokio::test]
async fn nested_resume_from_within_a_resumed_step_does_not_deadlock() {
    const PAIRS: usize = 16;

    for fixture in nested_fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "nested-child"), move |ctx, input| {
            Box::pin(async move {
                let token = input
                    .get("token")
                    .and_then(|v| v.as_str())
                    .unwrap()
                    .to_string();
                let hook = ctx.create_hook(HookOptions {
                    token: Some(token),
                    ..Default::default()
                });
                let payload = hook.next().await?;
                Ok(payload)
            })
        });
        registry.register_fn(workflow_id("adam", "nested-parent"), move |ctx, input| {
            Box::pin(async move {
                let parent_token = input
                    .get("parent_token")
                    .and_then(|v| v.as_str())
                    .unwrap()
                    .to_string();
                let child_token = input
                    .get("child_token")
                    .and_then(|v| v.as_str())
                    .unwrap()
                    .to_string();
                let hook = ctx.create_hook(HookOptions {
                    token: Some(parent_token),
                    ..Default::default()
                });
                let _payload = hook.next().await?;
                // The nested resume: this step is its own spawned task, executing concurrently
                // with the outer `resume_hook` call (for THIS run's own hook) that unparked the
                // body and is still returning to its caller.
                let result = ctx
                    .step("nested-resume", json!(null), move |step_ctx, _input| {
                        let child_token = child_token.clone();
                        async move {
                            step_ctx
                                .engine()
                                .resume_hook(&child_token, json!("nested-answer"))
                                .await
                                .map(|r| json!(r.event.slot))
                                .map_err(|e| StepError::from(e.to_string()))
                        }
                    })
                    .await?;
                Ok(result)
            })
        });
        let engine = engine(fixture.store.clone(), registry);

        let mut pairs = Vec::with_capacity(PAIRS);
        for i in 0..PAIRS {
            let child_token = format!("nested-child-token-{i}");
            let parent_token = format!("nested-parent-token-{i}");
            let child = engine
                .start(
                    &workflow_id("adam", "nested-child"),
                    json!({ "token": child_token }),
                    StartOptions::default(),
                )
                .await
                .unwrap();
            engine.execute_once(child.run_id()).await.unwrap();
            let parent = engine
                .start(
                    &workflow_id("adam", "nested-parent"),
                    json!({ "parent_token": parent_token, "child_token": child_token }),
                    StartOptions::default(),
                )
                .await
                .unwrap();
            engine.execute_once(parent.run_id()).await.unwrap();
            pairs.push((
                child.run_id().to_string(),
                parent.run_id().to_string(),
                parent_token,
            ));
        }

        // Resume + fully drive every parent concurrently: each parent's own resume is still
        // in flight (its `create_event` may not have returned to `resume_hook`'s caller) when
        // its spawned step fires the nested child resume, and this happens for all PAIRS runs
        // at once so the nesting overlaps across runs on one engine/store.
        let tasks = pairs.iter().map(|(_, parent_id, parent_token)| {
            let engine = engine.clone();
            let parent_id = parent_id.clone();
            let parent_token = parent_token.clone();
            tokio::spawn(async move {
                engine.resume_hook(&parent_token, json!("go")).await?;
                engine.drive(&parent_id).await
            })
        });

        let outcome =
            tokio::time::timeout(Duration::from_secs(20), futures::future::join_all(tasks)).await;
        let results = outcome.unwrap_or_else(|_| {
            panic!(
                "{}: {PAIRS} nested (parent resume -> spawned step -> child resume) pairs did not \
                 all complete within 20s (deadlock)",
                fixture.name
            )
        });
        for (i, result) in results.into_iter().enumerate() {
            let outcome = result
                .unwrap_or_else(|e| panic!("{}: pair {i} panicked: {e}", fixture.name))
                .unwrap_or_else(|e| panic!("{}: pair {i} drive failed: {e}", fixture.name));
            assert_eq!(
                outcome,
                ExecutionOutcome::Terminal(RunStatus::Completed),
                "{} pair {i}",
                fixture.name
            );
        }

        // The nested child resumes landed; driving each child to completion confirms it.
        for (child_id, _, _) in &pairs {
            let outcome = engine.drive(child_id).await.unwrap();
            assert_eq!(
                outcome,
                ExecutionOutcome::Terminal(RunStatus::Completed),
                "{} child {child_id}",
                fixture.name
            );
        }
    }
}

/// A step composed inside another step's body (eve's `"use step"` composition: the step bundle
/// strips the directive, so the nested call is a plain function call) runs inline and is never
/// journaled. Journaling it registered ops the replayed body never re-registers, so a parent
/// that parked mid-flight failed on replay with "Replay could not consume event: step_created".
#[tokio::test]
async fn a_step_composed_inside_a_step_runs_inline_and_replays_after_parking() {
    for fixture in fixtures().await {
        let inner_runs = Arc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        let counter = inner_runs.clone();
        registry.register_fn(workflow_id("adam", "composed"), move |ctx, _input| {
            let counter = counter.clone();
            Box::pin(async move {
                let nested_ctx = ctx.clone();
                let outer = ctx
                    .step("outer", json!({}), move |_step, _input| {
                        let nested_ctx = nested_ctx.clone();
                        let counter = counter.clone();
                        async move {
                            nested_ctx
                                .sleep(chrono::Duration::milliseconds(1))
                                .await
                                .map_err(|error| StepError::failed(error.to_string()))?;
                            let inner = nested_ctx
                                .step("inner", json!({"n": 1}), move |step, input| {
                                    let counter = counter.clone();
                                    async move {
                                        counter.fetch_add(1, Ordering::SeqCst);
                                        Ok(json!({"n": input["n"], "enclosing": step.step_name}))
                                    }
                                })
                                .await
                                .map_err(|error| StepError::failed(error.to_string()))?;
                            Ok(json!({"inner": inner}))
                        }
                    })
                    .await?;
                let hook = ctx.create_hook(HookOptions {
                    token: Some("composed-token".into()),
                    ..Default::default()
                });
                let payload = hook.next().await?;
                Ok(json!({"outer": outer, "payload": payload}))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "composed"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        let outcome = engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Parked { wake_at: None },
            "{}",
            fixture.name
        );
        engine
            .resume_hook("composed-token", json!("resumed"))
            .await
            .unwrap();
        // The parked parent replays from its log: `outer`'s result is memoized, and no journaled
        // op for the nested step or sleep is waiting to be consumed.
        let outcome = engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Terminal(RunStatus::Completed),
            "{}",
            fixture.name
        );
        assert_eq!(inner_runs.load(Ordering::SeqCst), 1);
        // The inline step inherits the enclosing step's identity.
        assert_eq!(
            run.return_value().await.unwrap(),
            json!({"outer": {"inner": {"n": 1, "enclosing": "outer"}}, "payload": "resumed"})
        );
        let events = load_all_events(fixture.store.as_ref(), run.run_id())
            .await
            .unwrap();
        let created: Vec<&'static str> = events
            .iter()
            .map(|e| e.event_type().as_str())
            .filter(|kind| kind.ends_with("_created"))
            .collect();
        assert_eq!(created, vec!["run_created", "step_created", "hook_created"]);
    }
}

/// `create_hook` and `set_attributes` called from inside a step body get the workflow SDK's
/// step-mode semantics, like #77's nested steps and sleeps: `createHook()` fails ("can only be
/// called inside a workflow function") and `setAttributes` writes the run's attributes directly
/// (eve's `__builtin_set_attributes` -> `world.runs.experimentalSetAttributes`). Neither is
/// journaled, so a parent that parks after the step replays without divergence.
#[tokio::test]
async fn hooks_and_attributes_inside_a_step_are_not_journaled_and_replay_after_parking() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn(workflow_id("adam", "step-mode"), move |ctx, _input| {
            Box::pin(async move {
                let nested_ctx = ctx.clone();
                let outer = ctx
                    .step("outer", json!({}), move |_step, _input| {
                        let nested_ctx = nested_ctx.clone();
                        async move {
                            nested_ctx
                                .set_attributes(
                                    vec![AttributeChange {
                                        key: "phase".into(),
                                        value: Some("inside-step".into()),
                                    }],
                                    false,
                                )
                                .await
                                .map_err(|error| StepError::failed(error.to_string()))?;
                            let hook = nested_ctx.create_hook(HookOptions {
                                token: Some("step-mode-token".into()),
                                ..Default::default()
                            });
                            let conflict = hook.get_conflict().await.map_err(|e| e.to_string());
                            let next = hook.next().await.map_err(|e| e.to_string());
                            hook.dispose();
                            Ok(json!({
                                "conflict": conflict.err(),
                                "next": next.err(),
                            }))
                        }
                    })
                    .await?;
                let hook = ctx.create_hook(HookOptions {
                    token: Some("step-mode-body-token".into()),
                    ..Default::default()
                });
                let payload = hook.next().await?;
                Ok(json!({"outer": outer, "payload": payload}))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let run = engine
            .start(
                &workflow_id("adam", "step-mode"),
                json!({}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        let outcome = engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Parked { wake_at: None },
            "{}",
            fixture.name
        );
        // The step-mode write landed on the run itself.
        let parked = fixture.store.get_run(run.run_id()).await.unwrap();
        assert_eq!(
            parked.attributes.get("phase").map(String::as_str),
            Some("inside-step"),
            "{}",
            fixture.name
        );
        engine
            .resume_hook("step-mode-body-token", json!("resumed"))
            .await
            .unwrap();
        // The parked parent replays from its log: `outer`'s result is memoized, and no journaled
        // op for the step-mode hook or attribute write is waiting to be consumed.
        let outcome = engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(
            outcome,
            ExecutionOutcome::Terminal(RunStatus::Completed),
            "{}",
            fixture.name
        );
        let error = "`createHook()` can only be called inside a workflow function";
        let returned = run.return_value().await.unwrap();
        assert!(
            returned["outer"]["conflict"]
                .as_str()
                .is_some_and(|message| message.contains(error)),
            "{returned}"
        );
        assert!(
            returned["outer"]["next"]
                .as_str()
                .is_some_and(|message| message.contains(error)),
            "{returned}"
        );
        assert_eq!(returned["payload"], json!("resumed"));
        let events = load_all_events(fixture.store.as_ref(), run.run_id())
            .await
            .unwrap();
        let journaled: Vec<&'static str> = events
            .iter()
            .map(|e| e.event_type().as_str())
            .filter(|kind| kind.ends_with("_created") || *kind == "attr_set")
            .collect();
        assert_eq!(
            journaled,
            vec!["run_created", "step_created", "hook_created"],
            "{}",
            fixture.name
        );
    }
}

async fn assert_no_start_artifacts(store: &dyn WorldStore, run_id: &str) {
    assert!(matches!(
        store.get_run(run_id).await,
        Err(WorldError::RunNotFound(_))
    ));
    assert!(matches!(
        store.list_events(run_id, 0, 100).await,
        Err(WorldError::RunNotFound(_))
    ));
    match store.list_hooks(run_id).await {
        Ok(hooks) => assert!(hooks.is_empty()),
        Err(WorldError::RunNotFound(_)) => {}
        Err(error) => panic!("unexpected hook read failure: {error}"),
    }
    assert!(store.list_streams(run_id).await.unwrap().is_empty());
}

fn atomic_start_options(run_id: &str, token: &str) -> StartOptions {
    StartOptions {
        run_id: Some(run_id.into()),
        start_hook: Some(StartHook {
            token: token.into(),
            purpose: HookPurpose::SessionInbox,
            metadata: Some(json!({"sessionId": run_id})),
        }),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atomic_start_contenders_leave_only_the_winning_run_and_address() {
    for fixture in fixtures().await {
        let engine = engine(fixture.store.clone(), WorkflowRegistry::new());
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let contender = |id: &'static str| {
            let engine = engine.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                (
                    id,
                    engine
                        .start(
                            "atomic-start",
                            json!(id),
                            atomic_start_options(id, "one-address"),
                        )
                        .await,
                )
            })
        };
        let (left, right) = tokio::join!(contender("left"), contender("right"));
        let (winner, loser) = match (left.unwrap(), right.unwrap()) {
            ((id, Ok(run)), (other, Err(error))) | ((other, Err(error)), (id, Ok(run))) => {
                assert!(
                    matches!(error, WorkflowError::World(WorldError::StartHookConflict { conflicting_run_id }) if conflicting_run_id == id)
                );
                assert_eq!(run.run_id(), id);
                (id, other)
            }
            _ => panic!("{} must admit exactly one primary run", fixture.name),
        };
        let runs = fixture
            .store
            .list_runs(ListRunsParams::default())
            .await
            .unwrap()
            .data;
        assert_eq!(runs.len(), 1, "{}", fixture.name);
        assert_eq!(runs[0].run_id, winner);
        assert_no_start_artifacts(fixture.store.as_ref(), loser).await;
        let hooks = fixture.store.list_hooks(winner).await.unwrap();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].hook_id, start_hook_id(winner));
        assert_eq!(hooks[0].metadata, Some(json!({"sessionId": winner})));
        assert_eq!(
            event_types(
                &load_all_events(fixture.store.as_ref(), winner)
                    .await
                    .unwrap()
            ),
            vec!["run_created", "hook_created"]
        );
        let due = fixture
            .store
            .claim_due_runs("observer", None, engine.now(), 1000, 10)
            .await
            .unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].run_id, winner);
    }
}

#[tokio::test]
async fn invalid_atomic_claim_rolls_back_and_plain_starts_still_work() {
    for fixture in fixtures().await {
        let engine = engine(fixture.store.clone(), WorkflowRegistry::new());
        assert!(
            engine
                .start(
                    "atomic-start",
                    json!(null),
                    atomic_start_options("invalid", "")
                )
                .await
                .is_err()
        );
        assert!(
            fixture
                .store
                .list_runs(ListRunsParams::default())
                .await
                .unwrap()
                .data
                .is_empty()
        );
        assert_no_start_artifacts(fixture.store.as_ref(), "invalid").await;
        let plain = engine
            .start("plain-task", json!(null), Default::default())
            .await
            .unwrap();
        assert!(
            fixture
                .store
                .list_hooks(plain.run_id())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            load_all_events(fixture.store.as_ref(), plain.run_id())
                .await
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn atomic_start_failures_have_whole_pair_or_no_pair() {
    for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
        for fixture in fixtures().await {
            let chaos = Arc::new(ChaosStore::new(fixture.store.clone(), 1, mode));
            let engine = engine(chaos.clone(), WorkflowRegistry::new());
            assert!(
                engine
                    .start(
                        "atomic-start",
                        json!(null),
                        atomic_start_options("pinned", "address")
                    )
                    .await
                    .is_err()
            );
            assert_eq!(chaos.failures(), 1);
            let runs = fixture
                .store
                .list_runs(ListRunsParams::default())
                .await
                .unwrap()
                .data;
            match mode {
                ChaosMode::BeforeCommit => {
                    assert!(runs.is_empty());
                    assert_no_start_artifacts(fixture.store.as_ref(), "pinned").await;
                }
                ChaosMode::AfterCommit => {
                    assert_eq!(runs.len(), 1);
                    assert_eq!(
                        fixture
                            .store
                            .get_hook(&start_hook_id("pinned"))
                            .await
                            .unwrap()
                            .run_id,
                        "pinned"
                    );
                    assert_eq!(
                        load_all_events(fixture.store.as_ref(), "pinned")
                            .await
                            .unwrap()
                            .len(),
                        2
                    );
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atomic_start_serializes_independent_sqlite_stores_and_survives_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("independent.sqlite");
    let left_store = Arc::new(SqliteStore::open(&path).await.unwrap());
    let right_store = Arc::new(SqliteStore::open(&path).await.unwrap());
    let left = engine(left_store.clone(), WorkflowRegistry::new());
    let right = engine(right_store.clone(), WorkflowRegistry::new());
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let spawn = |engine: Arc<Engine>, id: &'static str| {
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            engine
                .start(
                    "atomic-start",
                    json!(id),
                    atomic_start_options(id, "shared-address"),
                )
                .await
        })
    };
    let (left, right) = tokio::join!(spawn(left, "sqlite-left"), spawn(right, "sqlite-right"));
    let winner = match (left.unwrap(), right.unwrap()) {
        (
            Ok(run),
            Err(WorkflowError::World(WorldError::StartHookConflict { conflicting_run_id })),
        )
        | (
            Err(WorkflowError::World(WorldError::StartHookConflict { conflicting_run_id })),
            Ok(run),
        ) => {
            assert_eq!(run.run_id(), conflicting_run_id);
            run.run_id().to_string()
        }
        _ => panic!("independent SQLite writers must choose exactly one owner"),
    };
    left_store.pool().close().await;
    right_store.pool().close().await;
    let reopened = SqliteStore::open(&path).await.unwrap();
    assert_eq!(
        reopened
            .list_runs(ListRunsParams::default())
            .await
            .unwrap()
            .data
            .len(),
        1
    );
    let hook = reopened.get_hook_by_token("shared-address").await.unwrap();
    assert_eq!(hook.run_id, winner);
    assert_eq!(hook.hook_id, start_hook_id(&winner));
    assert_eq!(reopened.list_events(&winner, 0, 10).await.unwrap().len(), 2);
}

#[tokio::test]
async fn atomic_start_propagates_corrupt_sqlite_owner_reads_without_admitting_a_run() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open(directory.path().join("owner.sqlite"))
            .await
            .unwrap(),
    );
    let engine = engine(store.clone(), WorkflowRegistry::new());
    engine
        .start(
            "atomic-start",
            json!(null),
            atomic_start_options("owner", "address"),
        )
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET attributes = 'invalid-json' WHERE run_id = 'owner'")
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        engine
            .start(
                "atomic-start",
                json!(null),
                atomic_start_options("candidate", "address")
            )
            .await,
        Err(WorkflowError::World(WorldError::Storage(_)))
    ));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runs")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(count, 1);
    assert!(matches!(
        store.get_run("candidate").await,
        Err(WorldError::RunNotFound(_))
    ));
}

#[tokio::test]
async fn atomic_start_never_overwrites_a_foreign_reserved_hook_correlation() {
    for fixture in fixtures().await {
        let engine = engine(fixture.store.clone(), WorkflowRegistry::new());
        let owner = engine
            .start("plain-owner", json!(null), Default::default())
            .await
            .unwrap();
        let id = start_hook_id("candidate");
        fixture
            .store
            .create_event(
                Some(owner.run_id()),
                CreateEvent::new(
                    Some(&id),
                    EventData::HookCreated {
                        token: "foreign-address".into(),
                        purpose: Some(HookPurpose::SessionInbox),
                        metadata: Some(json!({"owner":"foreign"})),
                        token_retention_until: None,
                        is_webhook: false,
                        is_system: true,
                    },
                ),
                Default::default(),
            )
            .await
            .unwrap();
        let original = fixture.store.get_hook(&id).await.unwrap();
        assert!(
            engine
                .start(
                    "atomic-start",
                    json!(null),
                    atomic_start_options("candidate", "new-address")
                )
                .await
                .is_err()
        );
        assert_no_start_artifacts(fixture.store.as_ref(), "candidate").await;
        assert_eq!(fixture.store.get_hook(&id).await.unwrap(), original);
        assert_eq!(
            fixture
                .store
                .get_hook_by_token("foreign-address")
                .await
                .unwrap(),
            original
        );
    }
}

#[tokio::test]
async fn atomic_start_preserves_terminal_hook_retention_and_normal_body_conflicts() {
    for fixture in fixtures().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn("retained-owner", |ctx, _| {
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some("retained-address".into()),
                    min_retention: Some(chrono::Duration::hours(1)),
                    ..Default::default()
                });
                hook.get_conflict().await?;
                Ok(json!("done"))
            })
        });
        let engine = engine(fixture.store.clone(), registry);
        let owner = engine
            .start("retained-owner", json!(null), Default::default())
            .await
            .unwrap();
        engine.drive(owner.run_id()).await.unwrap();
        assert!(
            matches!(engine.start("atomic-start", json!(null), atomic_start_options("candidate", "retained-address")).await,
            Err(WorkflowError::World(WorldError::StartHookConflict { conflicting_run_id })) if conflicting_run_id == owner.run_id())
        );
        assert_no_start_artifacts(fixture.store.as_ref(), "candidate").await;
        assert_eq!(
            fixture
                .store
                .get_hook_by_token("retained-address")
                .await
                .unwrap()
                .run_id,
            owner.run_id()
        );
    }
}
