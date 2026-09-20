//! Engine behavior against both stores: replay memoization, retries, hooks, sleeps, cancellation,
//! streams, attributes, retention, the worker, crash injection, and divergence detection.

#![allow(clippy::disallowed_methods)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::*;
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
                        StepOptions { max_retries: 1 },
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
                match hook.get_conflict().await? {
                    Some(owner) => {
                        let next = hook.next().await;
                        return Ok(json!({"conflict": owner, "next_is_conflict": next.as_ref().err().is_some_and(|e| e.is_hook_conflict())}));
                    }
                    None => {}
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
                let before = ctx.now();
                ctx.sleep(chrono::Duration::milliseconds(120)).await?;
                let after = ctx.now();
                Ok(json!({"advanced": after >= before + chrono::Duration::milliseconds(120)}))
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
                .renew_lease(mine.run_id(), "w", later, 1_000)
                .await
                .unwrap()
        );
        assert!(
            fixture
                .store
                .renew_lease(mine.run_id(), "w3", later, 1_000)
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
                assert_eq!(
                    chaos.failures(),
                    1,
                    "{} fail_at={fail_at} {mode:?}",
                    fixture.name
                );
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
        engine
            .resume_hook_with_id("dedup", json!("two"), Some("resume-2".into()))
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(run.return_value().await.unwrap(), json!(["one", "two"]));
    }
}
