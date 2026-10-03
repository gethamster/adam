//! Background worker: claims due runs and executes them concurrently.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::{broadcast, watch};
use tokio::task::{Id as TaskId, JoinSet};

use crate::engine::Engine;
use crate::executor::execute_run_with_stop;
use crate::store::StoreNotice;

pub struct Worker;

/// Handle to a running worker; dropping it does not stop the worker, call `shutdown`.
pub struct WorkerHandle {
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl WorkerHandle {
    /// Stops claiming new runs and waits for every run this worker currently holds to reach its
    /// next durable step boundary (releasing its lease there) before resolving. Cooperative: it
    /// never aborts a run mid-step, so a step attempt already in flight either finishes and is
    /// journaled, or is abandoned only at-least-once the same way a lost worker's lease expiry
    /// would abandon it (another worker, or this one restarted, replays and resumes it).
    pub async fn shutdown(self) {
        let _ = self.stop.send(true);
        let _ = self.join.await;
    }
    pub fn stop(&self) {
        let _ = self.stop.send(true);
    }
}

impl Worker {
    pub fn spawn(engine: Arc<Engine>) -> WorkerHandle {
        let (stop, mut stopped) = watch::channel(false);
        let join = tokio::spawn(async move {
            let store = engine.store().clone();
            let config = engine.config().clone();
            let mut notices = store.subscribe();
            let mut tasks: JoinSet<()> = JoinSet::new();
            // Run ids this process currently has a live `execute_run_with_stop` task driving,
            // keyed to that task's id so a panic (whose `JoinError` carries no return value)
            // still clears its entry. `claim_due_runs` can hand out a second lease for a run
            // already in flight here if its DB lease slips past expiry before that run's own
            // executor renews it via `lease_tick` (a short, forced `lease_ms` induces exactly
            // this race, as can ordinary scheduling jitter under load); eve's analog is the
            // `WORKFLOW_INLINE_OWNERSHIP_LEASE_SECONDS` backstop racing `runStepSingleFlight`'s
            // in-process guard. Skipping the duplicate spawn here is that guard: the store has
            // already extended the lease to this same worker id as a side effect of the claim,
            // so nothing is lost by not executing it again.
            let mut in_flight: HashSet<String> = HashSet::new();
            let mut task_run_ids: HashMap<TaskId, String> = HashMap::new();
            // Rotate exact deployment selectors so continuously due current work cannot starve
            // compatible retained runs. Each claim still uses the store's ordinary lease CAS.
            let deployments: Vec<&str> = std::iter::once(config.deployment_id.as_str())
                .chain(config.compatible_deployments.iter().map(String::as_str))
                .collect();
            let mut deployment_cursor = 0;
            loop {
                if *stopped.borrow() {
                    break;
                }
                let capacity = config.worker_concurrency.saturating_sub(tasks.len());
                // A full worker asks idle resident bodies to park so their slots free up.
                engine.set_capacity_pressure(capacity == 0);
                if capacity > 0 {
                    let now = engine.clock().now();
                    let deployment = if config.claim_any_deployment {
                        None
                    } else {
                        let selected = deployments[deployment_cursor];
                        deployment_cursor = (deployment_cursor + 1) % deployments.len();
                        Some(selected)
                    };
                    match store
                        .claim_due_runs(
                            engine.worker_id(),
                            deployment,
                            now,
                            config.lease_ms,
                            capacity,
                        )
                        .await
                    {
                        Ok(leases) => {
                            for lease in leases {
                                if !in_flight.insert(lease.run_id.clone()) {
                                    tracing::warn!(
                                        run_id = %lease.run_id,
                                        "Step execution already in flight in this process; \
                                         dropping the duplicate claim so the run's existing \
                                         executor keeps driving it"
                                    );
                                    continue;
                                }
                                let engine = Arc::clone(&engine);
                                let stop_rx = stopped.clone();
                                let run_id = lease.run_id.clone();
                                let run_id_for_map = run_id.clone();
                                let abort = tasks.spawn(async move {
                                    if let Err(error) =
                                        execute_run_with_stop(engine, lease, stop_rx).await
                                    {
                                        tracing::error!(run_id = %run_id, error = %error, "workflow execution failed");
                                    }
                                });
                                task_run_ids.insert(abort.id(), run_id_for_map);
                            }
                        }
                        Err(error) => tracing::error!(error = %error, "claiming due runs failed"),
                    }
                }
                tokio::select! {
                    _ = stopped.changed() => break,
                    notice = notices.recv() => {
                        match notice {
                            Ok(StoreNotice::RunDue { .. }) => {}
                            Ok(_) => {}
                            Err(broadcast::error::RecvError::Lagged(_)) => {}
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = tokio::time::sleep(config.poll_interval) => {}
                    Some(joined) = tasks.join_next_with_id(), if !tasks.is_empty() => {
                        let id = match &joined {
                            Ok((id, ())) => *id,
                            Err(error) => error.id(),
                        };
                        if let Some(run_id) = task_run_ids.remove(&id) {
                            in_flight.remove(&run_id);
                        }
                    }
                }
            }
            // Cooperative: every in-flight `execute_run_with_stop` already observed `stopped` and
            // is releasing its lease at its own next step boundary, so wait for it rather than
            // aborting (`JoinSet::shutdown` would abort mid-step, defeating the point).
            while tasks.join_next().await.is_some() {}
        });
        WorkerHandle { stop, join }
    }
}

#[cfg(test)]
mod in_flight_guard_tests {
    use std::collections::BTreeMap;
    use std::fmt;
    use std::sync::Arc as StdArc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration as StdDuration;

    use chrono::{Duration as ChronoDuration, TimeZone, Utc};
    use parking_lot::Mutex as PlMutex;

    use crate::clock::{ManualClock, SharedClock};
    use crate::{
        Engine, EngineConfig, MemoryStore, RunStatus, SharedStore, WorkflowCtx, WorkflowRegistry,
    };

    type Captured = StdArc<PlMutex<Vec<BTreeMap<String, String>>>>;

    struct CaptureSubscriber {
        events: Captured,
    }

    struct FieldVisitor<'a>(&'a mut BTreeMap<String, String>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    impl tracing::Subscriber for CaptureSubscriber {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut FieldVisitor(&mut fields));
            self.events.lock().push(fields);
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    fn capture_logs() -> (tracing::subscriber::DefaultGuard, Captured) {
        let events: Captured = StdArc::new(PlMutex::new(Vec::new()));
        let guard = tracing::subscriber::set_default(CaptureSubscriber {
            events: StdArc::clone(&events),
        });
        (guard, events)
    }

    fn logged_containing(events: &Captured, needle: &str) -> bool {
        events.lock().iter().any(|fields| {
            fields
                .get("message")
                .is_some_and(|line| line.contains(needle))
        })
    }

    /// eve's `steering.scenario.test.ts`: "does not repeat a model step when background children
    /// wake the owner mid-lease" forces `WORKFLOW_INLINE_OWNERSHIP_LEASE_SECONDS=1` so the run's
    /// ownership lease expires mid-step, then asserts exactly one `step.started` per turn and
    /// that `server.stderr()` contains "Step execution already in flight in this process". adam
    /// has no separate ownership-lease backstop message; its analog is the run-level lease
    /// `Worker::spawn` polls `claim_due_runs` against (`EngineConfig::lease_ms`), so this
    /// reproduces the same race deterministically instead of fighting real-time scheduling: a
    /// `ManualClock` is advanced past a claimed run's lease before its own executor renews it
    /// (`Executor::drive`'s renewal tick has a 50ms real-time floor), and the test asserts the
    /// resulting second `claim_due_runs` hit for the same run_id is dropped rather than spawning
    /// a duplicate executor (the step still runs exactly once) and logs the same substring.
    #[tokio::test]
    async fn does_not_repeat_a_model_step_when_background_children_wake_the_owner_mid_lease() {
        let (_guard, events) = capture_logs();
        let starts = StdArc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        {
            let starts = StdArc::clone(&starts);
            registry.register_fn(
                "workflow//tests//singleFlightLease",
                move |ctx: WorkflowCtx, _input| {
                    let starts = StdArc::clone(&starts);
                    Box::pin(async move {
                        ctx.step("do-work", serde_json::Value::Null, move |_step, _input| {
                            let starts = StdArc::clone(&starts);
                            async move {
                                starts.fetch_add(1, Ordering::SeqCst);
                                tokio::time::sleep(StdDuration::from_millis(300)).await;
                                Ok(serde_json::Value::Null)
                            }
                        })
                        .await?;
                        Ok(serde_json::Value::Null)
                    })
                },
            );
        }

        let clock = StdArc::new(ManualClock::new(
            Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
        ));
        let store: SharedStore = StdArc::new(MemoryStore::with_clock(clock.clone()));
        let engine = Engine::with_clock(
            store,
            registry,
            EngineConfig {
                lease_ms: 1_000,
                poll_interval: StdDuration::from_millis(10),
                ..EngineConfig::for_deployment("build:test")
            },
            clock.clone() as SharedClock,
        );

        let run = engine
            .start(
                "workflow//tests//singleFlightLease",
                serde_json::Value::Null,
                Default::default(),
            )
            .await
            .expect("start");
        let worker = engine.spawn_worker();

        for _ in 0..200 {
            if starts.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(5)).await;
        }
        assert_eq!(starts.load(Ordering::SeqCst), 1, "step never started");

        // The lease claimed above now looks expired to a poll happening "now", exactly what a
        // one-second ownership lease induces mid-step in eve's scenario.
        clock.advance(ChronoDuration::milliseconds(1_001));
        // Real time, not the manual clock: give the worker's 10ms poll several chances to
        // reclaim the run, well inside the 50ms floor on the executor's own renewal tick.
        tokio::time::sleep(StdDuration::from_millis(30)).await;

        assert_eq!(
            starts.load(Ordering::SeqCst),
            1,
            "a second claim for the same run must not spawn a duplicate executor"
        );
        assert!(
            logged_containing(&events, "Step execution already in flight in this process"),
            "expected the single-flight skip to be logged"
        );

        // The original executor, still driving the run throughout, finishes the step and the
        // run normally; `WorkerHandle::shutdown` is cooperative but not awaited mid-step (it
        // would otherwise itself release the lease at the next select point), so wait for the
        // natural completion first.
        let terminal = run
            .wait_for_terminal(StdDuration::from_secs(5))
            .await
            .expect("run to reach a terminal status");
        assert_eq!(terminal.status, RunStatus::Completed);
        assert_eq!(
            starts.load(Ordering::SeqCst),
            1,
            "the step must not have re-run to reach completion"
        );

        worker.shutdown().await;
    }
}
