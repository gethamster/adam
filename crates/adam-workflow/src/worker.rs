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
            // in-process guard. An expired acquisition has a new generation, so a skipped
            // claim must be released for replay after the old executor loses authority and joins.
            let mut in_flight: HashSet<String> = HashSet::new();
            let mut task_run_ids: HashMap<TaskId, String> = HashMap::new();
            // Rotate exact deployment selectors so continuously due current work cannot starve
            // compatible retained runs. Each claim still uses the store's ordinary lease CAS.
            // `None` claims any deployment.
            let deployments: Option<Vec<&str>> =
                config.claimed_deployments().map(Iterator::collect);
            let mut deployment_cursor = 0;
            // Recorded claims tell sweepers in every process which deployments still have a
            // worker, so only runs of deployments nobody runs any more are retired.
            let claims = config.recorded_claims();
            let heartbeat = chrono::Duration::from_std(config.claims_heartbeat())
                .unwrap_or(chrono::Duration::seconds(60));
            let mut recorded_at: Option<chrono::DateTime<chrono::Utc>> = None;
            loop {
                if *stopped.borrow() {
                    break;
                }
                let now = engine.clock().now();
                if recorded_at.is_none_or(|at| now - at >= heartbeat) {
                    match store
                        .record_worker_claims(engine.worker_id(), claims.as_deref(), now)
                        .await
                    {
                        Ok(()) => recorded_at = Some(now),
                        Err(error) => tracing::error!(%error, "recording worker claims failed"),
                    }
                }
                let mut discarded_duplicate = false;
                let capacity = config.worker_concurrency.saturating_sub(tasks.len());
                // A full worker asks idle resident bodies to park so their slots free up.
                engine.set_capacity_pressure(capacity == 0);
                if capacity > 0 {
                    let now = engine.clock().now();
                    let deployment = deployments.as_ref().map(|deployments| {
                        let selected = deployments[deployment_cursor];
                        deployment_cursor = (deployment_cursor + 1) % deployments.len();
                        selected
                    });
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
                                    discarded_duplicate = true;
                                    tracing::warn!(
                                        run_id = %lease.run_id,
                                        "Step execution already in flight in this process; \
                                         releasing the duplicate acquisition before replay"
                                    );
                                    // This claim has processed no events. Preserve the store's
                                    // event-count race check and make the run immediately due.
                                    if let Err(error) = store
                                        .release_lease(
                                            &lease.run_id,
                                            &lease.worker_id,
                                            &lease.generation,
                                            Some(engine.clock().now()),
                                            0,
                                        )
                                        .await
                                        && !crate::is_execution_ownership_lost(&error)
                                    {
                                        tracing::error!(run_id = %lease.run_id, error = %error, "releasing duplicate workflow acquisition failed");
                                    }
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
                    // Releasing a duplicate emits RunDue. Wait for the normal poll/join/stop
                    // instead of immediately feeding that notice back into another claim.
                    notice = notices.recv(), if !discarded_duplicate => {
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

    struct ActiveBody(StdArc<AtomicUsize>);

    impl Drop for ActiveBody {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn logged_containing(events: &Captured, needle: &str) -> bool {
        events.lock().iter().any(|fields| {
            fields
                .get("message")
                .is_some_and(|line| line.contains(needle))
        })
    }

    /// A duplicate same-process claim must not overlap the active body. After expiry,
    /// the old acquisition cannot commit; its released successor is replayed once.
    #[tokio::test]
    async fn does_not_repeat_a_model_step_when_background_children_wake_the_owner_mid_lease() {
        let (_guard, events) = capture_logs();
        let starts = StdArc::new(AtomicUsize::new(0));
        let active = StdArc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        {
            let starts = StdArc::clone(&starts);
            let active = StdArc::clone(&active);
            registry.register_fn(
                "workflow//tests//singleFlightLease",
                move |ctx: WorkflowCtx, _input| {
                    let starts = StdArc::clone(&starts);
                    let active = StdArc::clone(&active);
                    Box::pin(async move {
                        ctx.step("do-work", serde_json::Value::Null, move |step, _input| {
                            let starts = StdArc::clone(&starts);
                            let active = StdArc::clone(&active);
                            async move {
                                assert_eq!(
                                    active.fetch_add(1, Ordering::SeqCst),
                                    0,
                                    "bodies never overlap"
                                );
                                let _active = ActiveBody(active);
                                starts.fetch_add(1, Ordering::SeqCst);
                                tokio::time::sleep(StdDuration::from_millis(300)).await;
                                Ok(serde_json::json!(step.attempt))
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
        let duplicate_claims = events
            .lock()
            .iter()
            .filter(|fields| {
                fields.get("message").is_some_and(|message| {
                    message.contains("Step execution already in flight in this process")
                })
            })
            .count();
        assert!(
            duplicate_claims <= 4,
            "the 30ms window uses the 10ms poll, not a RunDue feedback loop: {duplicate_claims}"
        );

        // The old acquisition must lose authority and join before a new attempt can run.
        // No additional ManualClock advance is needed for the released successor to wake.
        let terminal = run
            .wait_for_terminal(StdDuration::from_secs(5))
            .await
            .expect("run to reach a terminal status");
        assert_eq!(terminal.status, RunStatus::Completed);
        assert_eq!(
            starts.load(Ordering::SeqCst),
            2,
            "one valid replay follows the expired acquisition"
        );
        assert_eq!(active.load(Ordering::SeqCst), 0);
        let events = crate::load_all_events(engine.store().as_ref(), run.run_id())
            .await
            .unwrap();
        let completions = events
            .iter()
            .filter_map(|event| match &event.data {
                crate::EventData::StepCompleted { result, .. } => Some(result),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            completions,
            vec![&serde_json::json!(2)],
            "old outcome never commits"
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.data, crate::EventData::StepStarted { .. }))
                .count(),
            2
        );

        worker.shutdown().await;
    }
}
