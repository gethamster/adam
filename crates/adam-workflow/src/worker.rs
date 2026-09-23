//! Background worker: claims due runs and executes them concurrently.

use std::sync::Arc;

use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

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
                        Some(config.deployment_id.as_str())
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
                                let engine = Arc::clone(&engine);
                                let stop_rx = stopped.clone();
                                tasks.spawn(async move {
                                    let run_id = lease.run_id.clone();
                                    if let Err(error) =
                                        execute_run_with_stop(engine, lease, stop_rx).await
                                    {
                                        tracing::error!(run_id = %run_id, error = %error, "workflow execution failed");
                                    }
                                });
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
                    Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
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
