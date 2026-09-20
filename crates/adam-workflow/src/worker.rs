//! Background worker: claims due runs and executes them concurrently.

use std::sync::Arc;

use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

use crate::engine::Engine;
use crate::executor::execute_run;
use crate::store::StoreNotice;

pub struct Worker;

/// Handle to a running worker; dropping it does not stop the worker, call `shutdown`.
pub struct WorkerHandle {
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl WorkerHandle {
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
                                tasks.spawn(async move {
                                    let run_id = lease.run_id.clone();
                                    if let Err(error) = execute_run(engine, lease).await {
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
            tasks.shutdown().await;
        });
        WorkerHandle { stop, join }
    }
}
