//! Background retention sweeper: periodically purges runs whose retention window has passed
//! (`WorkflowRun::retention_expires_at <= now`) and ends runs no live worker claims
//! ([`crate::Engine::retire_unclaimed_once`]), the counterpart to [`crate::worker::Worker`] for
//! maintenance rather than execution. `adam-host`'s startup spawns one alongside the worker;
//! [`crate::Engine::sweep_once`] is also callable directly (a one-shot sweep, e.g. from a cron
//! job or a test).

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::engine::Engine;

pub struct Sweeper;

/// Handle to a running sweeper; dropping it does not stop the sweeper, call `shutdown`.
pub struct SweeperHandle {
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl SweeperHandle {
    pub async fn shutdown(self) {
        let _ = self.stop.send(true);
        let _ = self.join.await;
    }
    pub fn stop(&self) {
        let _ = self.stop.send(true);
    }
}

impl Sweeper {
    /// Calls [`Engine::sweep_once`] every `interval` (real time; only the retention deadline
    /// comparison inside `sweep_once` goes through the engine's injected clock), purging up to
    /// `batch_limit` due runs per tick. A failed sweep is logged and retried next tick rather
    /// than stopping the loop.
    pub fn spawn(engine: Arc<Engine>, interval: Duration, batch_limit: usize) -> SweeperHandle {
        let (stop, mut stopped) = watch::channel(false);
        let join = tokio::spawn(async move {
            loop {
                if *stopped.borrow() {
                    break;
                }
                tokio::select! {
                    _ = stopped.changed() => break,
                    _ = tokio::time::sleep(interval) => {
                        match engine.sweep_once(batch_limit).await {
                            Ok(0) => {}
                            Ok(purged) => tracing::debug!(purged, "retention sweep purged expired runs"),
                            Err(error) => tracing::error!(%error, "retention sweep failed"),
                        }
                        if let Err(error) = engine.retire_unclaimed_once(batch_limit).await {
                            tracing::error!(%error, "retiring unclaimed runs failed");
                        }
                    }
                }
            }
        });
        SweeperHandle { stop, join }
    }
}
