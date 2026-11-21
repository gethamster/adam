//! Graceful shutdown (`internal/nitro/host/drained-nitro-dev-server.ts`).
//!
//! eve's drained server waits for in-flight Nitro requests before the dev supervisor swaps
//! workers. adam's equivalent boundary is coarser but the intent is identical: stop taking new
//! work, let anything already running reach its next durable step boundary (the workflow engine
//! releases the run lease there on its own — see `adam-workflow`'s worker), then exit.

use std::future::Future;
use std::sync::Arc;

use adam_workflow::sweeper::SweeperHandle;
use adam_workflow::worker::WorkerHandle;

use crate::state::AppState;

/// Resolves on Ctrl-C or, on Unix, `SIGTERM` — whichever arrives first.
pub async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!(%error, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

/// Runs `serve` to completion, then drains background work in order: stop the cron scheduler
/// (no more ticks fire), close the `waitUntil` tracker and wait for anything already queued, then
/// stop the retention sweeper and the workflow worker so the worker releases its run leases at
/// the next step boundary. Both use the same cooperative stop-then-join shape.
pub async fn drain_after<F>(
    state: Arc<AppState>,
    cron: Option<crate::cron::CronScheduler>,
    schedule_consumers: Option<crate::schedule_collections::ScheduleConsumers>,
    worker: Option<WorkerHandle>,
    sweeper: Option<SweeperHandle>,
    serve: F,
) where
    F: Future<Output = ()>,
{
    serve.await;
    if let Some(consumers) = schedule_consumers {
        tracing::info!("draining: stopping schedule occurrence intake");
        consumers.shutdown().await;
    }
    tracing::info!("draining: stopping cron scheduler");
    if let Some(cron) = cron {
        cron.shutdown().await;
    }
    tracing::info!("draining: waiting for background waitUntil tasks");
    state.wait_until_tracker.close();
    state.wait_until_tracker.wait().await;
    if let Some(sweeper) = sweeper {
        tracing::info!("draining: stopping the retention sweeper");
        sweeper.stop();
        sweeper.shutdown().await;
    }
    if let Some(worker) = worker {
        tracing::info!("draining: stopping the workflow worker");
        worker.stop();
        worker.shutdown().await;
    }
    tracing::info!("drain complete");
}
