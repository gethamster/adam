//! Drain stopped test workers before replacing process-wide host fixtures.
use adam_workflow::worker::WorkerHandle;
use std::sync::Mutex;

static RETIRED: Mutex<Vec<WorkerHandle>> = Mutex::new(Vec::new());

/// Drop cannot await cooperative shutdown. Queue it before releasing the fixture lock.
pub(crate) fn retire(worker: WorkerHandle) {
    worker.stop();
    RETIRED
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(worker);
}

/// Called with the next fixture's process lock held, before changing any host globals.
pub(crate) async fn join_retired() {
    let retired = std::mem::take(&mut *RETIRED.lock().unwrap_or_else(|error| error.into_inner()));
    for worker in retired {
        worker.shutdown().await;
    }
}
