//! The `notify`-backed adapter that feeds real filesystem events into a
//! [`super::debounce::Debouncer`] and periodically polls it for a settled batch.
//!
//! This module is intentionally thin: everything about *when* a batch is considered settled
//! lives in [`super::debounce`], which is what the debounce/write-stability unit tests exercise
//! directly (real `notify` timing is inherently too flaky to assert on in CI).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use notify::{Event, RecursiveMode, Watcher};
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::clock::{Clock, SystemClock};
use super::debounce::Debouncer;

/// Directory names never watched at all (mirrors [`super::classify`]'s ignore list; filtering
/// here additionally keeps `notify` from wasting inotify/FSEvents watches on `target/`).
const IGNORED_DIR_NAMES: &[&str] = &[
    ".devtools",
    ".eve",
    ".adam",
    ".next",
    ".output",
    ".vercel",
    ".git",
    "node_modules",
    "target",
];

fn is_ignored(app_root: &Path, path: &Path) -> bool {
    path.strip_prefix(app_root)
        .unwrap_or(path)
        .components()
        .any(|component| match component {
            std::path::Component::Normal(name) => IGNORED_DIR_NAMES
                .iter()
                .any(|ignored| name.to_str() == Some(*ignored)),
            _ => false,
        })
}

/// Watches `app_root` recursively and sends settled batches of changed paths on the returned
/// channel until the returned handle is dropped.
pub fn watch(
    app_root: &Path,
) -> notify::Result<(mpsc::UnboundedReceiver<Vec<PathBuf>>, WatchHandle)> {
    let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<PathBuf>();
    let app_root_for_filter = app_root.to_path_buf();
    let mut watcher = notify::recommended_watcher(move |event: notify::Result<Event>| {
        let Ok(event) = event else { return };
        for path in event.paths {
            if !is_ignored(&app_root_for_filter, &path) {
                let _ = raw_tx.send(path);
            }
        }
    })?;
    watcher.watch(app_root, RecursiveMode::Recursive)?;

    let (batch_tx, batch_rx) = mpsc::unbounded_channel::<Vec<PathBuf>>();
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let debouncer = Arc::new(Mutex::new(Debouncer::new()));
    {
        let debouncer = debouncer.clone();
        let clock = clock.clone();
        tokio::spawn(async move {
            while let Some(path) = raw_rx.recv().await {
                debouncer.lock().record_event(path, clock.now_ms());
            }
        });
    }
    {
        let debouncer = debouncer.clone();
        let clock = clock.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let batch = debouncer.lock().poll_ready(clock.now_ms());
                if let Some(batch) = batch
                    && batch_tx.send(batch).is_err()
                {
                    return;
                }
            }
        });
    }

    Ok((batch_rx, WatchHandle { _watcher: watcher }))
}

/// Keeps the underlying `notify` watcher alive; dropping it stops watching.
pub struct WatchHandle {
    _watcher: notify::RecommendedWatcher,
}
