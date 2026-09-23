//! Where the supervisor's and its workers' output goes besides `.adam/logs`: the TUI's captured
//! output feed, once one is attached.
//!
//! eve's TUI shares the dev server's process and captures its `process.stdout` /
//! `process.stderr` writes, including the authored-source watcher's rebuild lifecycle lines. adam's
//! supervisor spawns worker processes, so it tees their stdout/stderr and its own lines into an
//! [`OutputTap`]: while `adam dev` shows the TUI the tap forwards to it, and without one (headless,
//! or before the TUI attaches) supervisor lines go to stderr as before.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_tui::dev_host::CapturedOutputSender;
use adam_tui::dev_rebuild_status::{WatcherChangeEvent, WatcherEventKind};
use adam_tui::terminal_renderer::CapturedOutputSource;
use parking_lot::Mutex;

/// A shared, late-bound forwarding point (cloned into every worker's log pump).
#[derive(Clone, Default)]
pub struct OutputTap(Arc<Mutex<Option<CapturedOutputSender>>>);

impl std::fmt::Debug for OutputTap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutputTap")
            .field("attached", &self.is_attached())
            .finish()
    }
}

impl OutputTap {
    /// Routes output to `sender` from now on.
    pub fn attach(&self, sender: CapturedOutputSender) {
        *self.0.lock() = Some(sender);
    }

    /// Whether a live feed is attached.
    #[must_use]
    pub fn is_attached(&self) -> bool {
        self.0
            .lock()
            .as_ref()
            .is_some_and(CapturedOutputSender::is_open)
    }

    /// Forwards one line (a newline is appended). Returns whether a feed took it.
    pub fn line(&self, source: CapturedOutputSource, line: &str) -> bool {
        let sender = self.0.lock().clone();
        sender.is_some_and(|sender| sender.send(source, format!("{line}\n")))
    }
}

/// The watcher change events a settled batch of `paths` describes: a path that still exists
/// changed; one that is gone was removed.
#[must_use]
pub fn change_events(paths: &[PathBuf]) -> Vec<WatcherChangeEvent> {
    paths
        .iter()
        .map(|path| WatcherChangeEvent {
            event: if path.exists() {
                WatcherEventKind::Change
            } else {
                WatcherEventKind::Unlink
            },
            path: path.display().to_string(),
        })
        .collect()
}

/// eve's watcher line for a settled batch (`[eve:dev] change detected (…), rebuilding authored
/// artifacts...`).
#[must_use]
pub fn change_detected_line(app_root: &Path, paths: &[PathBuf]) -> String {
    adam_tui::dev_watcher_log::format_change_detected_log_line(
        &app_root.display().to_string(),
        &change_events(paths),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn forwards_lines_only_while_a_feed_is_attached() {
        let tap = OutputTap::default();
        assert!(!tap.line(CapturedOutputSource::Stdout, "before"));
        let (sender, feed) = adam_tui::dev_host::CapturedOutputFeed::channel();
        tap.attach(sender);
        assert!(tap.is_attached());
        assert!(tap.line(CapturedOutputSource::Stderr, "boom"));
        let mut receiver = feed.take().expect("receiver");
        assert_eq!(
            receiver.recv().await,
            Some((CapturedOutputSource::Stderr, "boom\n".to_string()))
        );
        drop(receiver);
        assert!(!tap.is_attached());
    }

    #[test]
    fn a_batch_formats_as_the_watchers_change_detected_line() {
        let dir = tempfile::tempdir().expect("tempdir");
        let kept = dir.path().join("agent/agent.rs");
        std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
        std::fs::write(&kept, "").unwrap();
        let gone = dir.path().join("agent/old.rs");
        let line = change_detected_line(dir.path(), &[kept, gone]);
        assert_eq!(
            line,
            "[eve:dev] change detected (2 events: change agent/agent.rs, unlink agent/old.rs), rebuilding authored artifacts..."
        );
        assert!(adam_tui::dev_watcher_log::parse_dev_rebuild_log_line(&line).is_some());
    }
}
