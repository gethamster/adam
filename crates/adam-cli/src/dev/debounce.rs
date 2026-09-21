//! The watcher's pure debounce/write-stability state machine, decoupled from `notify` and real
//! time so it can be driven deterministically in tests (`chokidar`'s `awaitWriteFinish`
//! equivalent: eve's dev watcher waits 120ms of overall quiet *and* 160ms since a given file's
//! last write before treating it as settled).
//!
//! [`super::watcher`] is the thin `notify`-backed adapter that feeds real events into this type
//! and polls it on a timer; this module is the part worth unit-testing exhaustively.

use std::collections::BTreeMap;
use std::path::PathBuf;

/// Debounce window: no rebuild fires until this many milliseconds have passed since *any* event.
pub const DEBOUNCE_MS: u64 = 120;
/// Write-stability window: a given path is not included in a batch until this many milliseconds
/// have passed since *its own* last event (a large file mid-write keeps resetting its own timer
/// without blocking unrelated paths from settling).
pub const WRITE_STABILITY_MS: u64 = 160;

/// Coalesces bursts of file-change events into settled batches.
#[derive(Default)]
pub struct Debouncer {
    /// Path -> last-seen event time (ms), for paths not yet included in a flushed batch.
    pending: BTreeMap<PathBuf, u64>,
    last_event_ms: Option<u64>,
}

impl Debouncer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one file-system event.
    pub fn record_event(&mut self, path: PathBuf, now_ms: u64) {
        self.pending.insert(path, now_ms);
        self.last_event_ms = Some(now_ms);
    }

    /// Returns (and clears) the settled batch when every pending path is write-stable and the
    /// overall debounce window has elapsed since the most recent event. `None` when nothing is
    /// pending, or something is still too fresh.
    pub fn poll_ready(&mut self, now_ms: u64) -> Option<Vec<PathBuf>> {
        if self.pending.is_empty() {
            return None;
        }
        let last_event_ms = self.last_event_ms?;
        if now_ms.saturating_sub(last_event_ms) < DEBOUNCE_MS {
            return None;
        }
        if self
            .pending
            .values()
            .any(|&seen| now_ms.saturating_sub(seen) < WRITE_STABILITY_MS)
        {
            return None;
        }
        let batch: Vec<PathBuf> = self.pending.keys().cloned().collect();
        self.pending.clear();
        self.last_event_ms = None;
        Some(batch)
    }

    pub fn is_pending(&self) -> bool {
        !self.pending.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_single_event_settles_after_write_stability_elapses() {
        let mut debouncer = Debouncer::new();
        debouncer.record_event(PathBuf::from("agent/instructions.md"), 0);
        assert!(debouncer.poll_ready(50).is_none(), "too soon");
        assert!(
            debouncer.poll_ready(150).is_none(),
            "past debounce, not write-stable yet"
        );
        let batch = debouncer.poll_ready(160).expect("settled at exactly 160ms");
        assert_eq!(batch, vec![PathBuf::from("agent/instructions.md")]);
        assert!(!debouncer.is_pending());
    }

    #[test]
    fn a_burst_resets_the_debounce_window_but_not_other_paths_stability() {
        let mut debouncer = Debouncer::new();
        debouncer.record_event(PathBuf::from("a.rs"), 0);
        // A second event on the same path at t=50 pushes its own stability window out to 210,
        // and also pushes the overall debounce window (last_event_ms) forward.
        debouncer.record_event(PathBuf::from("a.rs"), 50);
        assert!(
            debouncer.poll_ready(170).is_none(),
            "debounce not elapsed since t=50 event"
        );
        assert!(debouncer.poll_ready(209).is_none());
        let batch = debouncer.poll_ready(210).unwrap();
        assert_eq!(batch, vec![PathBuf::from("a.rs")]);
    }

    #[test]
    fn two_paths_only_flush_once_both_are_stable() {
        let mut debouncer = Debouncer::new();
        debouncer.record_event(PathBuf::from("a.rs"), 0);
        debouncer.record_event(PathBuf::from("b.rs"), 100);
        // a.rs is stable at 160, b.rs only at 260; the batch waits for the slower one.
        assert!(debouncer.poll_ready(160).is_none());
        assert!(debouncer.poll_ready(259).is_none());
        let batch = debouncer.poll_ready(260).unwrap();
        assert_eq!(batch, vec![PathBuf::from("a.rs"), PathBuf::from("b.rs")]);
    }

    #[test]
    fn nothing_pending_never_fires() {
        let mut debouncer = Debouncer::new();
        assert!(debouncer.poll_ready(10_000).is_none());
    }

    #[test]
    fn a_fake_clock_drives_the_same_state_machine() {
        use super::super::clock::{Clock, FakeClock};
        let clock = FakeClock::new();
        let mut debouncer = Debouncer::new();
        debouncer.record_event(PathBuf::from("agent/agent.rs"), clock.now_ms());
        clock.advance(200);
        let batch = debouncer.poll_ready(clock.now_ms()).unwrap();
        assert_eq!(batch, vec![PathBuf::from("agent/agent.rs")]);
    }
}
