//! `installShutdownSignal`'s terminal-lease mechanism (`cli/shutdown.ts`).
//!
//! eve's `CommandLifecycle` mixes several concerns: OS signal listener install/dispose, a
//! double-signal force-exit backstop (`exitAfterMs`), and a terminal-lease depth counter that
//! suppresses stop-handling while an inherited-stdio subprocess owns the terminal. Only the
//! lease is exercised by `cli/shutdown.test.ts`'s portable case, so [`ShutdownLifecycle`] ports
//! that piece alone as a pure, deterministic core exercised directly by tests instead of through
//! real OS signals — mirroring `agent_command.rs`'s pure `resolve_agent_root` / IO
//! `terminal_agent_prompt` split.
//!
//! adam has no call site that both listens for shutdown signals *and* runs an inherited-stdio
//! subprocess concurrently (`adam dev`'s worker processes are piped, not inherited; `adam start`
//! execs the agent, replacing the CLI process entirely — see [`crate::project::exec_serve`]), so
//! nothing yet calls [`ShutdownLifecycle::begin_terminal_lease`] outside of its own test. It is
//! kept as a complete, tested port rather than wired into a synthetic caller.
//!
//! eve `cli/shutdown.test.ts` — **adapted** (Node-runtime-internal: `process.listenerCount` has
//! no Rust/tokio equivalent, since you cannot query how many signal handlers are installed):
//! "removes its process listeners when disposed"; "removes listeners when an owned server stops
//! itself".

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// Signal/lease bookkeeping for one running command (eve `CommandLifecycle`, minus OS listener
/// installation and the `exitAfterMs` force-exit backstop — neither is exercised by
/// `cli/shutdown.test.ts`).
#[derive(Default)]
pub struct ShutdownLifecycle {
    stop_requested: AtomicBool,
    terminal_lease_depth: AtomicUsize,
}

/// Held while an inherited-stdio subprocess owns the terminal (eve's `withTerminalLease`); drop
/// to release it. Returned by [`ShutdownLifecycle::begin_terminal_lease`].
pub struct TerminalLease<'a> {
    lifecycle: &'a ShutdownLifecycle,
}

impl Drop for TerminalLease<'_> {
    fn drop(&mut self) {
        self.lifecycle
            .terminal_lease_depth
            .fetch_sub(1, Ordering::SeqCst);
    }
}

impl ShutdownLifecycle {
    pub fn new() -> Self {
        Self::default()
    }

    /// `true` once a signal or [`Self::request_stop`] has been recorded.
    pub fn stop_requested(&self) -> bool {
        self.stop_requested.load(Ordering::SeqCst)
    }

    /// eve `handleSignal`: ignored while a terminal lease is held, otherwise requests a stop.
    /// Returns whether the signal actually requested a stop.
    pub fn handle_signal(&self) -> bool {
        if self.terminal_lease_depth.load(Ordering::SeqCst) > 0 {
            return false;
        }
        self.request_stop()
    }

    /// eve `requestStop`/`stop`'s `if (stopRequested) return` guard. Idempotent: only the call
    /// that actually transitions to stopped returns `true`.
    pub fn request_stop(&self) -> bool {
        self.stop_requested
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// eve `withTerminalLease`: signals are ignored for as long as the returned [`TerminalLease`]
    /// is held.
    pub fn begin_terminal_lease(&self) -> TerminalLease<'_> {
        self.terminal_lease_depth.fetch_add(1, Ordering::SeqCst);
        TerminalLease { lifecycle: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve `cli/shutdown.test.ts`: "ignores terminal signals while a subprocess owns the
    /// terminal".
    #[test]
    fn ignores_terminal_signals_while_a_subprocess_owns_the_terminal() {
        let lifecycle = ShutdownLifecycle::new();
        let lease = lifecycle.begin_terminal_lease();

        assert!(!lifecycle.handle_signal());
        drop(lease);

        // eve: `stopped` is still pending right after the lease clears — the signal that arrived
        // during the lease is not retroactively applied.
        assert!(!lifecycle.stop_requested());

        assert!(lifecycle.handle_signal());
        assert!(lifecycle.stop_requested());
    }

    #[test]
    fn a_second_signal_does_not_re_request_a_stop() {
        let lifecycle = ShutdownLifecycle::new();
        assert!(lifecycle.handle_signal());
        assert!(!lifecycle.handle_signal());
        assert!(lifecycle.stop_requested());
    }
}
