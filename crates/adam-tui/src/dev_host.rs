//! What a local dev host hands the TUI besides the server URL: the agent process's captured
//! output and the per-process diagnostic recorder.
//!
//! eve's TUI runs in the dev server's own process and monkeypatches `process.stdout` /
//! `process.stderr` (`captureForeignOutput`), and `eve dev` creates the diagnostics recorder and
//! passes it as the renderer's `diagnostics` option. adam's dev supervisor owns the worker
//! processes, so it forwards their output (and its own rebuild lifecycle lines) through a
//! [`CapturedOutputFeed`], which the runner pumps into
//! [`crate::terminal_renderer::TerminalRenderer::capture_output`], and attaches its recorder with
//! [`crate::terminal_renderer::TerminalRenderer::set_diagnostics`].

use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::diagnostics::DevDiagnostics;
use crate::terminal_renderer::CapturedOutputSource;

/// One captured chunk: which stream it came from, and its text (line breaks included).
pub type CapturedChunk = (CapturedOutputSource, String);

/// The writing end of a [`CapturedOutputFeed`].
#[derive(Clone, Debug)]
pub struct CapturedOutputSender(mpsc::UnboundedSender<CapturedChunk>);

impl CapturedOutputSender {
    /// Forwards one chunk. Returns `false` once the TUI has gone away.
    pub fn send(&self, source: CapturedOutputSource, text: impl Into<String>) -> bool {
        self.0.send((source, text.into())).is_ok()
    }

    /// Whether the reading end is still attached.
    #[must_use]
    pub fn is_open(&self) -> bool {
        !self.0.is_closed()
    }
}

/// The reading end: taken once by the runner that paints the chunks.
#[derive(Clone, Default)]
pub struct CapturedOutputFeed(Arc<Mutex<Option<mpsc::UnboundedReceiver<CapturedChunk>>>>);

impl std::fmt::Debug for CapturedOutputFeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapturedOutputFeed")
            .field("attached", &self.0.lock().is_some())
            .finish()
    }
}

impl CapturedOutputFeed {
    /// A connected sender and feed.
    #[must_use]
    pub fn channel() -> (CapturedOutputSender, Self) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (
            CapturedOutputSender(sender),
            Self(Arc::new(Mutex::new(Some(receiver)))),
        )
    }

    /// Takes the receiver; `None` once taken.
    #[must_use]
    pub fn take(&self) -> Option<mpsc::UnboundedReceiver<CapturedChunk>> {
        self.0.lock().take()
    }
}

/// The local dev host's hand-off to the TUI (see the module docs). Empty for a remote session.
#[derive(Clone, Default)]
pub struct DevHost {
    /// The agent process's captured stdout/stderr and the supervisor's own lines.
    pub output: Option<CapturedOutputFeed>,
    /// The per-process diagnostic recorder.
    pub diagnostics: Option<Arc<dyn DevDiagnostics>>,
}

impl std::fmt::Debug for DevHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DevHost")
            .field("output", &self.output)
            .field("diagnostics", &self.diagnostics.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_feed_hands_its_chunks_to_the_one_reader_that_takes_it() {
        let (sender, feed) = CapturedOutputFeed::channel();
        assert!(sender.send(CapturedOutputSource::Stdout, "hello\n"));
        let mut receiver = feed.take().expect("the receiver");
        assert!(feed.take().is_none());
        assert_eq!(
            receiver.recv().await,
            Some((CapturedOutputSource::Stdout, "hello\n".to_string()))
        );
        drop(receiver);
        assert!(!sender.is_open());
        assert!(!sender.send(CapturedOutputSource::Stderr, "gone\n"));
    }
}
