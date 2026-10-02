//! The terminal event source the renderer's key reader consumes.
//!
//! eve's `TerminalRenderer` subscribes to `process.stdin`'s `data` events (`#attachInput` /
//! `#feedRaw`), decodes the raw bytes into keys, and hands each key to whichever consumer is
//! installed at the time — the prompt editor, a question panel, or an embedded setup flow's
//! picker. adam keeps the decoding in `crossterm` and the routing in
//! [`crate::terminal_renderer::TerminalRenderer`]: this module only names the event stream
//! type, so the real terminal (`crossterm::event::EventStream`) and a test's injected stream
//! travel the same path through [`crate::terminal_renderer::TerminalRenderer::attach_input`].

use std::pin::Pin;

use crossterm::event::Event;
use futures::Stream;

/// A stream of decoded terminal events: key presses, bracketed pastes and resizes.
pub type TerminalEventStream = Pin<Box<dyn Stream<Item = std::io::Result<Event>> + Send>>;

/// The host terminal's own event stream (stdin, decoded by `crossterm`).
///
/// The caller is expected to hold a [`crate::screen::HostTerminalMode`] for as long as this is
/// read, so key presses arrive unbuffered.
#[must_use = "Poll the event stream to receive terminal input"]
pub fn host_event_stream() -> TerminalEventStream {
    Box::pin(crossterm::event::EventStream::new())
}
