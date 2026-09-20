//! An in-memory `brush_core::openfiles::Stream` used to capture one command invocation's
//! stdout/stderr without touching a real OS file descriptor.
//!
//! `brush-core` has no notion of "run this command and give me its output as a value" — it only
//! knows how to write to whatever `OpenFile` is wired to fd 1/2 for the duration of a
//! `run_string` call. Wiring a real OS pipe per invocation would work but would force every
//! [`crate::interpreter::ShellInterpreter::run`] call to be serialized through a pipe reader
//! thread; an in-memory buffer avoids that and, since it is a plain `Vec<u8>` behind a mutex
//! rather than a real fd, lets multiple sandbox sessions in the same process run bash commands
//! concurrently without contending on shared kernel pipe buffers.

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};

use brush_core::error;
use brush_core::openfiles::{OpenFile, Stream};

/// A growable, shareable byte buffer that can be handed to `brush-core` as an `OpenFile::Stream`
/// and later drained by the caller once the command has finished.
#[derive(Clone, Default)]
pub struct CaptureBuffer {
    inner: Arc<Mutex<Vec<u8>>>,
}

impl CaptureBuffer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Wraps this buffer as an `OpenFile` suitable for `ExecutionParameters::set_fd`.
    pub fn open_file(&self) -> OpenFile {
        OpenFile::Stream(Box::new(self.clone()))
    }

    /// Takes the accumulated bytes, leaving the buffer empty.
    pub fn drain(&self) -> Vec<u8> {
        std::mem::take(
            &mut self
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
        )
    }
}

/// A fixed, read-only byte source used to feed a command's stdin from bytes already available
/// up front (`SandboxSpawnOptions::stdin`); writes are accepted and discarded rather than
/// rejected, matching a real terminal's stdin, which silently ignores an attempt to `write!` to
/// it from inside the shell.
#[derive(Clone, Default)]
pub struct StdinSource {
    inner: Arc<Mutex<io::Cursor<Vec<u8>>>>,
}

impl StdinSource {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(io::Cursor::new(bytes))),
        }
    }

    pub fn open_file(&self) -> OpenFile {
        OpenFile::Stream(Box::new(self.clone()))
    }
}

impl Read for CaptureBuffer {
    fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
        // Nothing has ever been written back into a capture buffer meant for stdout/stderr; a
        // read attempt (e.g. a builtin that mistakenly treats fd 1 as readable) simply sees EOF.
        Ok(0)
    }
}

impl Write for CaptureBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Stream for CaptureBuffer {
    fn clone_box(&self) -> Box<dyn Stream> {
        Box::new(self.clone())
    }

    #[cfg(unix)]
    fn try_clone_to_owned(&self) -> Result<std::os::fd::OwnedFd, error::Error> {
        error::unimp("in-memory sandbox capture stream has no OS file descriptor")
    }

    #[cfg(unix)]
    fn try_borrow_as_fd(&self) -> Result<std::os::fd::BorrowedFd<'_>, error::Error> {
        error::unimp("in-memory sandbox capture stream has no OS file descriptor")
    }
}

impl Read for StdinSource {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .read(buf)
    }
}

impl Write for StdinSource {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Stream for StdinSource {
    fn clone_box(&self) -> Box<dyn Stream> {
        Box::new(self.clone())
    }

    #[cfg(unix)]
    fn try_clone_to_owned(&self) -> Result<std::os::fd::OwnedFd, error::Error> {
        error::unimp("in-memory sandbox stdin stream has no OS file descriptor")
    }

    #[cfg(unix)]
    fn try_borrow_as_fd(&self) -> Result<std::os::fd::BorrowedFd<'_>, error::Error> {
        error::unimp("in-memory sandbox stdin stream has no OS file descriptor")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capture_buffer_accumulates_writes_and_can_be_taken() {
        let mut buf = CaptureBuffer::new();
        buf.write_all(b"hello ").unwrap();
        buf.write_all(b"world").unwrap();
        assert_eq!(buf.drain(), b"hello world");
        // Draining leaves it empty for reuse.
        assert_eq!(buf.drain(), Vec::<u8>::new());
    }

    #[test]
    fn stdin_source_yields_preloaded_bytes() {
        let mut source = StdinSource::new(b"input".to_vec());
        let mut out = Vec::new();
        source.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"input");
    }
}
