//! Turning raw subprocess chunks into prompt-safe lines
//! (eve `setup/primitives/process-output.ts`).

use std::sync::Arc;

/// The output stream that emitted one subprocess line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProcessOutputStream {
    Stdout,
    Stderr,
}

impl ProcessOutputStream {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

/// A complete line emitted by a child process for parent-owned rendering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessOutputLine {
    pub stream: ProcessOutputStream,
    pub text: String,
}

/// Receives complete output lines while a parent-owned CLI flow runs a child.
pub type ProcessOutputHandler = Arc<dyn Fn(&ProcessOutputLine) + Send + Sync>;

/// Accumulates partial chunks until they can be emitted as prompt-safe lines.
///
/// Converts raw stdout and stderr chunks into complete lines while preserving
/// blank lines. Carriage returns emitted by progress renderers become new
/// parent-rendered lines.
pub struct ProcessOutputBuffer {
    on_output: ProcessOutputHandler,
    stdout_remainder: String,
    stderr_remainder: String,
}

impl ProcessOutputBuffer {
    pub fn new(on_output: ProcessOutputHandler) -> Self {
        Self {
            on_output,
            stdout_remainder: String::new(),
            stderr_remainder: String::new(),
        }
    }

    fn remainder(&mut self, stream: ProcessOutputStream) -> &mut String {
        match stream {
            ProcessOutputStream::Stdout => &mut self.stdout_remainder,
            ProcessOutputStream::Stderr => &mut self.stderr_remainder,
        }
    }

    pub fn write(&mut self, stream: ProcessOutputStream, chunk: &[u8]) {
        let text = String::from_utf8_lossy(chunk);
        let mut combined = std::mem::take(self.remainder(stream));
        combined.push_str(&text);
        let mut lines = split_lines(&combined);
        // The final element is the incomplete tail, kept for the next chunk.
        let tail = lines.pop().unwrap_or_default();
        for line in lines {
            (self.on_output)(&ProcessOutputLine { stream, text: line });
        }
        *self.remainder(stream) = tail;
    }

    pub fn flush(&mut self) {
        for stream in [ProcessOutputStream::Stdout, ProcessOutputStream::Stderr] {
            let text = std::mem::take(self.remainder(stream));
            if !text.is_empty() {
                (self.on_output)(&ProcessOutputLine { stream, text });
            }
        }
    }
}

/// Splits on `\r\n`, `\r` and `\n`, keeping the (possibly empty) trailing
/// fragment as the last element — the same semantics as eve's regex split.
fn split_lines(text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                lines.push(std::mem::take(&mut current));
            }
            '\n' => lines.push(std::mem::take(&mut current)),
            other => current.push(other),
        }
    }
    lines.push(current);
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn collector() -> (ProcessOutputHandler, Arc<Mutex<Vec<ProcessOutputLine>>>) {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&lines);
        let handler: ProcessOutputHandler = Arc::new(move |line: &ProcessOutputLine| {
            captured.lock().expect("lock").push(line.clone());
        });
        (handler, lines)
    }

    #[test]
    fn emits_complete_lines_and_holds_the_tail() {
        let (handler, lines) = collector();
        let mut buffer = ProcessOutputBuffer::new(handler);
        buffer.write(ProcessOutputStream::Stdout, b"one\ntw");
        assert_eq!(lines.lock().expect("lock").len(), 1);
        buffer.write(ProcessOutputStream::Stdout, b"o\n");
        let captured = lines.lock().expect("lock").clone();
        assert_eq!(
            captured.iter().map(|l| l.text.clone()).collect::<Vec<_>>(),
            vec!["one".to_string(), "two".to_string()]
        );
    }

    #[test]
    fn preserves_blank_lines() {
        let (handler, lines) = collector();
        let mut buffer = ProcessOutputBuffer::new(handler);
        buffer.write(ProcessOutputStream::Stdout, b"a\n\nb\n");
        let captured = lines.lock().expect("lock").clone();
        assert_eq!(
            captured.iter().map(|l| l.text.clone()).collect::<Vec<_>>(),
            vec!["a".to_string(), String::new(), "b".to_string()]
        );
    }

    #[test]
    fn treats_carriage_returns_as_line_breaks() {
        let (handler, lines) = collector();
        let mut buffer = ProcessOutputBuffer::new(handler);
        buffer.write(ProcessOutputStream::Stderr, b"progress 1\rprogress 2\r\n");
        let captured = lines.lock().expect("lock").clone();
        assert_eq!(
            captured.iter().map(|l| l.text.clone()).collect::<Vec<_>>(),
            vec!["progress 1".to_string(), "progress 2".to_string()]
        );
        assert!(
            captured
                .iter()
                .all(|l| l.stream == ProcessOutputStream::Stderr)
        );
    }

    #[test]
    fn flush_emits_the_held_tail_once() {
        let (handler, lines) = collector();
        let mut buffer = ProcessOutputBuffer::new(handler);
        buffer.write(ProcessOutputStream::Stdout, b"tail");
        buffer.flush();
        buffer.flush();
        assert_eq!(lines.lock().expect("lock").len(), 1);
    }
}
