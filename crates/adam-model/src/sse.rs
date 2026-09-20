//! A minimal Server-Sent Events parser over a byte stream.

use bytes::Bytes;
use futures::{Stream, StreamExt};

/// One SSE event.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SseEvent {
    pub event: Option<String>,
    pub data: String,
    pub id: Option<String>,
}

/// Incremental parser: feed chunks, drain complete events.
#[derive(Debug, Default)]
pub struct SseParser {
    buffer: String,
    pending: Vec<SseEvent>,
    current: SseEvent,
    has_data: bool,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds bytes and returns the events completed by this chunk.
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        self.buffer.push_str(&String::from_utf8_lossy(chunk));
        while let Some(newline) = self.buffer.find('\n') {
            let line = self.buffer[..newline].trim_end_matches('\r').to_string();
            self.buffer.drain(..=newline);
            self.push_line(&line);
        }
        std::mem::take(&mut self.pending)
    }

    /// Flushes a trailing event that was not terminated by a blank line.
    pub fn finish(&mut self) -> Vec<SseEvent> {
        if !self.buffer.is_empty() {
            let line = std::mem::take(&mut self.buffer);
            self.push_line(line.trim_end_matches('\r'));
        }
        if self.has_data {
            self.dispatch();
        }
        std::mem::take(&mut self.pending)
    }

    fn push_line(&mut self, line: &str) {
        if line.is_empty() {
            if self.has_data {
                self.dispatch();
            }
            return;
        }
        if line.starts_with(':') {
            return;
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (line, ""),
        };
        match field {
            "event" => self.current.event = Some(value.to_string()),
            "data" => {
                if self.has_data {
                    self.current.data.push('\n');
                }
                self.current.data.push_str(value);
                self.has_data = true;
            }
            "id" => self.current.id = Some(value.to_string()),
            _ => {}
        }
    }

    fn dispatch(&mut self) {
        let event = std::mem::take(&mut self.current);
        self.has_data = false;
        self.pending.push(event);
    }
}

/// Adapts a byte stream into an event stream.
pub fn sse_events<S, E>(bytes: S) -> impl Stream<Item = Result<SseEvent, E>>
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: Send + 'static,
{
    let parser = SseParser::new();
    let stream = bytes.map(Some).chain(futures::stream::once(async { None }));
    futures::stream::unfold(
        (
            Box::pin(stream),
            parser,
            std::collections::VecDeque::new(),
            false,
        ),
        |(mut stream, mut parser, mut queue, mut done)| async move {
            loop {
                if let Some(event) = queue.pop_front() {
                    return Some((Ok(event), (stream, parser, queue, done)));
                }
                if done {
                    return None;
                }
                match stream.next().await {
                    Some(Some(Ok(chunk))) => queue.extend(parser.feed(&chunk)),
                    Some(Some(Err(error))) => {
                        done = true;
                        return Some((Err(error), (stream, parser, queue, done)));
                    }
                    Some(None) | None => {
                        done = true;
                        queue.extend(parser.finish());
                    }
                }
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_events_across_chunks() {
        let mut parser = SseParser::new();
        let first = parser.feed(b"event: message_start\ndata: {\"a\":");
        assert!(first.is_empty());
        let second = parser.feed(b"1}\n\n: comment\ndata: x\ndata: y\n\n");
        assert_eq!(second.len(), 2);
        assert_eq!(second[0].event.as_deref(), Some("message_start"));
        assert_eq!(second[0].data, "{\"a\":1}");
        assert_eq!(second[1].data, "x\ny");
        assert_eq!(second[1].event, None);
        let trailing = parser.feed(b"data: [DONE]");
        assert!(trailing.is_empty());
        assert_eq!(parser.finish()[0].data, "[DONE]");
    }

    #[tokio::test]
    async fn streams_events() {
        let chunks = vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"data: a\n\n")),
            Ok(Bytes::from_static(b"data: b\n\n")),
        ];
        let events: Vec<_> = sse_events(futures::stream::iter(chunks))
            .map(|event| event.unwrap().data)
            .collect()
            .await;
        assert_eq!(events, vec!["a", "b"]);
    }
}
