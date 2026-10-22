//! Bound native SSE frames before handing complete UTF-8 data to the common syntax parser.
use adam_definitions::context::CancelToken;
use bytes::Bytes;
use futures::{Stream, StreamExt};

use crate::sse::{SseEvent, SseParser};
use crate::{ModelError, ModelResult};

const EVENT_LIMIT: usize = 1024 * 1024;

fn invalid(message: &str) -> ModelError {
    ModelError::Parse {
        provider: "mistral.chat".into(),
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mixed_crlf_and_lf_boundaries_do_not_drop_adjacent_events() {
        let input = b"data: one\n\r\ndata: two\r\n\ndata: three\r\n\r\n";
        let received: Vec<_> = events(futures::stream::iter([Ok(Bytes::from_static(input))]), None)
            .map(|event| event.unwrap().data)
            .collect()
            .await;
        assert_eq!(received, ["one", "two", "three"]);
    }

    #[tokio::test]
    async fn fragmented_utf8_is_preserved_and_invalid_utf8_is_rejected() {
        let chunks = "data: café 🦀\n\n"
            .as_bytes()
            .iter()
            .map(|byte| Ok(Bytes::from(vec![*byte])))
            .collect::<Vec<_>>();
        let received: Vec<_> = events(futures::stream::iter(chunks), None)
            .map(|event| event.unwrap().data)
            .collect()
            .await;
        assert_eq!(received, ["café 🦀"]);
        for tail in [b"\n\n".as_slice(), b"".as_slice()] {
            let mut invalid = b"data: ".to_vec();
            invalid.push(255);
            invalid.extend_from_slice(tail);
            let received: Vec<_> = events(futures::stream::iter([Ok(Bytes::from(invalid))]), None)
                .collect()
                .await;
            assert!(
                matches!(&received[0], Err(ModelError::Parse{message,..}) if message.contains("Invalid UTF-8"))
            );
        }
    }

    #[tokio::test]
    async fn ready_eof_cannot_hide_preexisting_cancellation_and_transport_errors_propagate() {
        let token = CancelToken::new();
        token.cancel();
        let received: Vec<_> = events(futures::stream::empty(), Some(token))
            .collect()
            .await;
        assert!(matches!(&received[0], Err(ModelError::Aborted)));
        let received: Vec<_> = events(
            futures::stream::iter([Err(ModelError::other("synthetic disconnected peer"))]),
            None,
        )
        .collect()
        .await;
        assert!(
            matches!(&received[0], Err(ModelError::Other(message)) if message == "synthetic disconnected peer")
        );
    }
}

#[derive(Default)]
struct Frame {
    bytes: Vec<u8>,
}
impl Frame {
    fn feed(&mut self, chunk: &Bytes, offset: &mut usize) -> ModelResult<Option<SseEvent>> {
        while *offset < chunk.len() {
            if self.bytes.len() == EVENT_LIMIT {
                return Err(invalid(
                    "Mistral SSE event exceeds the response size limit.",
                ));
            }
            self.bytes.push(chunk[*offset]);
            *offset += 1;
            // The terminating empty line can independently use LF or CRLF.
            if (self.bytes.ends_with(b"\n\n") || self.bytes.ends_with(b"\n\r\n"))
                && let Some(event) = self.decode(false)?
            {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }
    fn decode(&mut self, eof: bool) -> ModelResult<Option<SseEvent>> {
        std::str::from_utf8(&self.bytes)
            .map_err(|_| invalid("Invalid UTF-8 in Mistral SSE event."))?;
        let mut parser = SseParser::new();
        let mut event = parser.feed(&self.bytes).into_iter().next();
        if event.is_none() && eof {
            event = parser.finish().into_iter().next();
        }
        self.bytes.clear();
        Ok(event)
    }
}

pub(super) fn events<S>(
    bytes: S,
    abort: Option<CancelToken>,
) -> impl Stream<Item = ModelResult<SseEvent>>
where
    S: Stream<Item = ModelResult<Bytes>> + Send + 'static,
{
    futures::stream::unfold(
        (Box::pin(bytes), Bytes::new(), 0, Frame::default(), false),
        move |(mut stream, mut chunk, mut offset, mut frame, mut finished)| {
            let abort = abort.clone();
            async move {
                loop {
                    if finished {
                        return None;
                    }
                    if abort.as_ref().is_some_and(CancelToken::is_cancelled) {
                        return Some((
                            Err(ModelError::Aborted),
                            (stream, chunk, offset, frame, true),
                        ));
                    }
                    match frame.feed(&chunk, &mut offset) {
                        Ok(Some(event)) => {
                            return Some((Ok(event), (stream, chunk, offset, frame, false)));
                        }
                        Err(error) => {
                            return Some((Err(error), (stream, chunk, offset, frame, true)));
                        }
                        Ok(None) => {}
                    }
                    let next = match &abort {
                        Some(token) => tokio::select! {
                            biased;
                            _ = token.cancelled() => return Some((Err(ModelError::Aborted), (stream, chunk, offset, frame, true))),
                            next = stream.next() => next,
                        },
                        None => stream.next().await,
                    };
                    match next {
                        Some(Ok(next)) => {
                            chunk = next;
                            offset = 0;
                        }
                        Some(Err(error)) => {
                            return Some((Err(error), (stream, chunk, offset, frame, true)));
                        }
                        None => {
                            finished = true;
                            match frame.decode(true) {
                                Ok(Some(event)) => {
                                    return Some((
                                        Ok(event),
                                        (stream, chunk, offset, frame, finished),
                                    ));
                                }
                                Err(error) => {
                                    return Some((
                                        Err(error),
                                        (stream, chunk, offset, frame, finished),
                                    ));
                                }
                                Ok(None) => {}
                            }
                        }
                    }
                }
            }
        },
    )
}
