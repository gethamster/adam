//! Rejects an ACP stdio line before an unbounded line buffer could grow without limit
//! (`acp/line-limit.ts`).

use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};

/// Default cap on the number of bytes between two `\n` bytes on an ACP stdio connection.
pub const ACP_MAX_LINE_BYTES: usize = 10 * 1024 * 1024;

/// Wraps an [`AsyncRead`] so that a line (bytes between two `\n`, or before the first) longer
/// than `maximum_bytes` ends the stream with an error instead of growing an NDJSON line buffer
/// without bound (`limitAcpLineBytes`).
pub struct LineLimitedRead<R> {
    inner: R,
    maximum_bytes: usize,
    current_line_bytes: usize,
    errored: bool,
}

impl<R> LineLimitedRead<R> {
    pub fn new(inner: R) -> Self {
        Self::with_limit(inner, ACP_MAX_LINE_BYTES)
    }

    pub fn with_limit(inner: R, maximum_bytes: usize) -> Self {
        Self {
            inner,
            maximum_bytes,
            current_line_bytes: 0,
            errored: false,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for LineLimitedRead<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.errored {
            return Poll::Ready(Ok(()));
        }
        let filled_before = buf.filled().len();
        let inner = Pin::new(&mut self.inner);
        match inner.poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let chunk = &buf.filled()[filled_before..];
                for &byte in chunk {
                    if byte == b'\n' {
                        self.current_line_bytes = 0;
                        continue;
                    }
                    self.current_line_bytes += 1;
                    if self.current_line_bytes > self.maximum_bytes {
                        self.errored = true;
                        buf.set_filled(filled_before);
                        let maximum_bytes = self.maximum_bytes;
                        return Poll::Ready(Err(std::io::Error::other(format!(
                            "ACP message exceeds the {maximum_bytes}-byte line limit."
                        ))));
                    }
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn passes_short_lines_through_unchanged() {
        let mut reader = LineLimitedRead::with_limit(&b"hello\nworld\n"[..], 100);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"hello\nworld\n");
    }

    #[tokio::test]
    async fn rejects_a_line_longer_than_the_limit() {
        let data = "x".repeat(50);
        let mut reader = LineLimitedRead::with_limit(data.as_bytes(), 10);
        let mut out = Vec::new();
        let error = reader.read_to_end(&mut out).await.unwrap_err();
        assert!(error.to_string().contains("10-byte line limit"));
    }

    #[tokio::test]
    async fn resets_the_counter_at_each_newline() {
        let mut data = "x".repeat(10);
        data.push('\n');
        data.push_str(&"y".repeat(10));
        data.push('\n');
        let mut reader = LineLimitedRead::with_limit(data.as_bytes(), 10);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.unwrap();
        assert_eq!(out.len(), data.len());
    }
}
