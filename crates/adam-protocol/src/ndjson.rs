//! Newline-delimited JSON framing (`execution/ndjson-stream.ts`, `protocol/message.ts::encodeMessageStreamEvent`).

use bytes::{Bytes, BytesMut};

/// Incremental NDJSON decoder: feed bytes, receive parsed values line by line.
///
/// Blank lines (heartbeats) are skipped. A trailing unterminated line is returned by
/// [`NdjsonDecoder::finish`].
#[derive(Debug, Default)]
pub struct NdjsonDecoder {
    buffer: BytesMut,
}

impl NdjsonDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends bytes and returns every complete line parsed so far.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Result<serde_json::Value, serde_json::Error>> {
        self.buffer.extend_from_slice(bytes);
        let mut out = Vec::new();
        while let Some(newline) = self.buffer.iter().position(|b| *b == b'\n') {
            let line = self.buffer.split_to(newline + 1);
            let text = String::from_utf8_lossy(&line[..newline]);
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                out.push(serde_json::from_str(trimmed));
            }
        }
        out
    }

    /// Flushes a trailing unterminated line at end of stream.
    pub fn finish(&mut self) -> Option<Result<serde_json::Value, serde_json::Error>> {
        let rest = self.buffer.split();
        let text = String::from_utf8_lossy(&rest);
        let trimmed = text.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(serde_json::from_str(trimmed))
        }
    }

    /// Bytes buffered without a terminating newline.
    pub fn pending_len(&self) -> usize {
        self.buffer.len()
    }
}

/// Encodes one JSON-serializable value as a single NDJSON line (`${JSON.stringify(v)}\n`).
pub fn encode_ndjson_line<T: serde::Serialize>(value: &T) -> Bytes {
    let mut out = serde_json::to_vec(value).expect("protocol values serialize");
    out.push(b'\n');
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_lines_across_chunk_boundaries_and_skips_heartbeats() {
        let mut decoder = NdjsonDecoder::new();
        assert!(decoder.push(b"{\"a\":").is_empty());
        let first = decoder.push(b"1}\n\n  \n{\"b\":2}\n{\"c\"");
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].as_ref().unwrap()["a"], 1);
        assert_eq!(first[1].as_ref().unwrap()["b"], 2);
        let tail = decoder.push(b":3}");
        assert!(tail.is_empty());
        assert_eq!(decoder.finish().unwrap().unwrap()["c"], 3);
        assert!(decoder.finish().is_none());
    }

    #[test]
    fn encodes_one_line_per_value() {
        assert_eq!(
            &encode_ndjson_line(&serde_json::json!({"x": 1}))[..],
            b"{\"x\":1}\n"
        );
    }
}
