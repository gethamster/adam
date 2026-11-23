//! Stream 27 complete-line framing, classification, durable positions, and materialization.

use serde::{Deserialize, Serialize};

use crate::{DeliveryReadError, DeliveryReceipt, JsonValue};

pub const MAX_SESSION_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const EPOCH: &str = "1970-01-01T00:00:00.000Z";

/// Immutable publisher-stamped owners; missing owners are never inferred from latest activity.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionScope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_id: Option<String>,
}

/// A recognized record envelope; payload validation belongs to its owning projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionRecord {
    #[serde(rename = "type")]
    pub record_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<SessionScope>,
    pub data: JsonValue,
}

/// Every fact of one semantic transition, retaining unknown fact slots and their indexes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommitLine {
    pub at: String,
    pub facts: Vec<JsonValue>,
}

/// An optional preview, independent of durable completion facts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProgressLine {
    pub progress: JsonValue,
}

/// One physical durable line, never split into separate commits during observation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StoredSessionLine {
    Commit(CommitLine),
    Progress(ProgressLine),
}

/// Physical fact identity within a named stream 27 projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SessionFactPosition {
    pub line: u64,
    pub index: usize,
}

/// Read metadata; only the last recognized record completes handling of a line.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionFactMeta {
    pub at: String,
    pub end_of_line: bool,
    pub position: SessionFactPosition,
}

/// A recognized durable record with its original line and fact position.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionStreamFact {
    #[serde(flatten)]
    pub record: SessionRecord,
    pub meta: SessionFactMeta,
}

/// Transport notifications occupy no durable line position.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "$eve")]
pub enum SessionTransportRecord {
    #[serde(rename = "position")]
    Position { next: u64 },
    #[serde(rename = "heartbeat")]
    Heartbeat,
    #[serde(rename = "stream.lease-ended")]
    LeaseEnded,
    #[serde(rename = "stream.ended")]
    StreamEnded,
}

/// Classification distinguishes an invalid stored slot from an unknown transport notification.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionLineRecord {
    Commit(CommitLine),
    Progress(ProgressLine),
    Transport(SessionTransportRecord),
    UnknownTransport(String),
    Invalid(JsonValue),
}

/// Classifies the frozen wire shapes without interpreting public facts as execution authority.
pub fn classify_session_line(value: JsonValue) -> SessionLineRecord {
    let Some(object) = value.as_object() else {
        return SessionLineRecord::Invalid(value);
    };
    if let Some(name) = object.get("$eve").and_then(JsonValue::as_str) {
        let record = match name {
            "position" => object
                .get("next")
                .and_then(JsonValue::as_u64)
                .filter(|next| *next <= MAX_SAFE_INTEGER)
                .map(|next| SessionTransportRecord::Position { next }),
            "heartbeat" => Some(SessionTransportRecord::Heartbeat),
            "stream.lease-ended" => Some(SessionTransportRecord::LeaseEnded),
            "stream.ended" => Some(SessionTransportRecord::StreamEnded),
            _ => None,
        };
        return record
            .map(SessionLineRecord::Transport)
            .unwrap_or_else(|| SessionLineRecord::UnknownTransport(name.to_owned()));
    }
    if let (Some(at), Some(facts)) = (
        object.get("at").and_then(JsonValue::as_str),
        object.get("facts").and_then(JsonValue::as_array),
    ) {
        return SessionLineRecord::Commit(CommitLine {
            at: at.to_owned(),
            facts: facts.clone(),
        });
    }
    if let Some(progress) = object
        .get("progress")
        .filter(|value| value.is_object() || value.is_array())
    {
        return SessionLineRecord::Progress(ProgressLine {
            progress: progress.clone(),
        });
    }
    SessionLineRecord::Invalid(value)
}

/// Recognized delivery-result families only; this is not the entire call/task protocol catalog.
pub fn is_delivery_record_type(record_type: &str) -> bool {
    matches!(
        record_type,
        "session.started"
            | "session.ended"
            | "delivery.admitted"
            | "delivery.consumed"
            | "delivery.settled"
            | "turn.started"
            | "turn.paused"
            | "turn.settled"
            | "content.completed"
            | "content.delta"
            | "interaction.opened"
            | "interaction.settled"
            | "response.submitted"
            | "response.admitted"
            | "response.settled"
    )
}

/// Materializes recognized records while retaining their original indexes among unknown facts.
pub fn materialize_session_line(
    line: &StoredSessionLine,
    position: u64,
    progress_at: &str,
) -> Vec<SessionStreamFact> {
    let (at, records): (&str, &[JsonValue]) = match line {
        StoredSessionLine::Commit(line) => (&line.at, &line.facts),
        StoredSessionLine::Progress(line) => (progress_at, std::slice::from_ref(&line.progress)),
    };
    let mut facts: Vec<_> = records
        .iter()
        .enumerate()
        .filter_map(|(index, raw)| {
            let record: SessionRecord = serde_json::from_value(raw.clone()).ok()?;
            is_delivery_record_type(&record.record_type).then(|| SessionStreamFact {
                record,
                meta: SessionFactMeta {
                    at: at.to_owned(),
                    end_of_line: false,
                    position: SessionFactPosition {
                        line: position,
                        index,
                    },
                },
            })
        })
        .collect();
    if let Some(last) = facts.last_mut() {
        last.meta.end_of_line = true;
    }
    facts
}

/// One framed observation, including coverage for lines with no recognized records.
#[derive(Clone, Debug, PartialEq)]
pub struct MaterializedSessionLine {
    pub line: Option<u64>,
    pub stored: Option<StoredSessionLine>,
    pub facts: Vec<SessionStreamFact>,
    pub next_line: u64,
    pub transport: Option<SessionTransportRecord>,
}

/// Complete-record cursor; consumers persist coverage only after handling the returned whole line.
#[derive(Clone, Debug)]
pub struct SessionLineReader {
    next_line: u64,
    last_at: String,
}

impl SessionLineReader {
    pub fn new(next_line: u64) -> Self {
        Self {
            next_line,
            last_at: EPOCH.into(),
        }
    }
    pub fn next_line(&self) -> u64 {
        self.next_line
    }

    pub fn read(&mut self, value: JsonValue) -> Result<MaterializedSessionLine, DeliveryReadError> {
        let mut read = MaterializedSessionLine {
            line: None,
            stored: None,
            facts: vec![],
            next_line: self.next_line,
            transport: None,
        };
        let stored = match classify_session_line(value) {
            SessionLineRecord::Commit(line) => {
                self.last_at.clone_from(&line.at);
                Some(StoredSessionLine::Commit(line))
            }
            SessionLineRecord::Progress(line) => Some(StoredSessionLine::Progress(line)),
            SessionLineRecord::Invalid(_) => None,
            SessionLineRecord::Transport(record) => {
                if let SessionTransportRecord::Position { next } = &record {
                    if *next < self.next_line {
                        return Err(DeliveryReadError::InvalidLine(
                            "position marker moved backwards".into(),
                        ));
                    }
                    self.next_line = *next;
                }
                read.next_line = self.next_line;
                read.transport = Some(record);
                return Ok(read);
            }
            SessionLineRecord::UnknownTransport(_) => return Ok(read),
        };
        let position = self.next_line;
        self.next_line = position
            .checked_add(1)
            .ok_or_else(|| DeliveryReadError::InvalidLine("line position overflow".into()))?;
        read.line = Some(position);
        read.next_line = self.next_line;
        if let Some(stored) = stored {
            read.facts = materialize_session_line(&stored, position, &self.last_at);
            read.stored = Some(stored);
        }
        Ok(read)
    }
}

/// Frames arbitrary byte chunks without advancing a cursor for an incomplete final line.
#[derive(Clone, Debug, Default)]
pub struct SessionLineDecoder {
    pending: Vec<u8>,
}

impl SessionLineDecoder {
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<JsonValue>, DeliveryReadError> {
        let mut pending = self.pending.clone();
        pending.extend_from_slice(bytes);
        let mut values = Vec::new();
        let mut start = 0;
        for (index, byte) in pending.iter().enumerate() {
            if *byte != b'\n' {
                continue;
            }
            let size = index + 1 - start;
            if size > MAX_SESSION_LINE_BYTES {
                return Err(DeliveryReadError::LineTooLarge {
                    bytes: size,
                    limit: MAX_SESSION_LINE_BYTES,
                });
            }
            // A malformed stored line still occupies a position. JSON null classifies invalid.
            if pending[start..index]
                .iter()
                .any(|byte| !byte.is_ascii_whitespace())
            {
                values.push(
                    serde_json::from_slice(&pending[start..index]).unwrap_or(JsonValue::Null),
                );
            }
            start = index + 1;
        }
        if pending.len() - start > MAX_SESSION_LINE_BYTES {
            return Err(DeliveryReadError::LineTooLarge {
                bytes: pending.len() - start,
                limit: MAX_SESSION_LINE_BYTES,
            });
        }
        self.pending = pending[start..].to_vec();
        Ok(values)
    }

    pub fn finish(&self) -> Result<(), DeliveryReadError> {
        if self.pending.is_empty() {
            Ok(())
        } else {
            Err(DeliveryReadError::Incomplete)
        }
    }
}

/// Encodes a complete unsplittable line, enforcing the wire's byte limit.
pub fn encode_session_line(line: &StoredSessionLine) -> Result<Vec<u8>, DeliveryReadError> {
    let mut bytes = serde_json::to_vec(line)
        .map_err(|error| DeliveryReadError::InvalidLine(error.to_string()))?;
    bytes.push(b'\n');
    if bytes.len() > MAX_SESSION_LINE_BYTES {
        return Err(DeliveryReadError::LineTooLarge {
            bytes: bytes.len(),
            limit: MAX_SESSION_LINE_BYTES,
        });
    }
    Ok(bytes)
}

/// Each independent read selects whole admitting-through-settling lines for one exact receipt.
#[derive(Clone, Debug)]
pub struct DeliverySegment {
    receipt: DeliveryReceipt,
    admitted: bool,
    complete: bool,
    next_line: u64,
}

impl DeliverySegment {
    pub fn new(receipt: DeliveryReceipt) -> Self {
        Self {
            receipt,
            admitted: false,
            complete: false,
            next_line: 0,
        }
    }
    pub fn is_complete(&self) -> bool {
        self.complete
    }

    pub fn observe_line(
        &mut self,
        line: u64,
        stored: &StoredSessionLine,
    ) -> Result<Option<StoredSessionLine>, DeliveryReadError> {
        if self.complete {
            return Ok(None);
        }
        if !self.receipt.is_valid() {
            return Err(DeliveryReadError::ReceiptMismatch);
        }
        if line < self.next_line {
            return Ok(None);
        }
        crate::session_history::validate_consumed_history_in_line(stored)?;
        let mut admitted = self.admitted;
        let mut complete = false;
        if let StoredSessionLine::Commit(CommitLine { facts, .. }) = stored {
            for fact in facts {
                let kind = fact.get("type").and_then(JsonValue::as_str);
                if kind == Some("delivery.admitted")
                    && fact
                        .get("data")
                        .and_then(|data| data.get("deliveryId"))
                        .and_then(JsonValue::as_str)
                        == Some(self.receipt.delivery_id.as_str())
                {
                    admitted = true;
                }
            }
            for fact in facts {
                if fact.get("type").and_then(JsonValue::as_str) == Some("delivery.settled")
                    && fact
                        .get("data")
                        .and_then(|data| data.get("deliveryId"))
                        .and_then(JsonValue::as_str)
                        == Some(self.receipt.delivery_id.as_str())
                {
                    let data = fact.get("data").ok_or_else(|| {
                        DeliveryReadError::InvalidLine("settlement lacks data".into())
                    })?;
                    serde_json::from_value::<crate::DeliveryOutcome>(
                        data.get("outcome").cloned().unwrap_or(JsonValue::Null),
                    )
                    .map_err(|error| DeliveryReadError::InvalidLine(error.to_string()))?;
                    for field in ["turnId", "reason"] {
                        if data.get(field).is_some_and(|value| !value.is_string()) {
                            return Err(DeliveryReadError::InvalidLine(format!(
                                "invalid settlement {field}"
                            )));
                        }
                    }
                    if !admitted {
                        return Err(DeliveryReadError::AdmissionUnavailable);
                    }
                    complete = true;
                }
            }
        }
        self.admitted = admitted;
        self.complete = complete;
        self.next_line = line
            .checked_add(1)
            .ok_or_else(|| DeliveryReadError::InvalidLine("line position overflow".into()))?;
        Ok(admitted.then(|| stored.clone()))
    }

    pub fn finish(&self) -> Result<(), DeliveryReadError> {
        if self.complete {
            Ok(())
        } else if self.admitted {
            Err(DeliveryReadError::Incomplete)
        } else {
            Err(DeliveryReadError::AdmissionUnavailable)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unknown_stored_slots_cover_lines_but_transport_does_not() {
        let mut reader = SessionLineReader::new(4);
        assert_eq!(reader.read(json!({"$eve":"future"})).unwrap().next_line, 4);
        assert_eq!(
            reader
                .read(json!({"at":"time","facts":[{"type":"future","data":{}}]}))
                .unwrap()
                .next_line,
            5
        );
        assert_eq!(reader.read(json!("invalid")).unwrap().next_line, 6);
        assert_eq!(
            reader
                .read(json!({"$eve":"position","next":9}))
                .unwrap()
                .next_line,
            9
        );
        assert_eq!(
            reader
                .read(json!({"$eve":"position","next":-1}))
                .unwrap()
                .next_line,
            9
        );
    }

    #[test]
    fn recognized_facts_keep_indexes_and_complete_after_last_known_fact() {
        let line = StoredSessionLine::Commit(CommitLine {
            at: "time".into(),
            facts: vec![
                json!(null),
                json!({"type":"delivery.admitted","data":{"deliveryId":"d"}}),
                json!({"type":"future","data":{}}),
            ],
        });
        let facts = materialize_session_line(&line, 7, EPOCH);
        assert_eq!(facts.len(), 1);
        assert_eq!(
            facts[0].meta.position,
            SessionFactPosition { line: 7, index: 1 }
        );
        assert!(facts[0].meta.end_of_line);
    }

    #[test]
    fn split_transport_chunks_do_not_complete_partial_line() {
        let mut decoder = SessionLineDecoder::default();
        assert!(
            decoder
                .push(b"{\"at\":\"t\",\"facts\":[")
                .unwrap()
                .is_empty()
        );
        assert_eq!(decoder.finish(), Err(DeliveryReadError::Incomplete));
        assert_eq!(
            decoder
                .push(b"]}\n{\"$eve\":\"heartbeat\"}\n")
                .unwrap()
                .len(),
            2
        );
        assert!(decoder.finish().is_ok());
        assert!(decoder.push(b" \r\n\n").unwrap().is_empty());
    }
}
