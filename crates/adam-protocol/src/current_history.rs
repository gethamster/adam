//! Read-only conversion of retained session history into current facts and durable positions.
//!
//! History describes recorded work; it cannot authorize execution, ownership, or descendant access.

mod interactions;
mod state;
mod translate;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{CommitLine, SessionFactPosition, SessionRecord, StoredSessionLine};
use state::HistoryState;
use translate::Translator;

const EPOCH: &str = "1970-01-01T00:00:00.000Z";

/// Metadata in a converted saved transcript, including coverage of trailing unknown records.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryFactMeta {
    pub at: String,
    pub end_of_line: bool,
    pub position: SessionFactPosition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<u64>,
}

/// A current history fact whose position remains relative to the original stored transcript.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistoryFact {
    #[serde(flatten)]
    pub record: SessionRecord,
    pub meta: HistoryFactMeta,
}

/// Saved arrays must contain one complete session prefix, one old event per stored slot.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HistoryConversionError {
    #[error("saved history must begin with session.started at position zero")]
    MissingSessionStart,
    #[error("saved event {position} begins another session")]
    MixedSessions { position: usize },
    #[error("saved event {position} is current, invalid, or already positioned")]
    InvalidSavedEvent { position: usize },
}

/// Stateful reader; feed every original slot in order, including the prefix before a cursor.
#[derive(Clone, Debug, Default)]
pub struct CurrentHistoryReader {
    state: HistoryState,
    translator: Translator,
}

impl CurrentHistoryReader {
    /// Current lines pass through unchanged; unknown historical slots produce no facts.
    pub fn read(&mut self, record: &Value, position: u64) -> Option<StoredSessionLine> {
        if let Some(line) = stored_line(record) {
            self.state.fold_line(&line, position);
            return Some(line);
        }
        let record_type = old_type(record)?;
        let at = string(&record["meta"], "at").unwrap_or(EPOCH);
        let intents = self.translator.facts_of(
            record_type,
            &record["data"],
            &record["meta"],
            position,
            &self.state,
        );
        if intents.is_empty() {
            return None;
        }
        let facts = self.state.cascade(intents, position);
        Some(StoredSessionLine::Commit(CommitLine {
            at: at.into(),
            facts,
        }))
    }
}

/// Renders a finite stored transcript, reconstructing the entire prefix before selecting output.
/// Unknown slots emit cursor coverage rather than shifting subsequent line identities.
pub fn current_history_lines(records: &[Value], from: u64) -> Vec<Value> {
    let mut reader = CurrentHistoryReader::default();
    records
        .iter()
        .enumerate()
        .filter_map(|(position, record)| {
            let line = reader.read(record, position as u64);
            if (position as u64) < from {
                return None;
            }
            Some(
                line.map(|line| serde_json::to_value(line).expect("session lines serialize"))
                    .unwrap_or_else(|| json!({"$eve":"position", "next":position + 1})),
            )
        })
        .collect()
}

/// Materializes the full history catalog without broadening the delivery receipt observer.
pub fn materialize_history_line(line: &StoredSessionLine, position: u64) -> Vec<HistoryFact> {
    let (at, records) = match line {
        StoredSessionLine::Commit(line) => (line.at.as_str(), line.facts.as_slice()),
        StoredSessionLine::Progress(line) => (EPOCH, std::slice::from_ref(&line.progress)),
    };
    let mut facts: Vec<_> = records
        .iter()
        .enumerate()
        .filter_map(|(index, raw)| {
            let record: SessionRecord = serde_json::from_value(raw.clone()).ok()?;
            state::known_record(&record.record_type).then(|| HistoryFact {
                record,
                meta: HistoryFactMeta {
                    at: at.into(),
                    end_of_line: false,
                    position: SessionFactPosition {
                        line: position,
                        index,
                    },
                    next: None,
                },
            })
        })
        .collect();
    if let Some(last) = facts.last_mut() {
        last.meta.end_of_line = true;
    }
    facts
}

/// Converts a saved pre-upgrade event array; partial and mixed-session arrays are rejected.
///
/// # Errors
/// Returns the first invalid saved-array boundary; no converted prefix is returned on failure.
pub fn convert_legacy_events(
    records: &[Value],
) -> Result<Vec<HistoryFact>, HistoryConversionError> {
    if records.first().and_then(old_type) != Some("session.started") {
        return Err(HistoryConversionError::MissingSessionStart);
    }
    let mut reader = CurrentHistoryReader::default();
    let mut events = Vec::new();
    for (position, record) in records.iter().enumerate() {
        if position > 0 && old_type(record) == Some("session.started") {
            return Err(HistoryConversionError::MixedSessions { position });
        }
        if old_type(record).is_none() || record["meta"].get("position").is_some() {
            return Err(HistoryConversionError::InvalidSavedEvent { position });
        }
        if let Some(line) = reader.read(record, position as u64) {
            events.extend(materialize_history_line(&line, position as u64));
        }
    }
    if let Some(last) = events.last_mut()
        && records.len() as u64 > last.meta.position.line + 1
    {
        last.meta.next = Some(records.len() as u64);
    }
    Ok(events)
}

fn old_type(value: &Value) -> Option<&str> {
    if stored_line(value).is_some() {
        return None;
    }
    value.as_object()?.get("type")?.as_str()
}

fn stored_line(value: &Value) -> Option<StoredSessionLine> {
    // Use the established stored-line classifier; malformed envelopes remain unknown slots.
    match crate::classify_session_line(value.clone()) {
        crate::SessionLineRecord::Commit(line) => Some(StoredSessionLine::Commit(line)),
        crate::SessionLineRecord::Progress(line) => Some(StoredSessionLine::Progress(line)),
        _ => None,
    }
}

fn string<'a>(data: &'a Value, key: &str) -> Option<&'a str> {
    data.get(key)?.as_str()
}
fn field(data: &Value, key: &str) -> Option<Value> {
    data.get(key).cloned()
}
fn str_field(data: &Value, key: &str) -> Option<Value> {
    string(data, key).map(|s| json!(s))
}
fn fields(
    mut data: Value,
    optional: impl IntoIterator<Item = (&'static str, Option<Value>)>,
) -> Value {
    for (key, value) in optional {
        if let Some(value) = value {
            data[key] = value;
        }
    }
    data
}
fn fact(name: &str, data: Value) -> Value {
    json!({"type":name,"data":data})
}

#[cfg(test)]
mod tests;
