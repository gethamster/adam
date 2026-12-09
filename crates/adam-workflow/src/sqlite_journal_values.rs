//! Stores each large JSON value of a run's journal once.
//!
//! A Session's turn step carries the whole session snapshot as its input, and the next step's
//! input repeats it in full. Saved as plain JSON, that history lands in the `step_created` event,
//! the `step_completed` event and the step row, again on every step. Rows written with
//! [`ENCODING_SHARED`] instead keep each large value (and each fixed slice of a long list) once
//! per run in `journal_values`, keyed by a hash of its encoded text, and point to it:
//!
//! - `{"$adam.value": "<hash>"}` stands for the stored value with that hash.
//! - `{"$adam.slices": [..]}` stands for a list cut into slices of [`LIST_SLICE`] items, in order.
//!   Append-only history keeps its earlier slices byte-identical, so they are never stored again.
//! - `{"$adam.literal": {..}}` is an object that itself has one `$adam.` key, kept as written.
//!
//! Children are encoded before their parent, so a stored value's text holds its children's
//! pointers and its hash covers the whole subtree. Reading puts back exactly the JSON that was
//! written. Rows with [`ENCODING_PLAIN`] (all rows written before this format) are plain JSON.

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value as JsonValue};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};

use crate::error::WorldError;

/// Plain JSON, as every row before shared values was written.
pub(crate) const ENCODING_PLAIN: i64 = 0;
/// JSON whose large values live in `journal_values`.
pub(crate) const ENCODING_SHARED: i64 = 1;

/// Encoded values at least this long are stored once and pointed to.
const MIN_SHARED_BYTES: usize = 256;
/// Lists longer than this are cut into slices of this many items.
const LIST_SLICE: usize = 32;
/// Hashes fetched per query.
const FETCH_BATCH: usize = 400;

const VALUE: &str = "$adam.value";
const SLICES: &str = "$adam.slices";
const LITERAL: &str = "$adam.literal";
const MARKER_PREFIX: &str = "$adam.";

pub(crate) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS journal_values (
    run_id TEXT NOT NULL,
    hash TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (run_id, hash)
) WITHOUT ROWID;
"#;

fn storage(error: impl std::fmt::Display) -> WorldError {
    WorldError::Storage(error.to_string())
}

/// A row's encoded text and the values it points to that must be stored with it.
pub(crate) struct Encoded {
    pub text: String,
    values: Vec<(String, String)>,
}

impl Encoded {
    /// Stores the values this row points to; values already stored for the run are kept.
    pub(crate) async fn store_values(
        &self,
        conn: &mut SqliteConnection,
        run_id: &str,
    ) -> Result<(), WorldError> {
        for batch in self.values.chunks(FETCH_BATCH / 2) {
            let placeholders = vec!["(?, ?, ?)"; batch.len()].join(", ");
            let sql = format!(
                "INSERT INTO journal_values (run_id, hash, data) VALUES {placeholders} ON CONFLICT(run_id, hash) DO NOTHING"
            );
            // SQLx resets a cached SQLite statement without clearing its bound values.
            // These batch shapes vary with history length: caching each shape retains another
            // history-sized set of bindings. Keep only this execution's working set.
            let mut query = sqlx::query(&sql).persistent(false);
            for (hash, data) in batch {
                query = query.bind(run_id).bind(hash).bind(data);
            }
            query.execute(&mut *conn).await.map_err(storage)?;
        }
        Ok(())
    }
}

/// Encodes a row's JSON. The root object stays inline so its own small fields read without
/// expansion; only values below it are shared.
pub(crate) fn encode<T: serde::Serialize>(value: &T) -> Result<Encoded, WorldError> {
    let value = serde_json::to_value(value).map_err(storage)?;
    let mut encoder = Encoder::default();
    let root = encoder.node(value, false)?;
    Ok(Encoded {
        text: serde_json::to_string(&root).map_err(storage)?,
        values: encoder.values,
    })
}

/// Stores the root as well as its large children; `text` is the root's digest. A checkpoint
/// can now name the same node as a native step result instead of copying its entire JSON.
pub(crate) fn encode_content(value: JsonValue) -> Result<Encoded, WorldError> {
    let mut encoder = Encoder::default();
    let root = encoder.node(value, true)?;
    let digest = match root
        .as_object()
        .filter(|m| m.len() == 1)
        .and_then(|m| m.get(VALUE))
        .and_then(JsonValue::as_str)
    {
        Some(digest) => digest.to_owned(),
        None => {
            let text = serde_json::to_string(&root).map_err(storage)?;
            let digest = hash(&text);
            encoder.values.push((digest.clone(), text));
            digest
        }
    };
    Ok(Encoded {
        text: digest,
        values: encoder.values,
    })
}

#[derive(Default)]
struct Encoder {
    seen: HashSet<String>,
    values: Vec<(String, String)>,
}

impl Encoder {
    fn node(&mut self, value: JsonValue, shareable: bool) -> Result<JsonValue, WorldError> {
        let encoded = match value {
            JsonValue::Array(items) if items.len() > LIST_SLICE => {
                let mut slices = Vec::with_capacity(items.len().div_ceil(LIST_SLICE));
                let mut items = items.into_iter().peekable();
                while items.peek().is_some() {
                    let slice: Vec<JsonValue> = items.by_ref().take(LIST_SLICE).collect();
                    slices.push(self.node(JsonValue::Array(slice), true)?);
                }
                single(SLICES, JsonValue::Array(slices))
            }
            JsonValue::Array(items) => JsonValue::Array(
                items
                    .into_iter()
                    .map(|item| self.node(item, true))
                    .collect::<Result<_, _>>()?,
            ),
            JsonValue::Object(fields) => {
                let marker = is_marker(&fields);
                let encoded: Map<String, JsonValue> = fields
                    .into_iter()
                    .map(|(key, item)| Ok((key, self.node(item, true)?)))
                    .collect::<Result<_, WorldError>>()?;
                if marker {
                    single(LITERAL, JsonValue::Object(encoded))
                } else {
                    JsonValue::Object(encoded)
                }
            }
            scalar => scalar,
        };
        if !shareable {
            return Ok(encoded);
        }
        let text = serde_json::to_string(&encoded).map_err(storage)?;
        if text.len() < MIN_SHARED_BYTES {
            return Ok(encoded);
        }
        let hash = hash(&text);
        if self.seen.insert(hash.clone()) {
            self.values.push((hash.clone(), text));
        }
        Ok(single(VALUE, JsonValue::String(hash)))
    }
}

fn single(key: &str, value: JsonValue) -> JsonValue {
    let mut map = Map::with_capacity(1);
    map.insert(key.to_string(), value);
    JsonValue::Object(map)
}

fn is_marker(fields: &Map<String, JsonValue>) -> bool {
    fields.len() == 1
        && fields
            .keys()
            .next()
            .is_some_and(|key| key.starts_with(MARKER_PREFIX))
}

/// 128 bits of SHA-256, hex: unique within one run's values.
fn hash(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Reads rows of one run, fetching each shared value once however many rows point to it.
pub(crate) async fn decode_rows(
    conn: &mut SqliteConnection,
    run_id: &str,
    rows: Vec<(String, i64)>,
) -> Result<Vec<JsonValue>, WorldError> {
    let mut roots = Vec::with_capacity(rows.len());
    let mut shared = false;
    for (text, encoding) in rows {
        let root: JsonValue = serde_json::from_str(&text).map_err(storage)?;
        match encoding {
            ENCODING_PLAIN => roots.push((root, false)),
            ENCODING_SHARED => {
                shared = true;
                roots.push((root, true));
            }
            other => return Err(storage(format!("unknown journal encoding {other}"))),
        }
    }
    if !shared {
        return Ok(roots.into_iter().map(|(root, _)| root).collect());
    }
    let mut stored: HashMap<String, JsonValue> = HashMap::new();
    let mut pending = Vec::new();
    for (root, encoded) in &roots {
        if *encoded {
            pointers(root, &mut pending);
        }
    }
    while !pending.is_empty() {
        let wanted: Vec<String> = pending
            .drain(..)
            .filter(|hash| !stored.contains_key(hash))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        for batch in wanted.chunks(FETCH_BATCH) {
            let placeholders = vec!["?"; batch.len()].join(", ");
            let sql = format!(
                "SELECT hash, data FROM journal_values WHERE run_id = ? AND hash IN ({placeholders})"
            );
            let mut query = sqlx::query(&sql).bind(run_id);
            for hash in batch {
                query = query.bind(hash);
            }
            for row in query.fetch_all(&mut *conn).await.map_err(storage)? {
                let digest: String = row.try_get("hash").map_err(storage)?;
                let data: String = row.try_get("data").map_err(storage)?;
                if hash(&data) != digest {
                    return Err(storage("Stored session content does not match its digest."));
                }
                let value: JsonValue = serde_json::from_str(&data).map_err(storage)?;
                pointers(&value, &mut pending);
                stored.insert(digest, value);
            }
        }
        if let Some(missing) = wanted.iter().find(|hash| !stored.contains_key(*hash)) {
            return Err(storage(format!(
                "journal value {missing} of run {run_id} is missing"
            )));
        }
    }
    let mut built = HashMap::new();
    roots
        .into_iter()
        .map(|(root, encoded)| {
            if encoded {
                build(&root, &stored, &mut built)
            } else {
                Ok(root)
            }
        })
        .collect()
}

/// Reads one row.
#[cfg(test)]
async fn decode_row(
    conn: &mut SqliteConnection,
    run_id: &str,
    text: String,
    encoding: i64,
) -> Result<JsonValue, WorldError> {
    decode_rows(conn, run_id, vec![(text, encoding)])
        .await?
        .pop()
        .ok_or_else(|| storage("journal row decoded to nothing"))
}

/// Collects the hashes `value` points to directly or through slices and literals.
fn pointers(value: &JsonValue, out: &mut Vec<String>) {
    match value {
        JsonValue::Array(items) => items.iter().for_each(|item| pointers(item, out)),
        JsonValue::Object(fields) => {
            if let Some((key, inner)) = marker(fields) {
                match (key, inner) {
                    (VALUE, JsonValue::String(hash)) => out.push(hash.clone()),
                    (SLICES, inner) => pointers(inner, out),
                    // A literal's own key is not a marker; only its fields are encoded.
                    (LITERAL, JsonValue::Object(fields)) => {
                        fields.values().for_each(|item| pointers(item, out));
                    }
                    _ => {}
                }
            } else {
                fields.values().for_each(|item| pointers(item, out));
            }
        }
        _ => {}
    }
}

fn marker(fields: &Map<String, JsonValue>) -> Option<(&str, &JsonValue)> {
    if fields.len() != 1 {
        return None;
    }
    let (key, value) = fields.iter().next()?;
    match key.as_str() {
        VALUE => Some((VALUE, value)),
        SLICES => Some((SLICES, value)),
        LITERAL => Some((LITERAL, value)),
        _ => None,
    }
}

fn build(
    value: &JsonValue,
    stored: &HashMap<String, JsonValue>,
    built: &mut HashMap<String, JsonValue>,
) -> Result<JsonValue, WorldError> {
    match value {
        JsonValue::Array(items) => Ok(JsonValue::Array(
            items
                .iter()
                .map(|item| build(item, stored, built))
                .collect::<Result<_, _>>()?,
        )),
        JsonValue::Object(fields) => match marker(fields) {
            Some((VALUE, JsonValue::String(hash))) => {
                if let Some(value) = built.get(hash) {
                    return Ok(value.clone());
                }
                let inner = stored
                    .get(hash)
                    .ok_or_else(|| storage(format!("journal value {hash} is missing")))?;
                let value = build(inner, stored, built)?;
                built.insert(hash.clone(), value.clone());
                Ok(value)
            }
            Some((SLICES, JsonValue::Array(slices))) => {
                let mut items = Vec::new();
                for slice in slices {
                    match build(slice, stored, built)? {
                        JsonValue::Array(slice) => items.extend(slice),
                        _ => return Err(storage("journal list slice is not a list")),
                    }
                }
                Ok(JsonValue::Array(items))
            }
            Some((LITERAL, JsonValue::Object(fields))) => Ok(JsonValue::Object(
                fields
                    .iter()
                    .map(|(key, item)| Ok((key.clone(), build(item, stored, built)?)))
                    .collect::<Result<_, WorldError>>()?,
            )),
            Some(_) => Err(storage("malformed journal value marker")),
            None => Ok(JsonValue::Object(
                fields
                    .iter()
                    .map(|(key, item)| Ok((key.clone(), build(item, stored, built)?)))
                    .collect::<Result<_, WorldError>>()?,
            )),
        },
        scalar => Ok(scalar.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sqlx::Connection;

    async fn connection() -> SqliteConnection {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        sqlx::raw_sql(SCHEMA).execute(&mut conn).await.unwrap();
        conn
    }

    async fn round_trip(conn: &mut SqliteConnection, value: &JsonValue) -> Encoded {
        let encoded = encode(value).unwrap();
        encoded.store_values(conn, "run").await.unwrap();
        let read = decode_row(conn, "run", encoded.text.clone(), ENCODING_SHARED)
            .await
            .unwrap();
        assert_eq!(&read, value);
        encoded
    }

    fn history(messages: usize) -> JsonValue {
        let messages: Vec<JsonValue> = (0..messages)
            .map(|index| {
                json!({
                    "role": if index % 2 == 0 { "assistant" } else { "tool" },
                    "content": [{"type": "text", "text": format!("message {index} {}", "body ".repeat(80))}],
                })
            })
            .collect();
        json!({"stepName": "turnStep", "status": "completed", "input": {"sessionState": {"messages": messages}}})
    }

    #[tokio::test]
    async fn values_read_back_exactly_including_marker_lookalikes() {
        let mut conn = connection().await;
        for value in [
            json!({}),
            json!({"a": 1, "b": [true, null, 2.5, "x"]}),
            json!({"a": {"$adam.value": "not-a-pointer"}}),
            json!({"a": {"$adam.literal": {"$adam.slices": []}}}),
            json!({"$adam.value": "root"}),
            json!({"long": (0..1000).collect::<Vec<_>>(), "big": "x".repeat(5000)}),
            json!({"nested": [[[{"$adam.other": "y".repeat(400)}]]]}),
            history(150),
        ] {
            round_trip(&mut conn, &value).await;
        }
    }

    #[tokio::test]
    async fn plain_rows_read_as_written() {
        let mut conn = connection().await;
        let text = r#"{"a":{"$adam.value":"ffff"}}"#.to_string();
        let read = decode_row(&mut conn, "run", text, ENCODING_PLAIN)
            .await
            .unwrap();
        assert_eq!(read, json!({"a": {"$adam.value": "ffff"}}));
    }

    #[tokio::test]
    async fn a_longer_history_stores_only_what_is_new() {
        let mut conn = connection().await;
        let first = round_trip(&mut conn, &history(200)).await;
        let next = round_trip(&mut conn, &history(201)).await;
        let full: usize = first.values.iter().map(|(_, text)| text.len()).sum();
        let stored: HashSet<&String> = first.values.iter().map(|(hash, _)| hash).collect();
        let new: usize = next
            .values
            .iter()
            .filter(|(hash, _)| !stored.contains(hash))
            .map(|(_, text)| text.len())
            .sum();
        assert!(
            new * 20 < full,
            "one more message stored {new} new bytes against {full} for the whole history"
        );
    }

    #[tokio::test]
    async fn a_missing_value_is_an_error_not_a_guess() {
        let mut conn = connection().await;
        let encoded = encode(&history(3)).unwrap();
        let error = decode_row(&mut conn, "run", encoded.text, ENCODING_SHARED)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("missing"), "{error}");
    }
}

/// Identity of an already encoded child, without resolving its shared values.
pub(crate) fn encoded_identity(value: &JsonValue) -> String {
    let digest = value
        .as_object()
        .filter(|m| m.len() == 1)
        .and_then(|m| m.get(VALUE))
        .and_then(JsonValue::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| hash(&serde_json::to_string(value).expect("JSON value")));
    format!("shared-v1:{digest}")
}
pub(crate) fn value_identity(value: &JsonValue) -> Result<String, WorldError> {
    let encoded = Encoder::default().node(value.clone(), true)?;
    Ok(encoded_identity(&encoded))
}
