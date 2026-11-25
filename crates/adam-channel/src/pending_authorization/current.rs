//! A committed current settlement can restrict disclosure; it never supplies a private grant.

use super::PENDING_AUTHORIZATION_WINDOW;
use crate::BoxError;
use crate::delivery::{DeliveryRuntimeError, SessionLineReadOptions};
use crate::session::Session;
use adam_protocol::{SessionLineRecord, SessionRecord, classify_session_line};
use futures::StreamExt;
use std::collections::HashSet;

// Match the native recent-history read budget, within the existing lookup deadline.
const RECENT_MAX_BYTES: usize = 4 * 1024 * 1024;

fn invalid() -> BoxError {
    "Current pending authorization history is unavailable or invalid.".into()
}

pub(super) async fn settled_attempts(session: &Session) -> Result<HashSet<String>, BoxError> {
    let tail = match session.runtime().get_session_line_tail(&session.id).await {
        Ok(tail) => tail,
        // Retained legacy sessions and runtimes with no current profile keep their own lookup.
        Err(error) if error.downcast_ref::<DeliveryRuntimeError>().is_some() => {
            return Ok(HashSet::new());
        }
        Err(error) => return Err(error),
    };
    if tail == -1 {
        return Ok(HashSet::new());
    }
    if tail < -1 {
        return Err(invalid());
    }
    let start = (tail - (PENDING_AUTHORIZATION_WINDOW - 1)).max(0);
    let mut stream = session
        .runtime()
        .get_session_lines(
            &session.id,
            SessionLineReadOptions {
                start_index: Some(start),
            },
        )
        .await?;
    let mut bytes = 0usize;
    let mut settled = HashSet::new();
    for _ in start..=tail {
        let chunk = stream.next().await.ok_or_else(invalid)??;
        bytes = bytes
            .checked_add(chunk.len())
            .filter(|n| *n <= RECENT_MAX_BYTES)
            .ok_or_else(invalid)?;
        let value = serde_json::from_slice(&chunk)?;
        match classify_session_line(value) {
            SessionLineRecord::Commit(line) => {
                for raw in line.facts {
                    if raw.get("type").and_then(serde_json::Value::as_str)
                        != Some("interaction.settled")
                    {
                        continue;
                    }
                    let record: SessionRecord = serde_json::from_value(raw)?;
                    let id = record
                        .data
                        .get("interactionId")
                        .and_then(serde_json::Value::as_str)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(invalid)?;
                    record
                        .data
                        .get("outcome")
                        .and_then(serde_json::Value::as_str)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(invalid)?;
                    settled.insert(id.to_owned());
                }
            }
            SessionLineRecord::Progress(_) => {}
            _ => return Err(invalid()),
        }
    }
    // Even a matching settlement does not bypass validation of the captured remainder.
    Ok(settled)
}
