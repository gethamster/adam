//! Immutable, digest-addressed history segments for schema-2 Session state.
//!
//! Normal appends serialize only new messages. An explicit edit invalidates its changed suffix;
//! older immutable segments remain available to audit readers.
use adam_harness::session_history::{HistoryAnchor, SessionHistory};
use adam_protocol::ModelMessage;
use adam_workflow::{ExecutionOwner, JournalValueRef, WorldStore};
use serde::{Deserialize, Serialize};

use crate::error::{SessionError, SessionResult};

const MESSAGES_PER_SEGMENT: usize = 32;

/// A prefix of immutable history; the root itself carries no execution authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryRoot {
    pub content: JournalValueRef,
    pub messages: usize,
    pub segment_start: usize,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Segment {
    version: u32,
    previous: Option<HistoryRoot>,
    messages: Vec<ModelMessage>,
}

fn invalid() -> SessionError {
    SessionError::message("The saved conversation history could not be verified.")
}

impl HistoryRoot {
    fn from_anchor(anchor: &HistoryAnchor) -> Self {
        Self {
            content: JournalValueRef {
                version: 2,
                digest: anchor.digest.clone(),
            },
            messages: anchor.messages,
            segment_start: anchor.segment_start,
        }
    }

    fn anchor(&self, run_id: &str) -> HistoryAnchor {
        HistoryAnchor {
            run_id: run_id.into(),
            digest: self.content.digest.clone(),
            messages: self.messages,
            segment_start: self.segment_start,
        }
    }
}

async fn read_segment(
    store: &dyn WorldStore,
    run_id: &str,
    root: &HistoryRoot,
) -> SessionResult<Segment> {
    let segment: Segment =
        serde_json::from_value(store.get_journal_value(run_id, &root.content).await?)
            .map_err(|_| invalid())?;
    let prefix = segment
        .previous
        .as_ref()
        .map_or(0, |previous| previous.messages);
    let total = prefix
        .checked_add(segment.messages.len())
        .ok_or_else(invalid)?;
    if segment.version != 2
        || segment.messages.is_empty()
        || segment.messages.len() > MESSAGES_PER_SEGMENT
        || root.messages == 0
        || root.messages > total
        || root.segment_start != prefix
        || segment.previous.as_ref().is_some_and(|previous| {
            previous.messages == 0 || previous.segment_start >= previous.messages
        })
    {
        return Err(invalid());
    }
    Ok(segment)
}

/// Persists a new suffix once and returns the root carried by the execution cursor.
/// Previously verified messages are represented only by their immutable predecessor reference.
pub async fn persist_history(
    store: &dyn WorldStore,
    run_id: &str,
    owner: &ExecutionOwner,
    history: &SessionHistory,
) -> SessionResult<Option<HistoryRoot>> {
    if history.is_empty() {
        return Ok(None);
    }
    let mut root = history
        .persisted_prefix(run_id)
        .map(HistoryRoot::from_anchor);
    if let Some(value) = &root {
        if value.messages > history.len() {
            return Err(invalid());
        }
    }
    // A deliberate truncation may cross earlier segments. Normalize its cut once; subsequent
    // appends and cold current-state reads do not traverse the removed suffix again.
    while let Some(value) = &root {
        if value.messages > value.segment_start {
            break;
        }
        let segment = read_segment(store, run_id, value).await?;
        let mut previous = segment.previous.ok_or_else(invalid)?;
        previous.messages = previous.messages.min(value.messages);
        root = Some(previous);
    }
    let start = root.as_ref().map_or(0, |value| value.messages);
    for messages in history[start..].chunks(MESSAGES_PER_SEGMENT) {
        let segment_start = root.as_ref().map_or(0, |value| value.messages);
        let segment = Segment {
            version: 2,
            previous: root,
            messages: messages.to_vec(),
        };
        let reference = store
            .put_journal_value_owned(run_id, serde_json::to_value(segment)?, owner)
            .await?;
        root = Some(HistoryRoot {
            content: reference,
            messages: segment_start + messages.len(),
            segment_start,
        });
    }
    let root = root.ok_or_else(invalid)?;
    history.mark_persisted(root.anchor(run_id))?;
    Ok(Some(root))
}

/// Reads at most `limit` selected messages from a root's tail. This is a content read, separate
/// from cursor/effect recovery; callers choose a valid model context or an explicit audit page.
pub async fn read_history_tail(
    store: &dyn WorldStore,
    run_id: &str,
    root: Option<&HistoryRoot>,
    limit: usize,
) -> SessionResult<Vec<ModelMessage>> {
    let mut next = root.cloned();
    let mut remaining = limit;
    let mut segments = Vec::new();
    while remaining > 0 {
        let Some(root) = next else {
            break;
        };
        if root.segment_start >= root.messages {
            return Err(invalid());
        }
        let segment = read_segment(store, run_id, &root).await?;
        let end = root.messages - root.segment_start;
        let start = end.saturating_sub(remaining);
        let selected = segment.messages[start..end].to_vec();
        remaining -= selected.len();
        segments.push(selected);
        next = segment.previous;
    }
    Ok(segments.into_iter().rev().flatten().collect())
}

/// Rehydrates an explicitly selected complete context and retains its verified storage boundary.
pub async fn hydrate_history(
    store: &dyn WorldStore,
    run_id: &str,
    root: Option<&HistoryRoot>,
) -> SessionResult<SessionHistory> {
    let Some(root) = root else {
        return Ok(SessionHistory::default());
    };
    let messages = read_history_tail(store, run_id, Some(root), root.messages).await?;
    if messages.len() != root.messages {
        return Err(invalid());
    }
    let history = SessionHistory::from(messages);
    history.mark_persisted(root.anchor(run_id))?;
    Ok(history)
}
