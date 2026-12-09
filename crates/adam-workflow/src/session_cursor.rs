//! Transactional Session continuation and indexed effect evidence.
//!
//! Values are immutable, run-scoped content references. Reading the current cursor or one
//! effect never resolves its content or reconstructs the audit history.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{JournalValueRef, StoreResult, WorldError};

/// Current durable execution position of a schema-2 Session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCursor {
    pub version: u32,
    pub revision: u64,
    pub state: JournalValueRef,
    pub continuation: JournalValueRef,
}

/// Stable identity of one external effect within a native step attempt.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEffectKey {
    pub step_id: String,
    pub attempt: u32,
    pub ordinal: u64,
}

/// Durable knowledge about an effect, not an instruction to repeat it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionEffectPhase {
    /// No external execution has been admitted.
    Prepared,
    /// The owner proved admission never happened and retired the preparation.
    Abandoned,
    /// Admission committed; without a result, the external outcome is unknown.
    Admitted,
    /// The exact result is durable and may be adopted without invoking the effect.
    Completed,
    /// Execution ended without a proved outcome; reconciliation is required.
    Interrupted,
}

/// Usage evidence distinguishes unknown cost from an operation that cannot incur usage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum SessionEffectUsage {
    NotApplicable,
    Unknown,
    Observed(JournalValueRef),
}

/// Latest durable evidence for one effect, addressed independently of session history.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEffectRecord {
    pub key: SessionEffectKey,
    pub revision: u64,
    pub phase: SessionEffectPhase,
    pub input: JournalValueRef,
    pub result: Option<JournalValueRef>,
    /// Current observed evidence within the admitted operation. This never grants replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<JournalValueRef>,
    /// Applied partial state for diagnosis/reconciliation, never proof of completion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<JournalValueRef>,
    pub usage: SessionEffectUsage,
}

impl SessionEffectRecord {
    pub(crate) fn validate_after(&self, previous: Option<&Self>) -> StoreResult<()> {
        use SessionEffectPhase::*;
        if self.key.step_id.is_empty()
            || self.key.attempt == 0
            || self.revision == 0
            || (self.phase == Completed) != self.result.is_some()
        {
            return Err(invalid("Invalid Session effect framing"));
        }
        self.input.identity()?;
        if let Some(value) = &self.result {
            value.identity()?;
        }
        if let Some(value) = &self.progress {
            value.identity()?;
        }
        if let Some(value) = &self.evidence {
            value.identity()?;
        }
        if let SessionEffectUsage::Observed(value) = &self.usage {
            value.identity()?;
        }
        let valid = match previous {
            None => self.revision == 1 && self.phase == Prepared && self.result.is_none(),
            Some(previous) => {
                previous.key == self.key
                    && previous.input == self.input
                    && previous
                        .progress
                        .as_ref()
                        .is_none_or(|old| self.progress.as_ref() == Some(old))
                    && previous.revision.checked_add(1) == Some(self.revision)
                    && matches!(
                        (previous.phase, self.phase),
                        (Prepared, Prepared | Admitted | Abandoned)
                            | (Admitted, Admitted | Completed | Interrupted)
                            | (Interrupted, Completed)
                    )
                    && match (&previous.usage, &self.usage) {
                        (SessionEffectUsage::NotApplicable, SessionEffectUsage::NotApplicable) => {
                            true
                        }
                        (
                            SessionEffectUsage::Unknown,
                            SessionEffectUsage::Unknown | SessionEffectUsage::Observed(_),
                        ) => true,
                        (SessionEffectUsage::Observed(old), SessionEffectUsage::Observed(new)) => {
                            old == new
                        }
                        _ => false,
                    }
            }
        };
        if !valid {
            return Err(WorldError::EntityConflict(
                "Session effect evidence changed or its transition is not allowed".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn references(&self) -> impl Iterator<Item = &JournalValueRef> {
        std::iter::once(&self.input)
            .chain(self.result.iter())
            .chain(self.evidence.iter())
            .chain(self.progress.iter())
            .chain(match &self.usage {
                SessionEffectUsage::Observed(value) => Some(value),
                _ => None,
            })
    }
}

/// One atomic cursor advancement and its changed effects; immutable content is written first.
/// Orphaned content after rollback is harmless and expires with the run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCursorCommit {
    pub key: String,
    /// Zero creates the first cursor; otherwise this must name its current revision.
    pub expected_revision: u64,
    pub state: JournalValueRef,
    pub continuation: JournalValueRef,
    pub effects: Vec<SessionEffectRecord>,
}

impl SessionCursorCommit {
    pub(crate) fn cursor(&self) -> StoreResult<SessionCursor> {
        if self.key.is_empty() || self.key.len() > 512 {
            return Err(invalid("Invalid Session commit key"));
        }
        self.state.identity()?;
        self.continuation.identity()?;
        let revision = self
            .expected_revision
            .checked_add(1)
            .filter(|value| *value <= i64::MAX as u64)
            .ok_or_else(|| invalid("Session cursor revision overflow"))?;
        let mut keys = std::collections::BTreeSet::new();
        for effect in &self.effects {
            if !keys.insert(&effect.key) {
                return Err(invalid("Duplicate Session effect in a commit"));
            }
        }
        Ok(SessionCursor {
            version: 2,
            revision,
            state: self.state.clone(),
            continuation: self.continuation.clone(),
        })
    }

    pub(crate) fn digest(&self) -> StoreResult<String> {
        let bytes = serde_json::to_vec(self).map_err(|error| invalid(&error.to_string()))?;
        Ok(hex::encode(Sha256::digest(bytes)))
    }

    pub(crate) fn references(&self) -> impl Iterator<Item = &JournalValueRef> {
        [&self.state, &self.continuation].into_iter().chain(
            self.effects
                .iter()
                .flat_map(SessionEffectRecord::references),
        )
    }
}

/// Exact committed transition, returned in bounded audit pages.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCursorReceipt {
    pub cursor: SessionCursor,
    pub commit: SessionCursorCommit,
}

/// A public projection of newly committed effect evidence. Each immutable value must be a
/// UTF-8 JSON string containing the exact stream bytes. Receipts retain only its digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEffectAppend {
    pub name: String,
    pub expected_next_index: u64,
    pub chunks: Vec<JournalValueRef>,
}

/// An effect may finish while the Session body is suspended. Commit its current evidence and
/// public projections together without moving the program cursor or replaying earlier effects.
/// Both this operation and cursor advancement update the same authoritative effect rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEffectCommit {
    pub key: String,
    pub effects: Vec<SessionEffectRecord>,
    pub appends: Vec<SessionEffectAppend>,
}

impl SessionEffectCommit {
    pub(crate) fn validate(&self) -> StoreResult<()> {
        if self.key.is_empty() || self.key.len() > 512 || self.effects.is_empty() {
            return Err(invalid("Invalid Session effect commit"));
        }
        let mut keys = std::collections::BTreeSet::new();
        for effect in &self.effects {
            if !keys.insert(&effect.key) {
                return Err(invalid("Duplicate Session effect in a commit"));
            }
        }
        let mut names = std::collections::BTreeSet::new();
        for append in &self.appends {
            if !matches!(
                append.name.as_str(),
                "default" | crate::store::SESSION_LINES_STREAM
            ) || !names.insert(&append.name)
                || append.chunks.is_empty()
                || append
                    .expected_next_index
                    .checked_add(append.chunks.len() as u64)
                    .is_none_or(|end| end > i64::MAX as u64)
            {
                return Err(invalid("Invalid Session effect projection"));
            }
        }
        for reference in self.references() {
            reference.identity()?;
        }
        Ok(())
    }

    pub(crate) fn references(&self) -> impl Iterator<Item = &JournalValueRef> {
        self.effects
            .iter()
            .flat_map(SessionEffectRecord::references)
            .chain(self.appends.iter().flat_map(|append| append.chunks.iter()))
    }

    pub(crate) fn digest(&self) -> StoreResult<String> {
        let bytes = serde_json::to_vec(self).map_err(|error| invalid(&error.to_string()))?;
        Ok(hex::encode(Sha256::digest(bytes)))
    }
}

/// Immutable audit evidence of one atomic effect/projection commit. A repeated key returns
/// this exact receipt even after later effects and the continuation cursor have advanced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionEffectReceipt {
    pub sequence: u64,
    pub commit: SessionEffectCommit,
}

fn invalid(message: &str) -> WorldError {
    WorldError::InvalidRequest(message.into())
}
