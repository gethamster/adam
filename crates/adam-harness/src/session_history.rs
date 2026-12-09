//! Immutable shared session history. Updating metadata must not copy every earlier message.
use adam_protocol::ModelMessage;
use std::sync::{Arc, OnceLock};

/// A verified storage boundary for an immutable prefix of model history.
/// This process-local annotation is never accepted from serialized model or client input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryAnchor {
    pub run_id: String,
    pub digest: String,
    pub messages: usize,
    pub segment_start: usize,
}

/// A snapshot of model history shared by session metadata updates.
#[derive(Clone, Debug, Default)]
pub struct SessionHistory {
    messages: Arc<Vec<ModelMessage>>,
    checkpoint: Arc<OnceLock<HistoryAnchor>>,
    prefix: Option<HistoryAnchor>,
}

impl PartialEq for SessionHistory {
    fn eq(&self, other: &Self) -> bool {
        self.messages == other.messages
    }
}

impl SessionHistory {
    /// The unchanged persisted prefix. Appending messages preserves this boundary; arbitrary
    /// mutable slice access invalidates it. It is scoped to the run that verified its content.
    pub fn persisted_prefix(&self, run_id: &str) -> Option<&HistoryAnchor> {
        self.checkpoint
            .get()
            .or(self.prefix.as_ref())
            .filter(|anchor| anchor.run_id == run_id)
    }

    /// Attaches a boundary only after the owning store persisted or verified this exact history.
    pub fn mark_persisted(&self, anchor: HistoryAnchor) -> crate::HarnessResult<()> {
        if anchor.segment_start >= anchor.messages
            || anchor.messages != self.len()
            || anchor.run_id.is_empty()
            || anchor.digest.len() != 32
            || !anchor
                .digest
                .bytes()
                .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
        {
            return Err(crate::HarnessError::type_error(
                "Invalid persisted history boundary.",
            ));
        }
        if let Err(anchor) = self.checkpoint.set(anchor) {
            if self.checkpoint.get() != Some(&anchor) {
                return Err(crate::HarnessError::type_error(
                    "History already has a different persisted boundary.",
                ));
            }
        }
        Ok(())
    }

    fn changed_from(&mut self, index: usize) {
        let mut prefix = self
            .checkpoint
            .get()
            .cloned()
            .or_else(|| self.prefix.clone());
        if let Some(anchor) = prefix.as_mut() {
            anchor.messages = anchor.messages.min(index);
        }
        self.prefix = prefix.filter(|anchor| anchor.messages > 0);
        self.checkpoint = Arc::new(OnceLock::new());
    }

    /// Appends a new message without invalidating the already persisted prefix.
    pub fn push(&mut self, message: ModelMessage) {
        self.changed_from(self.len());
        Arc::make_mut(&mut self.messages).push(message);
    }

    /// Appends new messages while retaining their immutable predecessor's identity.
    pub fn extend(&mut self, messages: impl IntoIterator<Item = ModelMessage>) {
        let mut messages = messages.into_iter().peekable();
        if messages.peek().is_none() {
            return;
        }
        self.changed_from(self.len());
        Arc::make_mut(&mut self.messages).extend(messages);
    }

    /// Editing a tail message keeps every earlier message's persisted identity.
    pub fn last_mut(&mut self) -> Option<&mut ModelMessage> {
        if self.is_empty() {
            return None;
        }
        self.changed_from(self.len() - 1);
        Arc::make_mut(&mut self.messages).last_mut()
    }

    pub fn pop(&mut self) -> Option<ModelMessage> {
        if self.is_empty() {
            return None;
        }
        self.changed_from(self.len() - 1);
        Arc::make_mut(&mut self.messages).pop()
    }

    pub fn truncate(&mut self, len: usize) {
        if len >= self.len() {
            return;
        }
        self.changed_from(len);
        Arc::make_mut(&mut self.messages).truncate(len);
    }

    /// An explicitly selected edit preserves every message before that position.
    pub fn get_mut(&mut self, index: usize) -> Option<&mut ModelMessage> {
        if index >= self.len() {
            return None;
        }
        self.changed_from(index);
        Arc::make_mut(&mut self.messages).get_mut(index)
    }

    pub fn insert(&mut self, index: usize, message: ModelMessage) {
        self.changed_from(index);
        Arc::make_mut(&mut self.messages).insert(index, message);
    }

    /// Split only at a known edit boundary; the retained prefix keeps its storage identity.
    pub fn split_off(&mut self, index: usize) -> Vec<ModelMessage> {
        self.changed_from(index);
        Arc::make_mut(&mut self.messages).split_off(index)
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

impl From<Vec<ModelMessage>> for SessionHistory {
    fn from(value: Vec<ModelMessage>) -> Self {
        Self {
            messages: Arc::new(value),
            ..Self::default()
        }
    }
}
impl std::ops::Deref for SessionHistory {
    type Target = Vec<ModelMessage>;
    fn deref(&self) -> &Self::Target {
        &self.messages
    }
}
impl std::ops::DerefMut for SessionHistory {
    fn deref_mut(&mut self) -> &mut Self::Target {
        {
            self.changed_from(0);
            Arc::make_mut(&mut self.messages)
        }
    }
}
impl<'a> IntoIterator for &'a SessionHistory {
    type Item = &'a ModelMessage;
    type IntoIter = std::slice::Iter<'a, ModelMessage>;
    fn into_iter(self) -> Self::IntoIter {
        self.messages.iter()
    }
}
impl IntoIterator for SessionHistory {
    type Item = ModelMessage;
    type IntoIter = std::vec::IntoIter<ModelMessage>;
    fn into_iter(self) -> Self::IntoIter {
        Arc::unwrap_or_clone(self.messages).into_iter()
    }
}
impl serde::Serialize for SessionHistory {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.messages.as_ref().serialize(serializer)
    }
}
impl<'de> serde::Deserialize<'de> for SessionHistory {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<ModelMessage>::deserialize(deserializer).map(Self::from)
    }
}
impl PartialEq<Vec<ModelMessage>> for SessionHistory {
    fn eq(&self, other: &Vec<ModelMessage>) -> bool {
        self.messages.as_ref() == other
    }
}
impl PartialEq<SessionHistory> for Vec<ModelMessage> {
    fn eq(&self, other: &SessionHistory) -> bool {
        self == other.messages.as_ref()
    }
}
impl From<SessionHistory> for Vec<ModelMessage> {
    fn from(value: SessionHistory) -> Self {
        Arc::unwrap_or_clone(value.messages)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn snapshot_clones_share_history_and_mutation_keeps_prior_snapshots_exact() {
        let history = SessionHistory::from(vec![ModelMessage::user_text("x".repeat(65536))]);
        let mut copy = history.clone();
        for _ in 0..100 {
            assert_eq!(history.as_ptr(), history.clone().as_ptr());
        }
        copy.push(ModelMessage::user_text("next"));
        assert_eq!(history.len(), 1);
        assert_eq!(copy.len(), 2);
        assert_ne!(history.as_ptr(), copy.as_ptr());
        assert_eq!(
            serde_json::to_value(&history).unwrap(),
            serde_json::to_value(&history[..]).unwrap()
        );
    }
}

impl AsRef<[ModelMessage]> for SessionHistory {
    fn as_ref(&self) -> &[ModelMessage] {
        self.messages.as_slice()
    }
}

impl From<&SessionHistory> for SessionHistory {
    fn from(value: &SessionHistory) -> Self {
        value.clone()
    }
}
impl From<&[ModelMessage]> for SessionHistory {
    fn from(value: &[ModelMessage]) -> Self {
        value.to_vec().into()
    }
}
impl From<&Vec<ModelMessage>> for SessionHistory {
    fn from(value: &Vec<ModelMessage>) -> Self {
        value.clone().into()
    }
}
impl<const N: usize> From<&[ModelMessage; N]> for SessionHistory {
    fn from(value: &[ModelMessage; N]) -> Self {
        value.as_slice().into()
    }
}
