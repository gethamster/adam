//! Explicit receiving-adapter message binding. Handles serialize only the existing Message wire.
use crate::{BoxError, Chat, ChatAdapter, Message, Thread};
use serde::{Deserialize, Serialize, Serializer};
use std::{ops::Deref, sync::Arc, time::Duration};
use tokio::sync::OnceCell;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubjectPerson {
    pub id: String,
    pub name: String,
}

/// Informational issue/merge-request context. This never establishes a caller's authorization.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MessageSubject {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<SubjectPerson>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<SubjectPerson>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    pub raw: serde_json::Value,
}

/// Reuse requires a fresh provider access/scope check. The default adapter contract refreshes.
pub enum SubjectCacheValidation {
    Reuse,
    Refreshed(Option<Box<MessageSubject>>),
}

/// Read-only message view with one explicitly selected adapter. Neither bindings nor caches
/// deserialize automatically. Rebinding with another receiving Chat creates independent caches.
#[derive(Clone)]
pub struct MessageHandle {
    root: Arc<Message>,
    depth: usize,
    adapter: Arc<dyn ChatAdapter>,
    subjects: Arc<Vec<OnceCell<Option<MessageSubject>>>>,
}

impl MessageHandle {
    fn bind(adapter: Arc<dyn ChatAdapter>, message: &Message) -> Result<Self, BoxError> {
        let mut cursor = Some(message);
        let mut subjects = Vec::new();
        while let Some(message) = cursor {
            if subjects.len() >= 32
                || !valid_identity(&message.id)
                || !valid_identity(&message.thread_id)
            {
                return Err("Invalid or overdeep bound message identity".into());
            }
            subjects.push(OnceCell::new());
            cursor = message.reply_to.as_deref();
        }
        Ok(Self {
            root: Arc::new(message.clone()),
            depth: 0,
            adapter,
            subjects: Arc::new(subjects),
        })
    }

    fn message(&self) -> &Message {
        let mut message = self.root.as_ref();
        for _ in 0..self.depth {
            message = message.reply_to.as_deref().expect("validated reply depth");
        }
        message
    }

    /// Replies retain the same adapter while sharing the immutable wire tree and per-node cache.
    pub fn reply_to(&self) -> Option<Self> {
        self.message().reply_to.as_ref().map(|_| Self {
            depth: self.depth + 1,
            ..self.clone()
        })
    }

    pub fn to_json(&self) -> serde_json::Value {
        self.message().to_json()
    }

    #[allow(
        clippy::disallowed_methods,
        reason = "Native adapter I/O deadline, outside replayed workflow bodies"
    )]
    async fn fetch_subject(&self) -> Option<MessageSubject> {
        tokio::time::timeout(
            Duration::from_secs(3),
            self.adapter.fetch_message_subject(self.message()),
        )
        .await
        .ok()?
        .ok()?
        .filter(valid_subject)
    }

    /// Best effort, bounded lookup. Every subsequent cached positive result is revalidated;
    /// negative/failed lookups refresh rather than retaining stale access decisions.
    #[allow(
        clippy::disallowed_methods,
        reason = "Native adapter I/O deadline, outside replayed workflow bodies"
    )]
    pub async fn subject(&self) -> Option<MessageSubject> {
        let cell = &self.subjects[self.depth];
        match cell.get() {
            Some(Some(cached)) => {
                match tokio::time::timeout(
                    Duration::from_secs(3),
                    self.adapter
                        .revalidate_message_subject(self.message(), cached),
                )
                .await
                .ok()?
                .ok()?
                {
                    SubjectCacheValidation::Reuse => Some(cached.clone()),
                    SubjectCacheValidation::Refreshed(subject) => {
                        subject.map(|subject| *subject).filter(valid_subject)
                    }
                }
            }
            Some(None) => self.fetch_subject().await,
            None => cell.get_or_init(|| self.fetch_subject()).await.clone(),
        }
    }
}

fn valid_identity(value: &str) -> bool {
    !value.is_empty() && value.len() <= 2048 && !value.chars().any(char::is_control)
}
fn valid_subject(subject: &MessageSubject) -> bool {
    valid_identity(&subject.id) && valid_identity(&subject.kind)
}
impl Deref for MessageHandle {
    type Target = Message;
    fn deref(&self) -> &Message {
        self.message()
    }
}
impl Serialize for MessageHandle {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.message().serialize(serializer)
    }
}
impl std::fmt::Debug for MessageHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessageHandle")
            .field("adapter", &self.adapter.name())
            .field("id", &self.message().id)
            .field("thread_id", &self.message().thread_id)
            .finish_non_exhaustive()
    }
}
impl Chat {
    pub fn owns_adapter(&self, adapter: &Arc<dyn ChatAdapter>) -> bool {
        self.inner
            .config
            .adapters
            .values()
            .any(|registered| Arc::ptr_eq(registered, adapter))
    }
    pub fn restore_message(
        &self,
        adapter_name: &str,
        message: &Message,
    ) -> Result<MessageHandle, BoxError> {
        let adapter = self
            .try_get_adapter(adapter_name)
            .ok_or("Message adapter is not registered with this Chat")?;
        self.restore_message_with_adapter(adapter, message)
    }
    pub fn restore_message_with_adapter(
        &self,
        adapter: Arc<dyn ChatAdapter>,
        message: &Message,
    ) -> Result<MessageHandle, BoxError> {
        if !self.owns_adapter(&adapter) {
            return Err("Message adapter does not belong to this Chat".into());
        }
        MessageHandle::bind(adapter, message)
    }
}
impl Thread {
    pub fn current_message_handle(&self) -> Result<Option<MessageHandle>, BoxError> {
        if self.owner.is_some() {
            self.checked_owner()?;
        }
        self.current_message
            .as_ref()
            .map(|message| {
                if message.thread_id != self.id {
                    return Err("Current message is outside its thread scope".into());
                }
                MessageHandle::bind(self.adapter.clone(), message)
            })
            .transpose()
    }
}
