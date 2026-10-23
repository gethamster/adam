//! Nonserialized tools configured by trusted application code for one receiving Chat scope.
use crate::{
    AdapterPostableMessage, BoxError, Chat, ChatAdapter, FetchMessagesOptions, FetchResult,
    Message, RawMessage,
};
use std::sync::{Arc, Weak};

/// An opaque runtime identity. It neither owns the runtime nor carries serialized authority.
#[derive(Clone)]
pub struct WeakChat {
    inner: Weak<crate::chat::ChatInner>,
}
impl WeakChat {
    /// Returns None once the receiving runtime has been dropped.
    pub fn upgrade(&self) -> Option<Chat> {
        self.inner.upgrade().map(|inner| Chat { inner })
    }
}
impl PartialEq for WeakChat {
    fn eq(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.inner, &other.inner)
    }
}
impl Eq for WeakChat {}
impl Chat {
    pub fn downgrade(&self) -> WeakChat {
        WeakChat {
            inner: Arc::downgrade(&self.inner),
        }
    }
}

/// A destination fence for native application tools. It does not grant user authorization.
///
/// Construct this from trusted receiving application configuration. Invocation arguments cannot
/// change the Chat, registration, credential context, channel, or thread. Providers still prove
/// that every caller-selected message belongs to that destination before reading or mutating it.
#[derive(Clone)]
pub struct ScopedChatTools {
    chat: WeakChat,
    registration: String,
    adapter: Arc<dyn ChatAdapter>,
    thread: String,
    channel: String,
}

impl ScopedChatTools {
    pub fn new(chat: &Chat, registration: &str, trusted_thread_id: &str) -> Result<Self, BoxError> {
        let adapter = chat
            .try_get_adapter(registration)
            .ok_or("Scoped Chat adapter is not registered")?;
        let channel = adapter.channel_id_from_thread_id(trusted_thread_id);
        if trusted_thread_id.is_empty() || channel.is_empty() {
            return Err("Scoped Chat destination is invalid".into());
        }
        let tools = Self {
            chat: chat.downgrade(),
            registration: registration.into(),
            adapter,
            thread: trusted_thread_id.into(),
            channel,
        };
        tools.check()?;
        Ok(tools)
    }

    fn check(&self) -> Result<(), BoxError> {
        let chat = self
            .chat
            .upgrade()
            .ok_or("Scoped Chat receiving runtime has expired")?;
        let registered = chat
            .try_get_adapter(&self.registration)
            .ok_or("Scoped Chat adapter is not registered")?;
        let receiver = chat
            .receiving_adapter(self.adapter.as_ref())
            .ok_or("Scoped Chat tools do not belong to the receiving Chat")?;
        if !Arc::ptr_eq(&registered, &self.adapter)
            || receiver.0 != self.registration
            || !Arc::ptr_eq(&receiver.1, &self.adapter)
            || self.adapter.channel_id_from_thread_id(&self.thread) != self.channel
        {
            return Err("Scoped Chat tools do not match the receiving registration".into());
        }
        Ok(())
    }

    pub async fn fetch_messages(
        &self,
        options: FetchMessagesOptions,
    ) -> Result<FetchResult, BoxError> {
        self.check()?;
        self.adapter
            .fetch_messages(&self.thread, options)
            .await
            .map_err(Into::into)
    }
    pub async fn fetch_message(&self, id: &str) -> Result<Option<Message>, BoxError> {
        self.check()?;
        self.adapter
            .fetch_message(&self.thread, id)
            .await
            .map_err(Into::into)
    }
    pub async fn post(&self, message: AdapterPostableMessage) -> Result<RawMessage, BoxError> {
        self.check()?;
        self.adapter
            .post_message(&self.thread, message)
            .await
            .map_err(Into::into)
    }
    pub async fn edit(
        &self,
        id: &str,
        message: AdapterPostableMessage,
    ) -> Result<RawMessage, BoxError> {
        self.check()?;
        self.adapter
            .edit_message(&self.thread, id, message)
            .await
            .map_err(Into::into)
    }
    pub async fn delete(&self, id: &str) -> Result<(), BoxError> {
        self.check()?;
        self.adapter
            .delete_message(&self.thread, id)
            .await
            .map_err(Into::into)
    }
    pub async fn add_reaction(&self, id: &str, reaction: &str) -> Result<(), BoxError> {
        self.check()?;
        self.adapter
            .add_reaction(&self.thread, id, reaction)
            .await
            .map_err(Into::into)
    }
    pub async fn remove_reaction(&self, id: &str, reaction: &str) -> Result<(), BoxError> {
        self.check()?;
        self.adapter
            .remove_reaction(&self.thread, id, reaction)
            .await
            .map_err(Into::into)
    }
}
