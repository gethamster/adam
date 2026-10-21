//! The `ChatAdapter` trait every provider (Slack, Twilio, Linq, Photon, a test double, …)
//! implements, derived from `chatSdkChannel.ts`/`chatSdkChannel.test.ts`'s `TestAdapter` and
//! from the Linq/Photon adapters' extra `markRead` method.

use std::sync::Arc;

use async_trait::async_trait;
use futures::future::BoxFuture;
use serde_json::{Map as JsonObject, Value as JsonValue};

use adam_channel::http::{ChannelRequest, ChannelResponse};

use crate::message::{FormattedContent, Message};
use crate::postable::AdapterPostableMessage;
use crate::thread::ThreadInfo;

/// True when `error` signals a Chat adapter operation the active adapter does not support
/// (`isNotImplemented`). Optional capabilities (typing indicators, streaming edits, …) degrade
/// gracefully instead of failing the whole event handler.
#[derive(Debug, thiserror::Error)]
pub enum ChatAdapterError {
    #[error("{feature} is not implemented by this Chat adapter")]
    NotImplemented { feature: &'static str },
    #[error("{0}")]
    Other(#[from] crate::BoxError),
}

/// `isNotImplemented(error)`.
pub fn is_not_implemented(error: &ChatAdapterError) -> bool {
    matches!(error, ChatAdapterError::NotImplemented { .. })
}

pub type ChatResult<T> = Result<T, ChatAdapterError>;

/// Keeps background work alive after a webhook handler returns its response
/// (`WebhookOptions.waitUntil`).
pub type WaitUntilFn = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// Extra options a channel passes into `ChatAdapter::handle_webhook` (`chat`'s
/// `WebhookOptions`, minus eve's own `waitUntil`, which `adam-channel-chat` supplies).
#[derive(Clone, Default)]
pub struct WebhookOptions {
    pub wait_until: Option<WaitUntilFn>,
}

impl WebhookOptions {
    pub fn wait_until(&self, task: impl std::future::Future<Output = ()> + Send + 'static) {
        if let Some(wait_until) = &self.wait_until {
            wait_until(Box::pin(task));
        }
    }
}

/// The adapter's confirmation that a post/edit landed, including the provider's raw response
/// (`chat`'s `RawMessage`).
#[derive(Clone, Debug, PartialEq)]
pub struct RawMessage {
    pub id: String,
    pub thread_id: String,
    pub raw: JsonValue,
}

/// Result of `ChatAdapter::fetch_messages` (`chat`'s `FetchResult`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FetchResult {
    pub messages: Vec<Message>,
    pub next_cursor: Option<String>,
}

/// Options for `ChatAdapter::fetch_messages`.
#[derive(Clone, Debug, Default)]
pub struct FetchMessagesOptions {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

/// Context for a typing indicator (`vercel/chat#918`). Providers such as Twilio WhatsApp
/// require the inbound message ID rather than just the conversation ID.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TypingOptions {
    pub status: Option<String>,
    pub message_id: Option<String>,
}

/// One inbound button/interactive-component click (`chat`'s `ActionEvent`, delivered to
/// `Chat::process_action` from an adapter's `handleWebhook`).
#[derive(Clone, Debug)]
pub struct ActionEvent {
    pub action_id: String,
    pub adapter_name: String,
    pub message_id: String,
    pub thread_id: String,
    pub user: crate::message::Author,
    pub value: Option<String>,
    pub raw: JsonValue,
}

/// A provider integration eve's Chat SDK channel dispatches through: message send/edit/delete,
/// threads, typing, cards, reactions, file upload, user/channel lookup, webhook verification,
/// and event normalization (`chat`'s `Adapter` interface).
///
/// Every method beyond `name`/`user_name`/`handle_webhook`/`parse_message`/`fetch_thread`/
/// `post_message` has a `NotImplemented` default, mirroring how real Chat SDK adapters only
/// implement the operations their provider supports; `chatSdkChannel`'s default event handlers
/// treat [`ChatAdapterError::NotImplemented`] as a signal to degrade gracefully.
#[async_trait]
pub trait ChatAdapter: Send + Sync {
    /// Stable adapter name, also the map key `chatSdkChannel({ adapters })` registers it under.
    fn name(&self) -> &str;
    /// Display name for the bot on this provider.
    fn user_name(&self) -> &str;
    /// Bot user ID for platforms that use IDs in mentions (e.g. Slack's `<@U123>`, Discord's
    /// `<@123456789012345678>`). `Chat::detect_mention` checks this in addition to
    /// `user_name` when an adapter reports no definitive `Message::is_mention`.
    fn bot_user_id(&self) -> Option<&str> {
        None
    }

    /// Optional native text-stream capability, selected before attempting remote effects.
    /// Once selected, failures propagate; callers never retry them through post/edit fallback.
    fn text_streamer(&self) -> Option<&dyn crate::ChatTextStreamer> {
        None
    }

    /// Whether a channel should publish model deltas by editing an anchor message. Adapters
    /// with buffered-only streams return false, so the canonical completed answer posts once.
    fn streams_with_edits(&self) -> bool {
        true
    }

    /// Runs once, before the adapter's webhook can receive traffic. Adapters that need to call
    /// back into the runtime (background delivery, token refresh scheduling, …) stash `chat`
    /// here; most adapters have nothing to do.
    async fn initialize(&self, _chat: crate::chat::ChatInstance) -> ChatResult<()> {
        Ok(())
    }

    /// Verifies and parses one inbound HTTP request, then dispatches it to the owning
    /// [`crate::chat::Chat`] runtime (`processMessage`/`processAction`) before answering it.
    async fn handle_webhook(
        &self,
        request: ChannelRequest,
        options: WebhookOptions,
    ) -> ChatResult<ChannelResponse>;

    /// Derives the provider channel/room id from a thread id (`channelIdFromThreadId`).
    fn channel_id_from_thread_id(&self, thread_id: &str) -> String {
        thread_id.to_string()
    }

    /// Splits a composite thread id into its provider-specific parts (`decodeThreadId`).
    fn decode_thread_id(&self, thread_id: &str) -> JsonObject<String, JsonValue> {
        let mut object = JsonObject::new();
        object.insert(
            "threadId".to_string(),
            JsonValue::String(thread_id.to_string()),
        );
        object
    }

    /// The inverse of [`ChatAdapter::decode_thread_id`] (`encodeThreadId`).
    fn encode_thread_id(&self, parts: &JsonObject<String, JsonValue>) -> String {
        parts
            .get("threadId")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string()
    }

    /// Reports a thread's visibility when the adapter can determine it without a network call
    /// (`getChannelVisibility`).
    fn get_channel_visibility(
        &self,
        _thread_id: Option<&str>,
    ) -> Option<crate::thread::ChannelVisibility> {
        None
    }

    /// Whether a thread is a direct message (`isDM`).
    fn is_dm(&self, _thread_id: Option<&str>) -> bool {
        false
    }

    /// Normalizes a provider-native payload into a [`Message`] (`parseMessage`).
    fn parse_message(&self, raw: &JsonValue) -> ChatResult<Message>;

    /// Renders provider-native formatted content back to plain text (`renderFormatted`).
    fn render_formatted(&self, content: &FormattedContent) -> String {
        content.0.clone()
    }

    /// Fetches one message under the supplied thread scope (`fetchMessage`).
    async fn fetch_message(
        &self,
        _thread_id: &str,
        _message_id: &str,
    ) -> ChatResult<Option<Message>> {
        Err(ChatAdapterError::NotImplemented {
            feature: "fetchMessage",
        })
    }

    /// Pages through a thread's message history (`fetchMessages`).
    async fn fetch_messages(
        &self,
        _thread_id: &str,
        _options: FetchMessagesOptions,
    ) -> ChatResult<FetchResult> {
        Err(ChatAdapterError::NotImplemented {
            feature: "fetchMessages",
        })
    }

    /// Informational parent subject for an already normalized message. No caller authority is
    /// inferred from its fields; implementations enforce current provider visibility/scope.
    async fn fetch_message_subject(
        &self,
        _message: &Message,
    ) -> ChatResult<Option<crate::MessageSubject>> {
        Ok(None)
    }

    /// A populated cache never waives access checks. Providers may reuse only after a fresh
    /// access/scope check; default behavior refreshes through the current credential context.
    async fn revalidate_message_subject(
        &self,
        message: &Message,
        _cached: &crate::MessageSubject,
    ) -> ChatResult<crate::SubjectCacheValidation> {
        self.fetch_message_subject(message)
            .await
            .map(|subject| crate::SubjectCacheValidation::Refreshed(subject.map(Box::new)))
    }

    /// Looks up a thread's channel id and visibility (`fetchThread`).
    async fn fetch_thread(&self, thread_id: &str) -> ChatResult<ThreadInfo>;

    /// Looks up an informational provider user profile (`getUser`). Not an authentication API.
    async fn get_user(&self, _user_id: &str) -> ChatResult<Option<crate::user::UserInfo>> {
        Err(ChatAdapterError::NotImplemented { feature: "getUser" })
    }

    /// Posts a new message to a thread (`postMessage`).
    async fn post_message(
        &self,
        thread_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage>;

    /// Edits a previously posted message in place (`editMessage`).
    async fn edit_message(
        &self,
        _thread_id: &str,
        _message_id: &str,
        _message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        Err(ChatAdapterError::NotImplemented {
            feature: "editMessage",
        })
    }

    /// Deletes a previously posted message (`deleteMessage`).
    async fn delete_message(&self, _thread_id: &str, _message_id: &str) -> ChatResult<()> {
        Err(ChatAdapterError::NotImplemented {
            feature: "deleteMessage",
        })
    }

    /// Adds a reaction to a message (`addReaction`).
    async fn add_reaction(
        &self,
        _thread_id: &str,
        _message_id: &str,
        _reaction: &str,
    ) -> ChatResult<()> {
        Err(ChatAdapterError::NotImplemented {
            feature: "addReaction",
        })
    }

    /// Removes a reaction from a message (`removeReaction`).
    async fn remove_reaction(
        &self,
        _thread_id: &str,
        _message_id: &str,
        _reaction: &str,
    ) -> ChatResult<()> {
        Err(ChatAdapterError::NotImplemented {
            feature: "removeReaction",
        })
    }

    /// Posts a typing indicator (`startTyping`).
    async fn start_typing(&self, _thread_id: &str, _status: Option<&str>) -> ChatResult<()> {
        Err(ChatAdapterError::NotImplemented {
            feature: "startTyping",
        })
    }

    /// Typing with current-message context. Existing adapters retain their status-only
    /// implementation; adapters requiring a message ID override this method.
    async fn start_typing_with_options(
        &self,
        thread_id: &str,
        options: TypingOptions,
    ) -> ChatResult<()> {
        self.start_typing(thread_id, options.status.as_deref())
            .await
    }

    /// Marks an inbound message read. Not part of the base `chat` `Adapter` interface, but
    /// implemented by both `@linqapp/chat-sdk-adapter` and `@photon-ai/chat-adapter-imessage`,
    /// the two provider adapters this port carries through `adam-chat-adapter-linq` and
    /// `adam-chat-adapter-imessage`.
    async fn mark_read(&self, _thread_id: &str, _message_id: &str) -> ChatResult<()> {
        Err(ChatAdapterError::NotImplemented {
            feature: "markRead",
        })
    }
}
