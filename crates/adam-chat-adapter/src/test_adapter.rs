//! An in-memory [`ChatAdapter`] for tests (`chatSdkChannel.test.ts`'s `TestAdapter`): records
//! every post/edit, can be made to fail `startTyping`/`editMessage` with
//! [`ChatAdapterError::NotImplemented`] to exercise the graceful-degradation paths, and answers
//! `GET` with a CRC-style webhook challenge / `POST` by parsing `{text}` into a mention or
//! `{kind:"action", ...}` into a button click.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};

use adam_channel::http::{ChannelRequest, ChannelResponse};
use http::{Method, StatusCode};

use crate::adapter::{
    ActionEvent, ChatAdapter, ChatAdapterError, ChatResult, RawMessage, WebhookOptions,
};
use crate::chat::ChatInstance;
use crate::message::{Author, Message, parse_markdown};
use crate::postable::AdapterPostableMessage;
use crate::thread::{ChannelVisibility, ThreadInfo};

/// One recorded `postMessage`/`editMessage` call.
#[derive(Clone, Debug, PartialEq)]
pub struct PostedMessage {
    pub thread_id: String,
    pub message: AdapterPostableMessage,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EditedMessage {
    pub thread_id: String,
    pub message_id: String,
    pub message: AdapterPostableMessage,
}

#[derive(Default)]
struct TestAdapterState {
    chat: Option<ChatInstance>,
    posted: Vec<PostedMessage>,
    edited: Vec<EditedMessage>,
    typing_statuses: Vec<Option<String>>,
    typing_requests: Vec<(String, crate::adapter::TypingOptions)>,
    marked_read: Vec<(String, String)>,
    posted_count: u64,
}

/// A fully in-memory [`ChatAdapter`] for unit tests. Every provider-facing call is recorded and
/// answered deterministically; `start_typing_error` / `edit_error` inject a
/// [`ChatAdapterError::NotImplemented`] the way a real adapter without that capability would.
pub struct TestAdapter {
    name: String,
    user_name: String,
    bot_user_id: Option<String>,
    channel_id: String,
    channel_visibility: ChannelVisibility,
    default_is_dm: bool,
    streaming_edits: bool,
    pub start_typing_error: Mutex<Option<&'static str>>,
    pub edit_error: Mutex<Option<&'static str>>,
    state: Mutex<TestAdapterState>,
}

impl TestAdapter {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            user_name: "bot".to_string(),
            bot_user_id: None,
            channel_id: "C01".to_string(),
            channel_visibility: ChannelVisibility::Workspace,
            default_is_dm: false,
            streaming_edits: true,
            start_typing_error: Mutex::new(None),
            edit_error: Mutex::new(None),
            state: Mutex::new(TestAdapterState::default()),
        }
    }

    pub fn with_channel(mut self, channel_id: impl Into<String>) -> Self {
        self.channel_id = channel_id.into();
        self
    }

    /// Fixes `is_dm(_)`'s answer for every thread, mirroring the real `chat` package's
    /// `mock-adapter.ts` `createMockAdapter`, whose `isDM` is a jest mock the caller configures
    /// per test rather than a thread-id heuristic.
    pub fn with_dm(mut self, is_dm: bool) -> Self {
        self.default_is_dm = is_dm;
        self
    }

    pub fn with_streaming_edits(mut self, supported: bool) -> Self {
        self.streaming_edits = supported;
        self
    }

    /// Sets `bot_user_id()`, exercised by `Chat::detect_mention`'s ID-based fallback (e.g.
    /// Slack's `<@U123>`).
    pub fn with_bot_user_id(mut self, bot_user_id: impl Into<String>) -> Self {
        self.bot_user_id = Some(bot_user_id.into());
        self
    }

    pub fn posted(&self) -> Vec<PostedMessage> {
        self.state.lock().posted.clone()
    }

    pub fn edited(&self) -> Vec<EditedMessage> {
        self.state.lock().edited.clone()
    }

    /// Every `mark_read(thread_id, message_id)` call.
    pub fn marked_read(&self) -> Vec<(String, String)> {
        self.state.lock().marked_read.clone()
    }

    pub fn typing_statuses(&self) -> Vec<Option<String>> {
        self.state.lock().typing_statuses.clone()
    }

    pub fn typing_requests(&self) -> Vec<(String, crate::adapter::TypingOptions)> {
        self.state.lock().typing_requests.clone()
    }

    fn test_author() -> Author {
        Author {
            user_id: "user-1".to_string(),
            user_name: "alice".to_string(),
            full_name: "Test User".to_string(),
            email: None,
            is_bot: crate::message::IsBot::Known(false),
            is_me: false,
            is_system: None,
        }
    }
}

#[async_trait]
impl ChatAdapter for TestAdapter {
    fn streams_with_edits(&self) -> bool {
        self.streaming_edits
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn user_name(&self) -> &str {
        &self.user_name
    }

    fn bot_user_id(&self) -> Option<&str> {
        self.bot_user_id.as_deref()
    }

    async fn initialize(&self, chat: ChatInstance) -> ChatResult<()> {
        self.state.lock().chat = Some(chat);
        Ok(())
    }

    async fn handle_webhook(
        &self,
        request: ChannelRequest,
        options: WebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        if request.method == Method::GET {
            let crc_token = request.query("crc_token").unwrap_or_default();
            return Ok(ChannelResponse::json(
                StatusCode::OK,
                &json!({ "response_token": format!("sha256={crc_token}") }),
            ));
        }

        let body: JsonValue = request
            .json()
            .map_err(|error| ChatAdapterError::Other(Box::new(error)))?;
        let chat = self
            .state
            .lock()
            .chat
            .clone()
            .ok_or_else(|| ChatAdapterError::Other("adapter not initialized".into()))?;
        let thread_id = body
            .get("threadId")
            .and_then(JsonValue::as_str)
            .unwrap_or("test:C01:1700000000.000001")
            .to_string();

        if body.get("kind").and_then(JsonValue::as_str) == Some("action") {
            let event = ActionEvent {
                action_id: body
                    .get("actionId")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string(),
                adapter_name: self.name.clone(),
                message_id: "message-1".to_string(),
                thread_id,
                user: Self::test_author(),
                value: body
                    .get("value")
                    .and_then(JsonValue::as_str)
                    .map(str::to_string),
                raw: body.clone(),
            };
            chat.process_action(event, &options)
                .await
                .map_err(ChatAdapterError::Other)?;
            return Ok(ChannelResponse::new(StatusCode::OK));
        }

        let text = body
            .get("text")
            .and_then(JsonValue::as_str)
            .unwrap_or("@bot hello")
            .to_string();
        let is_mention = body.get("isMention").and_then(JsonValue::as_bool);
        let message = Message {
            id: "message-1".to_string(),
            thread_id: thread_id.clone(),
            author: Self::test_author(),
            is_mention,
            reply_to: None,
            formatted: parse_markdown(text.clone()),
            metadata: crate::message::MessageMetadata::default(),
            attachments: Vec::new(),
            raw: body.clone(),
            text,
        };
        let adapter: Arc<dyn ChatAdapter> = chat.get_adapter(&self.name);
        chat.process_message(adapter, &thread_id, message, &options)
            .await
            .map_err(ChatAdapterError::Other)?;
        Ok(ChannelResponse::new(StatusCode::OK))
    }

    fn channel_id_from_thread_id(&self, _thread_id: &str) -> String {
        self.channel_id.clone()
    }

    fn get_channel_visibility(&self, _thread_id: Option<&str>) -> Option<ChannelVisibility> {
        Some(self.channel_visibility)
    }

    fn is_dm(&self, _thread_id: Option<&str>) -> bool {
        self.default_is_dm
    }

    fn parse_message(&self, raw: &JsonValue) -> ChatResult<Message> {
        let text = raw
            .get("text")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        Ok(Message {
            id: "message-1".to_string(),
            thread_id: raw
                .get("threadId")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            author: Self::test_author(),
            formatted: parse_markdown(text.clone()),
            text,
            ..Default::default()
        })
    }

    async fn fetch_thread(&self, thread_id: &str) -> ChatResult<ThreadInfo> {
        Ok(ThreadInfo {
            id: thread_id.to_string(),
            channel_id: self.channel_id.clone(),
            channel_visibility: Some(self.channel_visibility),
            is_dm: self.default_is_dm,
            metadata: Default::default(),
        })
    }

    async fn post_message(
        &self,
        thread_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        let mut state = self.state.lock();
        state.posted.push(PostedMessage {
            thread_id: thread_id.to_string(),
            message: message.clone(),
        });
        state.posted_count += 1;
        let id = format!("posted-{}", state.posted_count);
        Ok(RawMessage {
            id,
            thread_id: thread_id.to_string(),
            raw: serde_json::to_value(&message).unwrap_or(JsonValue::Null),
        })
    }

    async fn edit_message(
        &self,
        thread_id: &str,
        message_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        if let Some(feature) = *self.edit_error.lock() {
            return Err(ChatAdapterError::NotImplemented { feature });
        }
        self.state.lock().edited.push(EditedMessage {
            thread_id: thread_id.to_string(),
            message_id: message_id.to_string(),
            message: message.clone(),
        });
        Ok(RawMessage {
            id: "edited".to_string(),
            thread_id: thread_id.to_string(),
            raw: serde_json::to_value(&message).unwrap_or(JsonValue::Null),
        })
    }

    async fn start_typing(&self, _thread_id: &str, status: Option<&str>) -> ChatResult<()> {
        self.state
            .lock()
            .typing_statuses
            .push(status.map(str::to_string));
        if let Some(feature) = *self.start_typing_error.lock() {
            return Err(ChatAdapterError::NotImplemented { feature });
        }
        Ok(())
    }

    async fn start_typing_with_options(
        &self,
        thread_id: &str,
        options: crate::adapter::TypingOptions,
    ) -> ChatResult<()> {
        self.state
            .lock()
            .typing_requests
            .push((thread_id.into(), options.clone()));
        self.start_typing(thread_id, options.status.as_deref())
            .await
    }

    async fn mark_read(&self, thread_id: &str, message_id: &str) -> ChatResult<()> {
        self.state
            .lock()
            .marked_read
            .push((thread_id.to_string(), message_id.to_string()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chat::{Chat, ChatConfig, Concurrency};
    use crate::memory_state::MemoryState;
    use std::collections::BTreeMap;

    fn chat_with_test_adapter() -> (Chat, Arc<TestAdapter>) {
        let adapter = Arc::new(TestAdapter::new("test"));
        let mut adapters: BTreeMap<String, Arc<dyn ChatAdapter>> = BTreeMap::new();
        adapters.insert("test".to_string(), adapter.clone());
        let chat = Chat::new(ChatConfig {
            user_name: "bot".to_string(),
            adapters,
            state: Arc::new(MemoryState::new()),
            concurrency: Concurrency::Sequential,
        });
        (chat, adapter)
    }

    #[tokio::test]
    async fn dispatches_a_get_crc_challenge_without_touching_chat() {
        let (_chat, adapter) = chat_with_test_adapter();
        let request = ChannelRequest::new(
            Method::GET,
            url::Url::parse("https://example.com/eve/v1/test?crc_token=abc123").unwrap(),
        );
        let response = adapter
            .handle_webhook(request, WebhookOptions::default())
            .await
            .unwrap();
        assert_eq!(response.status, StatusCode::OK);
    }

    #[tokio::test]
    async fn posting_records_the_message_and_returns_an_incrementing_id() {
        let (_chat, adapter) = chat_with_test_adapter();
        let first = adapter
            .post_message("t1", AdapterPostableMessage::markdown("hi"))
            .await
            .unwrap();
        let second = adapter
            .post_message("t1", AdapterPostableMessage::markdown("again"))
            .await
            .unwrap();
        assert_eq!(first.id, "posted-1");
        assert_eq!(second.id, "posted-2");
        assert_eq!(adapter.posted().len(), 2);
    }

    #[tokio::test]
    async fn edit_error_reports_not_implemented() {
        let (_chat, adapter) = chat_with_test_adapter();
        *adapter.edit_error.lock() = Some("editMessage");
        let error = adapter
            .edit_message("t1", "m1", AdapterPostableMessage::markdown("x"))
            .await
            .unwrap_err();
        assert!(crate::adapter::is_not_implemented(&error));
    }
}
