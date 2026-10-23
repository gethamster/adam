use crate::{NotionAdapterConfig, NotionError, NotionThreadId, types::chat_error};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::{
    Author, Chat, ChatAdapter, ChatResult, FetchMessagesOptions, FetchResult, FormattedContent,
    Message, MessageMetadata, ThreadInfo, WebhookOptions,
};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::Value;
use std::collections::HashMap;

pub struct NotionAdapter {
    pub(crate) config: NotionAdapterConfig,
    pub(crate) client: reqwest::Client,
    pub(crate) base: url::Url,
    pub(crate) chat: Mutex<Option<adam_chat_adapter::WeakChat>>,
    pub(crate) block_pages: Mutex<HashMap<String, String>>,
    pub(crate) bot_id: std::sync::OnceLock<String>,
    pub(crate) posted: Mutex<HashMap<String, std::time::Instant>>,
    pub(crate) identity_attempt: futures::lock::Mutex<()>,
}

impl NotionAdapter {
    pub fn new(config: NotionAdapterConfig) -> Result<Self, NotionError> {
        let mut base = url::Url::parse(
            config
                .api_url
                .as_deref()
                .unwrap_or("https://api.notion.com/v1/"),
        )
        .map_err(|_| NotionError::Configuration)?;
        let loopback = base.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if config.token.is_empty()
            || config.token.contains(['\r', '\n'])
            || config.verification_token.is_empty()
            || config.user_name.is_empty()
            || !(base.scheme() == "https" || base.scheme() == "http" && loopback)
            || base.host().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err(NotionError::Configuration);
        }
        base.set_path(&format!("{}/", base.path().trim_end_matches('/')));
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|_| NotionError::Transport)?;
        Ok(Self {
            config,
            client,
            base,
            chat: Mutex::new(None),
            block_pages: Mutex::new(HashMap::new()),
            bot_id: std::sync::OnceLock::new(),
            posted: Mutex::new(HashMap::new()),
            identity_attempt: futures::lock::Mutex::new(()),
        })
    }

    pub(crate) fn comment_message(
        &self,
        comment: &Value,
        thread: &NotionThreadId,
    ) -> ChatResult<Message> {
        let id = crate::normalize_uuid(
            comment["id"]
                .as_str()
                .ok_or_else(|| chat_error(NotionError::Response))?,
        )
        .map_err(chat_error)?;
        let text = comment["rich_text"]
            .as_array()
            .map(|runs| {
                runs.iter()
                    .filter_map(|run| {
                        run["plain_text"]
                            .as_str()
                            .or_else(|| run["text"]["content"].as_str())
                    })
                    .collect::<String>()
            })
            .unwrap_or_else(|| comment["markdown"].as_str().unwrap_or_default().into());
        let user_id = comment["created_by"]["id"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let name = comment["created_by"]["name"]
            .as_str()
            .unwrap_or(&user_id)
            .to_string();
        let is_me = self.is_posted(&id)
            || self
                .bot_id
                .get()
                .is_some_and(|id| id.eq_ignore_ascii_case(&user_id));
        Ok(Message {
            id,
            thread_id: thread.encode().map_err(chat_error)?,
            text: text.clone(),
            formatted: FormattedContent(text),
            is_mention: is_me.then_some(false),
            author: Author {
                user_id,
                user_name: name.clone(),
                full_name: name,
                is_me,
                is_bot: adam_chat_adapter::IsBot::Known(
                    comment["created_by"]["type"] == "bot" || is_me,
                ),
                ..Default::default()
            },
            metadata: MessageMetadata {
                date_sent: comment["created_time"]
                    .as_str()
                    .and_then(|date| chrono::DateTime::parse_from_rfc3339(date).ok())
                    .map(|date| date.with_timezone(&chrono::Utc))
                    .unwrap_or(chrono::DateTime::UNIX_EPOCH),
                edited: false,
            },
            raw: serde_json::json!({"comment":comment,"pageId":thread.page_id}),
            ..Default::default()
        })
    }
}

#[async_trait]
impl ChatAdapter for NotionAdapter {
    fn name(&self) -> &str {
        "notion"
    }
    fn user_name(&self) -> &str {
        &self.config.user_name
    }
    fn bot_user_id(&self) -> Option<&str> {
        self.bot_id.get().map(String::as_str)
    }
    fn text_streamer(&self) -> Option<&dyn adam_chat_adapter::ChatTextStreamer> {
        Some(self)
    }
    async fn initialize(&self, chat: Chat) -> ChatResult<()> {
        let mut current = self.chat.lock();
        if let Some(previous) = current
            .as_ref()
            .filter(|previous| previous.upgrade().is_some())
        {
            return if previous == &chat.downgrade() {
                Ok(())
            } else {
                Err(chat_error(NotionError::Configuration))
            };
        }
        *current = Some(chat.downgrade());
        Ok(())
    }
    async fn handle_webhook(
        &self,
        request: ChannelRequest,
        options: WebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        self.webhook(request, options).await
    }
    fn channel_id_from_thread_id(&self, id: &str) -> String {
        NotionThreadId::parse(id)
            .and_then(|thread| thread.channel_id())
            .unwrap_or_default()
    }
    fn decode_thread_id(&self, id: &str) -> serde_json::Map<String, Value> {
        NotionThreadId::parse(id)
            .ok()
            .and_then(|thread| serde_json::to_value(thread).ok())
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default()
    }
    fn encode_thread_id(&self, parts: &serde_json::Map<String, Value>) -> String {
        serde_json::from_value::<NotionThreadId>(Value::Object(parts.clone()))
            .ok()
            .and_then(|thread| thread.encode().ok())
            .unwrap_or_default()
    }
    fn parse_message(&self, raw: &Value) -> ChatResult<Message> {
        let comment = &raw["comment"];
        let thread = NotionThreadId {
            page_id: crate::normalize_uuid(
                raw["pageId"]
                    .as_str()
                    .ok_or_else(|| chat_error(NotionError::Response))?,
            )
            .map_err(chat_error)?,
            discussion_id: comment["discussion_id"]
                .as_str()
                .map(crate::normalize_uuid)
                .transpose()
                .map_err(chat_error)?,
            block_id: None,
        };
        self.comment_message(comment, &thread)
    }
    async fn fetch_thread(&self, id: &str) -> ChatResult<ThreadInfo> {
        let thread = NotionThreadId::parse(id).map_err(chat_error)?;
        let page = self
            .api(
                http::Method::GET,
                &format!("/pages/{}", thread.page_id),
                None,
                &[],
            )
            .await
            .map_err(chat_error)?;
        let mut metadata = serde_json::Map::new();
        metadata.insert("page".into(), page);
        Ok(ThreadInfo {
            id: thread.encode().map_err(chat_error)?,
            channel_id: thread.channel_id().map_err(chat_error)?,
            metadata,
            ..Default::default()
        })
    }
    async fn fetch_messages(
        &self,
        id: &str,
        options: FetchMessagesOptions,
    ) -> ChatResult<FetchResult> {
        self.fetch_history(
            id,
            crate::NotionHistoryOptions {
                limit: options.limit,
                cursor: options.cursor,
                ..Default::default()
            },
        )
        .await
        .map_err(chat_error)
    }
    async fn fetch_message(&self, id: &str, message_id: &str) -> ChatResult<Option<Message>> {
        let thread = NotionThreadId::parse(id).map_err(chat_error)?;
        let comment = self
            .validate_comment(&thread, message_id)
            .await
            .map_err(chat_error)?;
        self.comment_message(&comment, &thread).map(Some)
    }
    async fn post_message(
        &self,
        id: &str,
        message: adam_chat_adapter::AdapterPostableMessage,
    ) -> ChatResult<adam_chat_adapter::RawMessage> {
        self.post(id, message).await.map_err(chat_error)
    }
    async fn edit_message(
        &self,
        id: &str,
        message_id: &str,
        message: adam_chat_adapter::AdapterPostableMessage,
    ) -> ChatResult<adam_chat_adapter::RawMessage> {
        let thread = NotionThreadId::parse(id).map_err(chat_error)?;
        self.validate_comment(&thread, message_id)
            .await
            .map_err(chat_error)?;
        self.update_comment(id, message_id, message)
            .await
            .map_err(chat_error)
    }
    async fn delete_message(&self, id: &str, message_id: &str) -> ChatResult<()> {
        let thread = NotionThreadId::parse(id).map_err(chat_error)?;
        let message_id = crate::normalize_uuid(message_id).map_err(chat_error)?;
        self.validate_comment(&thread, &message_id)
            .await
            .map_err(chat_error)?;
        self.delete_comment(&message_id).await.map_err(chat_error)
    }
}
