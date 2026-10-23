use crate::{LinearAdapterConfig, LinearError, LinearThreadId, types::chat_error};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::{
    Author, Chat, ChatAdapter, ChatResult, FetchMessagesOptions, FetchResult, FormattedContent,
    IsBot, Message, MessageMetadata, ThreadInfo, WebhookOptions,
};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::Value;

pub struct LinearAdapter {
    pub(crate) config: LinearAdapterConfig,
    pub(crate) client: reqwest::Client,
    pub(crate) endpoint: url::Url,
    pub(crate) chat: Mutex<Option<adam_chat_adapter::WeakChat>>,
    pub(crate) bot_id: std::sync::OnceLock<String>,
    pub(crate) posted: Mutex<std::collections::HashMap<String, std::time::Instant>>,
    pub(crate) identity_attempt: futures::lock::Mutex<()>,
}

impl LinearAdapter {
    pub fn new(config: LinearAdapterConfig) -> Result<Self, LinearError> {
        let endpoint = url::Url::parse(
            config
                .api_url
                .as_deref()
                .unwrap_or("https://api.linear.app/graphql"),
        )
        .map_err(|_| LinearError::Configuration)?;
        let loopback = endpoint.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if config.token.is_empty()
            || config.token.contains(['\r', '\n'])
            || config.webhook_secret.is_empty()
            || config.user_name.is_empty()
            || !(endpoint.scheme() == "https" || endpoint.scheme() == "http" && loopback)
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(LinearError::Configuration);
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|_| LinearError::Transport)?;
        Ok(Self {
            config,
            client,
            endpoint,
            chat: Mutex::new(None),
            bot_id: std::sync::OnceLock::new(),
            posted: Mutex::new(std::collections::HashMap::new()),
            identity_attempt: futures::lock::Mutex::new(()),
        })
    }

    pub(crate) fn comment_message(
        &self,
        comment: &Value,
        thread: &LinearThreadId,
    ) -> ChatResult<Message> {
        let id = comment["id"]
            .as_str()
            .ok_or_else(|| chat_error(LinearError::Response))?;
        let text = comment["body"].as_str().unwrap_or_default().to_string();
        let user = comment
            .get("user")
            .filter(|user| user.is_object())
            .unwrap_or(&comment["botActor"]);
        let user_id = user["id"].as_str().unwrap_or_default().to_string();
        let name = user["displayName"]
            .as_str()
            .or_else(|| user["userDisplayName"].as_str())
            .or_else(|| user["name"].as_str())
            .unwrap_or(&user_id)
            .to_string();
        let is_me = self.is_posted(id)
            || self
                .bot_id
                .get()
                .is_some_and(|id| id.eq_ignore_ascii_case(&user_id));
        Ok(Message {
            id: id.into(),
            thread_id: thread.encode().map_err(chat_error)?,
            is_mention: if is_me {
                Some(false)
            } else {
                thread.session_id.as_ref().map(|_| true)
            },
            text: text.clone(),
            formatted: FormattedContent(text),
            author: Author {
                user_id,
                user_name: name.clone(),
                full_name: user["name"].as_str().unwrap_or(&name).into(),
                is_bot: IsBot::Known(comment["botActor"].is_object()),
                is_me,
                ..Default::default()
            },
            metadata: MessageMetadata {
                date_sent: comment["createdAt"]
                    .as_str()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|date| date.with_timezone(&chrono::Utc))
                    .unwrap_or(chrono::DateTime::UNIX_EPOCH),
                edited: false,
            },
            raw: serde_json::json!({"comment":comment,"issueId":thread.issue_id,"threadId":thread.encode().map_err(chat_error)?}),
            ..Default::default()
        })
    }
}

#[async_trait]
impl ChatAdapter for LinearAdapter {
    fn name(&self) -> &str {
        "linear"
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
                Err(chat_error(LinearError::Configuration))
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
        LinearThreadId::parse(id)
            .map(|id| id.channel_id())
            .unwrap_or_default()
    }
    fn decode_thread_id(&self, id: &str) -> serde_json::Map<String, Value> {
        LinearThreadId::parse(id)
            .ok()
            .and_then(|id| serde_json::to_value(id).ok())
            .and_then(|id| id.as_object().cloned())
            .unwrap_or_default()
    }
    fn encode_thread_id(&self, parts: &serde_json::Map<String, Value>) -> String {
        serde_json::from_value::<LinearThreadId>(Value::Object(parts.clone()))
            .ok()
            .and_then(|id| id.encode().ok())
            .unwrap_or_default()
    }
    fn parse_message(&self, raw: &Value) -> ChatResult<Message> {
        let thread = LinearThreadId::parse(
            raw["threadId"]
                .as_str()
                .ok_or_else(|| chat_error(LinearError::Response))?,
        )
        .map_err(chat_error)?;
        self.comment_message(raw.get("comment").unwrap_or(raw), &thread)
    }
    async fn fetch_thread(&self, id: &str) -> ChatResult<ThreadInfo> {
        let thread = LinearThreadId::parse(id).map_err(chat_error)?;
        let data = self
            .graphql(
                "IssueThread",
                "query IssueThread($id: String!) { issue(id: $id) { id identifier title url } }",
                serde_json::json!({"id":thread.issue_id}),
            )
            .await
            .map_err(chat_error)?;
        let mut metadata = serde_json::Map::new();
        metadata.insert("issue".into(), data["issue"].clone());
        Ok(ThreadInfo {
            id: thread.encode().map_err(chat_error)?,
            channel_id: thread.channel_id(),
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
            crate::LinearHistoryOptions {
                limit: options.limit,
                cursor: options.cursor,
                ..Default::default()
            },
        )
        .await
        .map_err(chat_error)
    }
    async fn fetch_message(&self, id: &str, message_id: &str) -> ChatResult<Option<Message>> {
        let thread = LinearThreadId::parse(id).map_err(chat_error)?;
        let comment = self
            .validate_comment(&thread, message_id)
            .await
            .map_err(chat_error)?;
        let comment = self.hydrate_author(comment).await.map_err(chat_error)?;
        let canonical = LinearThreadId {
            issue_id: comment["issueId"]
                .as_str()
                .ok_or_else(|| chat_error(LinearError::Response))?
                .into(),
            ..thread
        };
        self.comment_message(&comment, &canonical).map(Some)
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
        let thread = LinearThreadId::parse(id).map_err(chat_error)?;
        if thread.session_id.is_some() {
            return Err(chat_error(LinearError::AppendOnly));
        }
        self.validate_comment(&thread, message_id)
            .await
            .map_err(chat_error)?;
        self.update_comment(id, message_id, message)
            .await
            .map_err(chat_error)
    }
    async fn delete_message(&self, id: &str, message_id: &str) -> ChatResult<()> {
        let thread = LinearThreadId::parse(id).map_err(chat_error)?;
        if thread.session_id.is_some() {
            return Err(chat_error(LinearError::AppendOnly));
        }
        self.validate_comment(&thread, message_id)
            .await
            .map_err(chat_error)?;
        self.delete_comment(message_id).await.map_err(chat_error)
    }
    async fn add_reaction(&self, id: &str, message_id: &str, reaction: &str) -> ChatResult<()> {
        let thread = LinearThreadId::parse(id).map_err(chat_error)?;
        self.validate_comment(&thread, message_id)
            .await
            .map_err(chat_error)?;
        self.react(message_id, reaction).await.map_err(chat_error)
    }
    async fn remove_reaction(&self, id: &str, message_id: &str, _reaction: &str) -> ChatResult<()> {
        LinearThreadId::parse(id).map_err(chat_error)?;
        crate::types::entity_id(message_id).map_err(chat_error)?;
        Ok(())
    }
}
