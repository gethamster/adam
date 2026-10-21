use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::{
    AdapterPostableMessage, Author, ChatAdapter, ChatAdapterError, ChatInstance, ChatResult,
    FetchMessagesOptions, FetchResult, FormattedContent, IsBot, Message, MessageMetadata,
    RawMessage, ThreadInfo, WebhookOptions,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use http::{Method, StatusCode};
use serde_json::{Value, json};
use std::sync::Arc;
mod config;
mod discovery;
pub use config::TwitchConfigOverrides;

pub(crate) type TwitchUserTokenProvider =
    Arc<dyn Fn() -> futures::future::BoxFuture<'static, Result<String, TwitchError>> + Send + Sync>;

/// Credentials are deliberately not Debug/Serialize: callers supply them from their secret store.
pub struct TwitchAdapterConfig {
    pub client_id: String,
    pub client_secret: String,
    pub webhook_secret: String,
    pub bot_user_id: String,
    pub user_name: String,
    pub api_url: Option<String>,
    pub auth_url: Option<String>,
    pub user_access_token: Option<String>,
    pub refresh_token: Option<String>,
    pub encryption_key: Option<[u8; 32]>,
}

#[derive(Debug, thiserror::Error)]
pub enum TwitchError {
    #[error("Twitch adapter configuration is invalid")]
    InvalidConfiguration,
    #[error("Twitch thread ID is invalid")]
    InvalidThread,
    #[error("Twitch message ID is required")]
    InvalidMessage,
    #[error("Twitch user ID is invalid")]
    InvalidUser,
    #[error("Twitch API response is invalid")]
    InvalidResponse,
    #[error("Twitch API failed with status {0}")]
    Api(u16),
    #[error("Twitch declined delivery of the message")]
    Dropped,
    #[error("Twitch API transport failed")]
    Transport,
    #[error("Twitch OAuth authentication failed")]
    Authentication,
    #[error("Twitch whispers require a user access token or refresh token")]
    MissingUserToken,
    #[error("Twitch durable state operation failed")]
    State,
    #[error("Twitch adapter has not been initialized")]
    NotInitialized,
    #[error("Twitch does not support this operation")]
    Unsupported,
}

pub struct TwitchAdapter {
    pub(crate) config: TwitchAdapterConfig,
    pub(crate) client: reqwest::Client,
    api_base: url::Url,
    pub(crate) auth_base: url::Url,
    pub(crate) chat: parking_lot::Mutex<Option<ChatInstance>>,
    pub(crate) app_token: tokio::sync::Mutex<Option<crate::auth::Token>>,
    pub(crate) user_token: tokio::sync::Mutex<Option<crate::auth::Token>>,
    pub(crate) user_access_token_provider: Option<TwitchUserTokenProvider>,
}

fn error(e: TwitchError) -> ChatAdapterError {
    ChatAdapterError::Other(Box::new(e))
}

fn base(value: &str) -> Result<url::Url, TwitchError> {
    let mut url = url::Url::parse(value).map_err(|_| TwitchError::InvalidConfiguration)?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if !(url.scheme() == "https" || url.scheme() == "http" && loopback)
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(TwitchError::InvalidConfiguration);
    }
    url.set_path(&format!("{}/", url.path().trim_end_matches('/')));
    Ok(url)
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|c| c.is_ascii_digit())
        && value.bytes().any(|c| c != b'0')
}

fn thread(value: &str) -> Result<(&str, bool), TwitchError> {
    let (id, whisper) = if let Some(id) = value.strip_prefix("twitch:whisper:") {
        (id, true)
    } else if let Some(id) = value.strip_prefix("twitch:") {
        (id, false)
    } else {
        return Err(TwitchError::InvalidThread);
    };
    if !identifier(id) {
        return Err(TwitchError::InvalidThread);
    }
    Ok((id, whisper))
}

impl TwitchAdapter {
    fn delivery_key(&self, event_id: &str) -> Result<String, TwitchError> {
        use sha2::{Digest, Sha256};
        if event_id.is_empty() || event_id.len() > 512 {
            return Err(TwitchError::InvalidMessage);
        }
        Ok(format!(
            "{}:event:{:x}",
            self.token_key(false),
            Sha256::digest(event_id.as_bytes())
        ))
    }

    /// Host-only reconciliation after inspecting a failed or interrupted delivery and fencing
    /// its previous worker. `completed=true` acknowledges known completed effects; false permits
    /// a retry only after the host established that the previous attempt performed no effects.
    /// This is deliberately not exposed through a webhook or a model tool.
    pub async fn reconcile_delivery(
        &self,
        event_id: &str,
        completed: bool,
    ) -> Result<(), TwitchError> {
        let key = self.delivery_key(event_id)?;
        let chat = self
            .chat
            .lock()
            .clone()
            .ok_or(TwitchError::NotInitialized)?;
        if completed {
            chat.get_state()
                .set(&key, json!({"status":"completed","reconciled":true}))
                .await
                .map_err(|_| TwitchError::State)
        } else {
            chat.get_state()
                .delete(&key)
                .await
                .map_err(|_| TwitchError::State)
        }
    }
    pub fn new(config: TwitchAdapterConfig) -> Result<Self, TwitchError> {
        Self::new_with_identity_validation(config, true)
    }

    fn new_with_identity_validation(
        config: TwitchAdapterConfig,
        complete: bool,
    ) -> Result<Self, TwitchError> {
        Self::validate_config(&config, complete)?;
        Ok(Self {
            api_base: base(
                config
                    .api_url
                    .as_deref()
                    .unwrap_or("https://api.twitch.tv/helix"),
            )?,
            auth_base: base(
                config
                    .auth_url
                    .as_deref()
                    .unwrap_or("https://id.twitch.tv/oauth2"),
            )?,
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .map_err(|_| TwitchError::Transport)?,
            config,
            chat: parking_lot::Mutex::new(None),
            app_token: tokio::sync::Mutex::new(None),
            user_token: tokio::sync::Mutex::new(None),
            user_access_token_provider: None,
        })
    }

    fn validate_config(config: &TwitchAdapterConfig, complete: bool) -> Result<(), TwitchError> {
        if complete && (!identifier(&config.bot_user_id) || config.user_name.is_empty())
            || !config.bot_user_id.is_empty() && !identifier(&config.bot_user_id)
            || !(10..=100).contains(&config.webhook_secret.len())
            || !config.webhook_secret.is_ascii()
            || [&config.client_id, &config.client_secret]
                .iter()
                .any(|s| s.is_empty() || s.contains(['\r', '\n']))
            || config
                .user_access_token
                .as_ref()
                .is_some_and(|s| s.contains(['\r', '\n']))
        {
            return Err(TwitchError::InvalidConfiguration);
        }
        if let Some(api_url) = &config.api_url {
            base(api_url)?;
        }
        if let Some(auth_url) = &config.auth_url {
            base(auth_url)?;
        }
        Ok(())
    }

    /// Supplies a host-owned fresh token for each user-authenticated request. A 401 re-reads
    /// it once. Provider tokens override static/managed user tokens and are never persisted.
    pub fn with_user_access_token_provider<F, Fut>(self, provider: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<String, TwitchError>> + Send + 'static,
    {
        let provider: TwitchUserTokenProvider = Arc::new(move || Box::pin(provider()));
        Self {
            user_access_token_provider: Some(provider),
            ..self
        }
    }

    async fn api(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        body: Option<Value>,
        user: bool,
    ) -> Result<Value, TwitchError> {
        let url = self
            .api_base
            .join(path)
            .map_err(|_| TwitchError::InvalidConfiguration)?;
        if url.origin() != self.api_base.origin() || !url.path().starts_with(self.api_base.path()) {
            return Err(TwitchError::InvalidConfiguration);
        }
        let mut token = self.token(user, None).await?;
        for attempt in 0..2 {
            let mut request = self
                .client
                .request(method.clone(), url.clone())
                .bearer_auth(&token)
                .header("client-id", &self.config.client_id)
                .query(query);
            if let Some(body) = body.as_ref() {
                request = request.json(body)
            }
            let response = request.send().await.map_err(|_| TwitchError::Transport)?;
            if response.status() == StatusCode::UNAUTHORIZED && attempt == 0 {
                token = self.token(user, Some(&token)).await?;
                continue;
            }
            if !response.status().is_success() {
                return Err(TwitchError::Api(response.status().as_u16()));
            }
            if response.status() == StatusCode::NO_CONTENT {
                return Ok(Value::Null);
            }
            return response
                .json()
                .await
                .map_err(|_| TwitchError::InvalidResponse);
        }
        Err(TwitchError::Authentication)
    }

    pub async fn reply(
        &self,
        thread_id: &str,
        parent_id: &str,
        message: AdapterPostableMessage,
    ) -> Result<RawMessage, TwitchError> {
        if parent_id.trim().is_empty() {
            return Err(TwitchError::InvalidMessage);
        }
        self.send(thread_id, message, Some(parent_id)).await
    }

    async fn send(
        &self,
        thread_id: &str,
        message: AdapterPostableMessage,
        parent: Option<&str>,
    ) -> Result<RawMessage, TwitchError> {
        let (id, whisper) = thread(thread_id)?;
        let mut limit = 500;
        let chat = self.chat.lock().clone();
        if whisper
            && let Some(chat) = chat
            && chat
                .get_state()
                .get(&format!(
                    "twitch:whisperer:{}:{id}",
                    self.config.bot_user_id
                ))
                .await
                .map_err(|_| TwitchError::State)?
                .is_some()
        {
            limit = 10_000
        }
        let text = crate::format::render(&message, limit);
        if text.trim().is_empty() {
            return Ok(RawMessage {
                id: format!("twitch-local:{}", uuid::Uuid::new_v4()),
                thread_id: thread_id.into(),
                raw: json!({"localPlaceholder":true}),
            });
        }
        if whisper {
            self.api(
                Method::POST,
                "whispers",
                &[
                    ("from_user_id", &self.config.bot_user_id),
                    ("to_user_id", id),
                ],
                Some(json!({"message":text})),
                true,
            )
            .await?;
            return Ok(RawMessage {
                id: format!("twitch-local:{}", uuid::Uuid::new_v4()),
                thread_id: thread_id.into(),
                raw: json!({"kind":"whisper","providerMessageId":null,"text":text}),
            });
        }
        let mut body =
            json!({"broadcaster_id":id,"sender_id":self.config.bot_user_id,"message":text});
        if let Some(parent) = parent {
            body["reply_parent_message_id"] = parent.into();
        }
        let response = self
            .api(Method::POST, "chat/messages", &[], Some(body), false)
            .await?;
        let sent = &response["data"][0];
        if sent["is_sent"] != true {
            return Err(TwitchError::Dropped);
        }
        let id = sent["message_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(TwitchError::InvalidResponse)?;
        Ok(RawMessage {
            id: id.into(),
            thread_id: thread_id.into(),
            raw: response,
        })
    }

    pub async fn stream_message(
        &self,
        thread_id: &str,
        mut chunks: futures::stream::BoxStream<'_, Result<String, TwitchError>>,
    ) -> Result<RawMessage, TwitchError> {
        use futures::StreamExt;
        thread(thread_id)?;
        let mut text = String::new();
        while let Some(chunk) = chunks.next().await {
            text.push_str(&chunk?)
        }
        self.send(thread_id, AdapterPostableMessage::markdown(text), None)
            .await
    }

    pub async fn subscribe_chat(
        &self,
        broadcaster_id: &str,
        callback: &str,
    ) -> Result<Value, TwitchError> {
        if !identifier(broadcaster_id) {
            return Err(TwitchError::InvalidThread);
        }
        self.subscribe(
            "channel.chat.message",
            json!({"broadcaster_user_id":broadcaster_id,"user_id":self.config.bot_user_id}),
            callback,
        )
        .await
    }
    pub async fn subscribe_whispers(&self, callback: &str) -> Result<Value, TwitchError> {
        self.subscribe(
            "user.whisper.message",
            json!({"user_id":self.config.bot_user_id}),
            callback,
        )
        .await
    }
    async fn subscribe(
        &self,
        kind: &str,
        condition: Value,
        callback: &str,
    ) -> Result<Value, TwitchError> {
        let url = url::Url::parse(callback).map_err(|_| TwitchError::InvalidConfiguration)?;
        if url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(TwitchError::InvalidConfiguration);
        }
        self.api(Method::POST,"eventsub/subscriptions",&[],Some(json!({"type":kind,"version":"1","condition":condition,"transport":{"method":"webhook","callback":callback,"secret":self.config.webhook_secret}})),false).await
    }
}

#[async_trait]
impl ChatAdapter for TwitchAdapter {
    fn streams_with_edits(&self) -> bool {
        false
    }
    fn name(&self) -> &str {
        "twitch"
    }
    fn user_name(&self) -> &str {
        &self.config.user_name
    }
    fn bot_user_id(&self) -> Option<&str> {
        Some(&self.config.bot_user_id)
    }
    async fn initialize(&self, chat: ChatInstance) -> ChatResult<()> {
        *self.chat.lock() = Some(chat);
        Ok(())
    }
    fn is_dm(&self, id: Option<&str>) -> bool {
        id.and_then(|id| thread(id).ok())
            .is_some_and(|(_, whisper)| whisper)
    }
    fn channel_id_from_thread_id(&self, id: &str) -> String {
        thread(id).map(|(id, _)| id.into()).unwrap_or_default()
    }
    async fn fetch_thread(&self, id: &str) -> ChatResult<ThreadInfo> {
        let (channel, whisper) = thread(id).map_err(error)?;
        Ok(ThreadInfo {
            id: id.into(),
            channel_id: channel.into(),
            is_dm: whisper,
            ..Default::default()
        })
    }
    async fn get_user(&self, id: &str) -> ChatResult<Option<adam_chat_adapter::UserInfo>> {
        if id.is_empty() || id.len() > 64 || !id.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(error(TwitchError::InvalidUser));
        }
        let response = self
            .api(Method::GET, "users", &[("id", id)], None, false)
            .await
            .map_err(error)?;
        let users = response["data"]
            .as_array()
            .ok_or_else(|| error(TwitchError::InvalidResponse))?;
        let Some(user) = users.first() else {
            return Ok(None);
        };
        if user["id"].as_str() != Some(id) {
            return Err(error(TwitchError::InvalidResponse));
        }
        let login = user["login"]
            .as_str()
            .filter(|name| !name.is_empty())
            .ok_or_else(|| error(TwitchError::InvalidResponse))?;
        Ok(Some(adam_chat_adapter::UserInfo {
            user_id: id.to_string(),
            user_name: login.to_string(),
            full_name: user["display_name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .unwrap_or(login)
                .to_string(),
            is_bot: false,
            avatar_url: user["profile_image_url"]
                .as_str()
                .filter(|url| !url.is_empty())
                .map(str::to_string),
            email: None,
        }))
    }
    async fn fetch_messages(&self, id: &str, _: FetchMessagesOptions) -> ChatResult<FetchResult> {
        thread(id).map_err(error)?;
        Ok(FetchResult::default())
    }
    async fn post_message(
        &self,
        id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        self.send(id, message, None).await.map_err(error)
    }
    async fn delete_message(&self, id: &str, message_id: &str) -> ChatResult<()> {
        let (channel, whisper) = thread(id).map_err(error)?;
        if whisper {
            return Err(error(TwitchError::Unsupported));
        }
        if message_id.trim().is_empty() {
            return Err(error(TwitchError::InvalidMessage));
        }
        self.api(
            Method::DELETE,
            "moderation/chat",
            &[
                ("broadcaster_id", channel),
                ("moderator_id", &self.config.bot_user_id),
                ("message_id", message_id),
            ],
            None,
            false,
        )
        .await
        .map_err(error)?;
        Ok(())
    }
    async fn start_typing(&self, id: &str, _: Option<&str>) -> ChatResult<()> {
        thread(id).map_err(error)?;
        Ok(())
    }
    fn parse_message(&self, raw: &Value) -> ChatResult<Message> {
        let event = &raw["event"];
        let whisper = raw["kind"] == "whisper";
        let (sender, login, name, id, text, thread_id) = if whisper {
            let sender = event["from_user_id"]
                .as_str()
                .ok_or_else(|| error(TwitchError::InvalidResponse))?;
            (
                sender,
                event["from_user_login"].as_str().unwrap_or(sender),
                event["from_user_name"].as_str().unwrap_or(sender),
                event["whisper_id"].as_str(),
                event["whisper"]["text"].as_str(),
                format!("twitch:whisper:{sender}"),
            )
        } else {
            let sender = event["chatter_user_id"]
                .as_str()
                .ok_or_else(|| error(TwitchError::InvalidResponse))?;
            let broadcaster = event["broadcaster_user_id"]
                .as_str()
                .ok_or_else(|| error(TwitchError::InvalidResponse))?;
            (
                sender,
                event["chatter_user_login"].as_str().unwrap_or(sender),
                event["chatter_user_name"].as_str().unwrap_or(sender),
                event["message_id"].as_str(),
                event["message"]["text"].as_str(),
                format!("twitch:{broadcaster}"),
            )
        };
        thread(&thread_id).map_err(error)?;
        if !identifier(sender) {
            return Err(error(TwitchError::InvalidResponse));
        }
        let text = text.ok_or_else(|| error(TwitchError::InvalidResponse))?;
        let mention = !whisper
            && (event["reply"]["parent_user_id"] == self.config.bot_user_id
                || event["message"]["fragments"]
                    .as_array()
                    .is_some_and(|fragments| {
                        fragments.iter().any(|fragment| {
                            fragment["type"] == "mention"
                                && fragment["mention"]["user_id"] == self.config.bot_user_id
                        })
                    }));
        Ok(Message {
            id: id
                .filter(|id| !id.is_empty())
                .ok_or_else(|| error(TwitchError::InvalidResponse))?
                .into(),
            thread_id,
            author: Author {
                user_id: sender.into(),
                user_name: login.into(),
                full_name: name.into(),
                is_me: sender == self.config.bot_user_id,
                is_bot: IsBot::Unknown(adam_chat_adapter::IsBotUnknown),
                ..Default::default()
            },
            text: text.into(),
            formatted: FormattedContent(text.into()),
            is_mention: Some(mention),
            raw: raw.clone(),
            metadata: MessageMetadata {
                date_sent: raw["receivedAt"]
                    .as_str()
                    .and_then(|date| DateTime::parse_from_rfc3339(date).ok())
                    .map(|date| date.with_timezone(&Utc))
                    .unwrap_or_else(Utc::now),
                edited: false,
            },
            ..Default::default()
        })
    }
    async fn handle_webhook(
        &self,
        request: ChannelRequest,
        options: WebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        if request.method != Method::POST {
            return Ok(ChannelResponse::new(StatusCode::METHOD_NOT_ALLOWED));
        }
        if request.body.len() > 1_048_576 {
            return Ok(ChannelResponse::new(StatusCode::PAYLOAD_TOO_LARGE));
        }
        if !crate::verify_eventsub_at(
            &request,
            &self.config.webhook_secret,
            Utc::now().timestamp(),
        ) {
            return Ok(ChannelResponse::new(StatusCode::FORBIDDEN));
        }
        let Ok(body) = request.json::<Value>() else {
            return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST));
        };
        match request.header("twitch-eventsub-message-type") {
            Some("webhook_callback_verification") => {
                return Ok(match body["challenge"].as_str() {
                    Some(challenge) => ChannelResponse::text(StatusCode::OK, challenge),
                    None => ChannelResponse::new(StatusCode::BAD_REQUEST),
                });
            }
            Some("revocation") => return Ok(ChannelResponse::new(StatusCode::OK)),
            Some("notification") => {}
            _ => return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST)),
        }
        let whisper = match body["subscription"]["type"].as_str() {
            Some("channel.chat.message") => false,
            Some("user.whisper.message") => true,
            _ => return Ok(ChannelResponse::new(StatusCode::OK)),
        };
        let condition = &body["subscription"]["condition"];
        if condition["user_id"] != self.config.bot_user_id
            || (!whisper
                && (condition["broadcaster_user_id"].as_str().is_none()
                    || condition["broadcaster_user_id"] != body["event"]["broadcaster_user_id"]))
        {
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        if whisper && body["event"]["to_user_id"] != self.config.bot_user_id {
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        let raw = json!({"kind":if whisper{"whisper"}else{"chat"},"event":body["event"],"receivedAt":request.header("twitch-eventsub-message-timestamp")});
        let message = match self.parse_message(&raw) {
            Ok(message) => message,
            Err(_) => return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST)),
        };
        if message.author.is_me {
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        let chat = self
            .chat
            .lock()
            .clone()
            .ok_or_else(|| error(TwitchError::NotInitialized))?;
        let key = self
            .delivery_key(
                request
                    .header("twitch-eventsub-message-id")
                    .unwrap_or_default(),
            )
            .map_err(error)?;
        let state = chat.get_state();
        if !state
            .set_if_not_exists(&key, json!({"status":"processing"}))
            .await
            .map_err(|_| error(TwitchError::State))?
        {
            let completed = state
                .get(&key)
                .await
                .map_err(|_| error(TwitchError::State))?
                .is_some_and(|record| record["status"] == "completed");
            // An unknown outcome requires host reconciliation, never a duplicate effect.
            return Ok(ChannelResponse::new(if completed {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }));
        }
        if whisper {
            chat.get_state()
                .set(
                    &format!(
                        "twitch:whisperer:{}:{}",
                        self.config.bot_user_id, message.author.user_id
                    ),
                    json!(true),
                )
                .await
                .map_err(|_| error(TwitchError::State))?;
        }
        let id = message.thread_id.clone();
        let adapter = chat.get_adapter("twitch");
        match chat.process_message(adapter, &id, message, &options).await {
            Ok(()) => state
                .set(&key, json!({"status":"completed"}))
                .await
                .map_err(|_| error(TwitchError::State))?,
            Err(error) => {
                state
                    .set(&key, json!({"status":"failed"}))
                    .await
                    .map_err(|_| self::error(TwitchError::State))?;
                return Err(ChatAdapterError::Other(error));
            }
        }
        Ok(ChannelResponse::new(StatusCode::OK))
    }
}
