use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::{
    AdapterPostableMessage, Author, ChatAdapter, ChatAdapterError, ChatInstance, ChatResult,
    FetchMessagesOptions, FetchResult, FormattedContent, IsBot, Message, MessageMetadata,
    RawMessage, ThreadInfo, WebhookOptions,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use http::{Method, StatusCode};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::sync::OnceLock;

use crate::{GitLabSubject, GitLabThreadId, GitLabWebhookVerification};
mod operations;
mod profiles;
mod reactions;
mod subjects;
pub use operations::{GitLabFile, GitLabThreadPage};

#[derive(Debug, thiserror::Error)]
pub enum GitLabError {
    #[error("GitLab adapter configuration is invalid")]
    InvalidConfiguration,
    #[error("GitLab thread ID is invalid")]
    InvalidThread,
    #[error("GitLab note ID is invalid")]
    InvalidNote,
    #[error("GitLab user ID is invalid")]
    InvalidUser,
    #[error("GitLab response is invalid")]
    InvalidResponse,
    #[error("GitLab API request failed with status {0}")]
    Api(u16),
    #[error("GitLab API transport failed")]
    Transport,
    #[error("GitLab adapter has not been initialized")]
    NotInitialized,
    #[error("GitLab bot identity is unavailable")]
    UnknownBot,
}

#[derive(Clone)]
pub struct GitLabAdapterConfig {
    pub token: String,
    pub api_url: Option<String>,
    pub user_name: Option<String>,
    pub bot_user_id: Option<u64>,
    pub verification: GitLabWebhookVerification,
}

pub struct GitLabAdapter {
    config: GitLabAdapterConfig,
    client: reqwest::Client,
    base: url::Url,
    chat: Mutex<Option<ChatInstance>>,
    explicit_id: Option<String>,
    detected_bot: OnceLock<(String, String)>,
}

fn chat_error(error: GitLabError) -> ChatAdapterError {
    ChatAdapterError::Other(Box::new(error))
}

impl GitLabAdapter {
    pub fn new(config: GitLabAdapterConfig) -> Result<Self, GitLabError> {
        let mut base = url::Url::parse(
            config
                .api_url
                .as_deref()
                .unwrap_or("https://gitlab.com/api/v4"),
        )
        .map_err(|_| GitLabError::InvalidConfiguration)?;
        let loopback = base.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if config.token.is_empty()
            || config.token.contains(['\r', '\n'])
            || base.host().is_none()
            || !(base.scheme() == "https" || base.scheme() == "http" && loopback)
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || config
                .bot_user_id
                .is_some_and(|id| id == 0 || id > 9_007_199_254_740_991)
            || matches!(&config.verification,GitLabWebhookVerification::Secret(s) if s.is_empty())
        {
            return Err(GitLabError::InvalidConfiguration);
        }
        base.set_path(&format!("{}/", base.path().trim_end_matches('/')));
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|_| GitLabError::Transport)?;
        let explicit_id = config.bot_user_id.map(|id| id.to_string());
        Ok(Self {
            config,
            client,
            base,
            chat: Mutex::new(None),
            explicit_id,
            detected_bot: OnceLock::new(),
        })
    }

    async fn response(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        query: &[(&str, String)],
    ) -> Result<reqwest::Response, GitLabError> {
        let url = self
            .base
            .join(path)
            .map_err(|_| GitLabError::InvalidConfiguration)?;
        if url.origin() != self.base.origin() || !url.path().starts_with(self.base.path()) {
            return Err(GitLabError::InvalidConfiguration);
        }
        let mut request = self
            .client
            .request(method, url)
            .bearer_auth(&self.config.token)
            .query(query);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.map_err(|_| GitLabError::Transport)?;
        if !response.status().is_success() {
            return Err(GitLabError::Api(response.status().as_u16()));
        }
        Ok(response)
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, GitLabError> {
        let response = self.response(method, path, body, &[]).await?;
        if response.status() == StatusCode::NO_CONTENT {
            return Ok(Value::Null);
        }
        response
            .json()
            .await
            .map_err(|_| GitLabError::InvalidResponse)
    }

    async fn identify(&self) -> Result<(), GitLabError> {
        if self.bot_user_id().is_some()
            && (self.config.user_name.is_some() || self.detected_bot.get().is_some())
        {
            return Ok(());
        }
        let user = self.request(Method::GET, "user", None).await?;
        let id = user["id"]
            .as_u64()
            .filter(|id| *id > 0)
            .ok_or(GitLabError::InvalidResponse)?;
        let name = user["username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(GitLabError::InvalidResponse)?;
        let _ = self.detected_bot.set((id.to_string(), name.into()));
        Ok(())
    }

    pub async fn fetch_subject(&self, thread_id: &str) -> Result<GitLabSubject, GitLabError> {
        let thread = GitLabThreadId::parse(thread_id)?;
        let raw = self.subject_body(&thread.path()).await?;
        if raw["confidential"] == true {
            return Err(GitLabError::Api(403));
        }
        Ok(GitLabSubject {
            id: format!(
                "gitlab:{}:{}:{}",
                thread.project_id,
                match thread.noteable_type {
                    crate::NoteableType::MergeRequest => "mr",
                    crate::NoteableType::Issue => "issue",
                },
                thread.noteable_iid
            ),
            title: raw["title"].as_str().unwrap_or_default().into(),
            description: raw["description"].as_str().unwrap_or_default().into(),
            url: raw["web_url"].as_str().unwrap_or_default().into(),
            raw,
        })
    }

    fn raw_message(&self, thread: &GitLabThreadId, note: Value) -> Value {
        json!({"note":note,"projectId":thread.project_id,"noteableType":thread.noteable_type,"noteableIid":thread.noteable_iid,"discussionId":thread.discussion_id})
    }

    async fn write_message(
        &self,
        thread_id: &str,
        message: AdapterPostableMessage,
        note_id: Option<&str>,
    ) -> ChatResult<RawMessage> {
        let thread = GitLabThreadId::parse(thread_id).map_err(chat_error)?;
        let path = if let Some(id) = note_id {
            thread.note_path(id).map_err(chat_error)?
        } else {
            thread.notes_path()
        };
        let body = match message {
            AdapterPostableMessage::Markdown { markdown } => markdown,
            AdapterPostableMessage::Card(card) => render_card(&card.children),
        };
        if body.trim().is_empty() {
            return Err(chat_error(GitLabError::InvalidResponse));
        }
        let note = self
            .request(
                if note_id.is_some() {
                    Method::PUT
                } else {
                    Method::POST
                },
                &path,
                Some(json!({"body":body})),
            )
            .await
            .map_err(chat_error)?;
        let id = note["id"]
            .as_u64()
            .filter(|id| *id > 0)
            .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?
            .to_string();
        Ok(RawMessage {
            id,
            thread_id: thread_id.into(),
            raw: self.raw_message(&thread, note),
        })
    }
}

#[async_trait]
impl ChatAdapter for GitLabAdapter {
    fn streams_with_edits(&self) -> bool {
        false
    }
    fn name(&self) -> &str {
        "gitlab"
    }
    fn user_name(&self) -> &str {
        self.config
            .user_name
            .as_deref()
            .or_else(|| self.detected_bot.get().map(|v| v.1.as_str()))
            .unwrap_or("gitlab-bot")
    }
    fn bot_user_id(&self) -> Option<&str> {
        self.explicit_id
            .as_deref()
            .or_else(|| self.detected_bot.get().map(|v| v.0.as_str()))
    }
    async fn initialize(&self, chat: ChatInstance) -> ChatResult<()> {
        *self.chat.lock() = Some(chat);
        self.identify().await.map_err(chat_error)
    }

    async fn handle_webhook(
        &self,
        request: ChannelRequest,
        options: WebhookOptions,
    ) -> ChatResult<ChannelResponse> {
        if request.method != Method::POST {
            return Ok(ChannelResponse::new(StatusCode::METHOD_NOT_ALLOWED));
        }
        if request.body.len() > 1024 * 1024 {
            return Ok(ChannelResponse::new(StatusCode::PAYLOAD_TOO_LARGE));
        }
        if !self
            .config
            .verification
            .verify_at(&request, Utc::now().timestamp())
        {
            return Ok(ChannelResponse::new(StatusCode::UNAUTHORIZED));
        }
        let Ok(payload) = request.json::<Value>() else {
            return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST));
        };
        if request.header("x-gitlab-event") == Some("Emoji Hook") {
            self.handle_emoji(&payload, &options).await?;
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        let attributes = &payload["object_attributes"];
        if request.header("x-gitlab-event") != Some("Note Hook")
            || payload["object_kind"] != "note"
            || attributes["action"].as_str().is_some_and(|s| s != "create")
            || attributes["system"] == true
            || attributes["internal"] == true
            || attributes["confidential"] == true
            || payload["issue"]["confidential"] == true
            || payload["event_type"] == "confidential_note"
        {
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        self.identify().await.map_err(chat_error)?;
        if payload["user"]["id"]
            .as_u64()
            .map(|id| id.to_string())
            .as_deref()
            == self.bot_user_id()
        {
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        let (kind, parent) = match attributes["noteable_type"].as_str() {
            Some("MergeRequest") => ("merge_request", &payload["merge_request"]),
            Some("Issue") => ("issue", &payload["issue"]),
            _ => return Ok(ChannelResponse::new(StatusCode::OK)),
        };
        let project = payload["project_id"]
            .as_u64()
            .or_else(|| payload["project"]["id"].as_u64());
        if project.is_some()
            && payload["project"]["id"]
                .as_u64()
                .is_some_and(|id| Some(id) != project)
        {
            return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST));
        }
        let raw = json!({"projectId":project,"noteableType":kind,"noteableIid":parent["iid"],"discussionId":attributes["discussion_id"],"note":{
            "id":attributes["id"],"body":attributes["note"],"created_at":attributes["created_at"],"author":payload["user"]}});
        let message = self.parse_message(&raw)?;
        let chat = self
            .chat
            .lock()
            .clone()
            .ok_or_else(|| chat_error(GitLabError::NotInitialized))?;
        let adapter = chat
            .try_get_adapter("gitlab")
            .ok_or_else(|| chat_error(GitLabError::NotInitialized))?;
        chat.process_message(adapter, &message.thread_id.clone(), message, &options)
            .await
            .map_err(ChatAdapterError::Other)?;
        Ok(ChannelResponse::new(StatusCode::OK))
    }

    fn channel_id_from_thread_id(&self, thread_id: &str) -> String {
        GitLabThreadId::parse(thread_id)
            .map(|t| format!("gitlab:{}", t.project_id))
            .unwrap_or_default()
    }

    async fn fetch_message_subject(
        &self,
        message: &Message,
    ) -> ChatResult<Option<adam_chat_adapter::MessageSubject>> {
        subjects::lookup(self, message).await
    }

    fn parse_message(&self, raw: &Value) -> ChatResult<Message> {
        let project = raw["projectId"]
            .as_u64()
            .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?;
        let iid = raw["noteableIid"]
            .as_u64()
            .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?;
        let kind = match raw["noteableType"].as_str() {
            Some("merge_request") => "mr",
            Some("issue") => "issue",
            _ => return Err(chat_error(GitLabError::InvalidResponse)),
        };
        let discussion = raw["discussionId"]
            .as_str()
            .map(|id| format!(":{id}"))
            .unwrap_or_default();
        let thread = GitLabThreadId::parse(&format!("gitlab:{project}:{kind}:{iid}{discussion}"))
            .map_err(chat_error)?;
        let note = &raw["note"];
        let id = note["id"]
            .as_u64()
            .filter(|id| *id > 0)
            .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?;
        let body = note["body"]
            .as_str()
            .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?;
        let user = &note["author"];
        let user_id = user["id"]
            .as_u64()
            .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?
            .to_string();
        let username = user["username"].as_str().unwrap_or_default();
        let date = note["created_at"]
            .as_str()
            .and_then(|s| {
                DateTime::parse_from_rfc3339(s)
                    .ok()
                    .map(|d| d.with_timezone(&Utc))
                    .or_else(|| {
                        chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S UTC")
                            .ok()
                            .map(|date| date.and_utc())
                    })
            })
            .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
        let text = plain_text(body, false);
        let is_mention = mentions(&plain_text(body, true), self.user_name());
        Ok(Message {
            id: id.to_string(),
            thread_id: thread.to_string(),
            author: Author {
                user_id: user_id.clone(),
                user_name: username.into(),
                full_name: user["name"].as_str().unwrap_or(username).into(),
                is_bot: IsBot::Known(profiles::is_bot_user(user)),
                is_me: self.bot_user_id() == Some(user_id.as_str()),
                ..Default::default()
            },
            text,
            formatted: FormattedContent(body.into()),
            metadata: MessageMetadata {
                date_sent: date,
                edited: false,
            },
            is_mention: Some(is_mention),
            raw: raw.clone(),
            ..Default::default()
        })
    }

    async fn get_user(&self, user_id: &str) -> ChatResult<Option<adam_chat_adapter::UserInfo>> {
        self.lookup_user(user_id).await.map_err(chat_error)
    }
    async fn fetch_thread(&self, thread_id: &str) -> ChatResult<ThreadInfo> {
        let subject = self.fetch_subject(thread_id).await.map_err(chat_error)?;
        Ok(ThreadInfo {
            id: thread_id.into(),
            channel_id: self.channel_id_from_thread_id(thread_id),
            metadata: [
                ("title".into(), json!(subject.title)),
                ("webUrl".into(), json!(subject.url)),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        })
    }
    async fn post_message(
        &self,
        thread_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        self.write_message(thread_id, message, None).await
    }
    async fn edit_message(
        &self,
        thread_id: &str,
        message_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        self.write_message(thread_id, message, Some(message_id))
            .await
    }
    async fn delete_message(&self, thread_id: &str, message_id: &str) -> ChatResult<()> {
        let path = GitLabThreadId::parse(thread_id)
            .and_then(|t| t.note_path(message_id))
            .map_err(chat_error)?;
        self.request(Method::DELETE, &path, None)
            .await
            .map_err(chat_error)?;
        Ok(())
    }

    async fn add_reaction(
        &self,
        thread_id: &str,
        message_id: &str,
        reaction: &str,
    ) -> ChatResult<()> {
        self.add_note_reaction(thread_id, message_id, reaction)
            .await
            .map_err(chat_error)
    }

    async fn remove_reaction(
        &self,
        thread_id: &str,
        message_id: &str,
        reaction: &str,
    ) -> ChatResult<()> {
        self.remove_note_reaction(thread_id, message_id, reaction)
            .await
            .map_err(chat_error)
    }
    async fn fetch_messages(
        &self,
        thread_id: &str,
        options: FetchMessagesOptions,
    ) -> ChatResult<FetchResult> {
        let thread = GitLabThreadId::parse(thread_id).map_err(chat_error)?;
        self.fetch_subject(thread_id).await.map_err(chat_error)?;
        let limit = options.limit.unwrap_or(100).clamp(1, 100);
        let (mut notes, cursor) = if let Some(discussion) = &thread.discussion_id {
            let result = self
                .request(
                    Method::GET,
                    &format!("{}/discussions/{discussion}", thread.path()),
                    None,
                )
                .await
                .map_err(chat_error)?;
            (
                result["notes"]
                    .as_array()
                    .cloned()
                    .ok_or_else(|| chat_error(GitLabError::InvalidResponse))?,
                None,
            )
        } else {
            let page = options.cursor.as_deref().unwrap_or("1");
            if page.parse::<u64>().ok().is_none_or(|p| p == 0)
                || !page.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(chat_error(GitLabError::InvalidResponse));
            }
            let response = self
                .response(
                    Method::GET,
                    &thread.notes_path(),
                    None,
                    &[
                        ("sort", "desc".into()),
                        ("order_by", "created_at".into()),
                        ("per_page", limit.to_string()),
                        ("page", page.into()),
                    ],
                )
                .await
                .map_err(chat_error)?;
            let cursor = response
                .headers()
                .get("x-next-page")
                .and_then(|h| h.to_str().ok())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            (
                response
                    .json::<Vec<Value>>()
                    .await
                    .map_err(|_| chat_error(GitLabError::InvalidResponse))?,
                cursor,
            )
        };
        notes.retain(|n| n["system"] != true && n["internal"] != true && n["confidential"] != true);
        let mut messages = notes
            .into_iter()
            .map(|note| self.parse_message(&self.raw_message(&thread, note)))
            .collect::<ChatResult<Vec<_>>>()?;
        messages.sort_by_key(|m| m.metadata.date_sent);
        if messages.len() > limit as usize {
            messages = messages.split_off(messages.len() - limit as usize);
        }
        Ok(FetchResult {
            messages,
            next_cursor: cursor,
        })
    }

    async fn fetch_message(
        &self,
        thread_id: &str,
        message_id: &str,
    ) -> ChatResult<Option<Message>> {
        self.fetch_note(thread_id, message_id)
            .await
            .map_err(chat_error)
    }
}

fn plain_text(body: &str, mentions_only: bool) -> String {
    use pulldown_cmark::{Event, Tag, TagEnd};
    let mut text = String::new();
    let mut excluded = 0usize;
    for event in pulldown_cmark::Parser::new(body) {
        match event {
            Event::Start(Tag::CodeBlock(_) | Tag::BlockQuote(_)) => {
                excluded += 1;
                text.push(' ');
            }
            Event::End(TagEnd::CodeBlock | TagEnd::BlockQuote(_)) => {
                excluded = excluded.saturating_sub(1);
                text.push(' ');
            }
            Event::Text(value) if excluded == 0 || !mentions_only => text.push_str(&value),
            Event::Code(value) if !mentions_only => text.push_str(&value),
            Event::Code(_) | Event::Html(_) | Event::InlineHtml(_) if mentions_only => {
                text.push(' ')
            }
            Event::SoftBreak | Event::HardBreak => text.push('\n'),
            _ => {}
        }
    }
    text
}

fn mentions(text: &str, name: &str) -> bool {
    let needle = format!("@{}", name.to_lowercase());
    let text = text.to_lowercase();
    text.match_indices(&needle).any(|(i, _)| {
        text[..i]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_alphanumeric() && c != '_')
            && text[i + needle.len()..]
                .chars()
                .next()
                .is_none_or(|c| !c.is_alphanumeric() && c != '_' && c != '-')
    })
}

fn render_card(children: &[adam_chat_adapter::CardChild]) -> String {
    children
        .iter()
        .map(|child| match child {
            adam_chat_adapter::CardChild::Text { content } => content.clone(),
            adam_chat_adapter::CardChild::Button { button } => format!(
                "**{}**",
                button.label.replace('\\', "\\\\").replace('*', "\\*")
            ),
            adam_chat_adapter::CardChild::Actions { children } => render_card(children),
        })
        .collect::<Vec<_>>()
        .join("\n")
}
