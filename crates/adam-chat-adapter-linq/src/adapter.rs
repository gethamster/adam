//! [`LinqAdapter`]: the `ChatAdapter` implementation `create_linq_adapter` returns
//! (`createLinqAdapter` from `@linqapp/chat-sdk-adapter`, as consumed by
//! `public/channels/linq/linqChannel.ts`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value as JsonValue;

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::adapter::{
    ChatAdapter, ChatAdapterError, ChatResult, FetchMessagesOptions, FetchResult, RawMessage,
    WebhookOptions,
};
use adam_chat_adapter::chat::ChatInstance;
use adam_chat_adapter::message::{Attachment, AttachmentType, Author, Message, parse_markdown};
use adam_chat_adapter::postable::AdapterPostableMessage;
use adam_chat_adapter::thread::{ChannelVisibility, ThreadInfo};
use http::{Method, StatusCode};
use parking_lot::Mutex;

use crate::client::{LinqApiClient, LinqCredentials};
use crate::verify::LinqWebhookVerifier;

/// `LinqCredentialProvider`: resolves credentials lazily (and possibly on every call, for
/// rotating tokens) rather than once at construction time.
pub type LinqCredentialProvider = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Result<LinqCredentials, crate::BoxError>> + Send>>
        + Send
        + Sync,
>;

/// Configuration for [`create_linq_adapter`] (`LinqAdapterConfig`).
#[derive(Default)]
pub struct LinqAdapterConfig {
    pub credentials: Option<LinqCredentialProvider>,
    pub webhook_verifier: Option<Arc<dyn LinqWebhookVerifier>>,
    pub base_url: Option<String>,
}

const DEFAULT_BASE_URL: &str = "https://api.linqapp.com/api/partner";

/// The Linq `ChatAdapter`. Handles inbound webhooks (signature-verified), parses provider
/// payloads into [`Message`], and calls the Linq REST API for outbound posts, edits, and read
/// receipts.
pub struct LinqAdapter {
    credentials: Option<LinqCredentialProvider>,
    verifier: Arc<dyn LinqWebhookVerifier>,
    client: LinqApiClient,
    chat: Mutex<Option<ChatInstance>>,
    /// `chatId -> isGroup`, learned from webhooks and `fetch_thread`, mirroring the real
    /// `@linqapp/chat-sdk-adapter`'s `chatKinds` cache (verified against its `adapter.js`):
    /// `isDM()` only trusts a chat it has already seen (Linq's inbound webhooks always carry
    /// `isGroup`, so this is warm before handlers run); an unseen thread reports "not a DM",
    /// matching `Chat::process_message`'s own `adapter.isDM?.(threadId) ?? false` fallback.
    chat_kinds: Mutex<std::collections::HashMap<String, bool>>,
}

/// `createLinqAdapter(config)`.
pub fn create_linq_adapter(config: LinqAdapterConfig) -> Arc<LinqAdapter> {
    let base_url = config
        .base_url
        .unwrap_or_else(|| DEFAULT_BASE_URL.to_string());
    let verifier = config
        .webhook_verifier
        .unwrap_or_else(|| match config.credentials.clone() {
            Some(credentials) => Arc::new(CredentialWebhookVerifier { credentials }),
            None => Arc::new(crate::verify::RejectUnconfiguredVerifier),
        });
    Arc::new(LinqAdapter {
        credentials: config.credentials,
        verifier,
        client: LinqApiClient::new(base_url),
        chat: Mutex::new(None),
        chat_kinds: Mutex::new(std::collections::HashMap::new()),
    })
}

struct CredentialWebhookVerifier {
    credentials: LinqCredentialProvider,
}
#[async_trait]
impl LinqWebhookVerifier for CredentialWebhookVerifier {
    async fn verify(&self, request: &ChannelRequest) -> Result<bool, crate::BoxError> {
        let credentials = (self.credentials)().await?;
        let Some(signing_secret) = credentials.signing_secret else {
            return Ok(false);
        };
        crate::verify::StandardWebhookVerifier { signing_secret }
            .verify(request)
            .await
    }
}

impl LinqAdapter {
    /// Linq creates a conversation with the first message; this does not issue an empty-chat API call.
    pub fn open_dm(&self, handle: &str) -> ChatResult<String> {
        let handle = handle.trim();
        if handle.is_empty() || handle.len() > 512 || handle.chars().any(char::is_control) {
            return Err(ChatAdapterError::Other(
                "Invalid Linq recipient handle.".into(),
            ));
        }
        Ok(format!("linq:pending:{handle}"))
    }
    async fn resolve_credentials(&self) -> ChatResult<LinqCredentials> {
        match &self.credentials {
            Some(provider) => provider().await.map_err(ChatAdapterError::Other),
            None => Err(ChatAdapterError::Other(
                "Linq adapter has no credential provider configured.".into(),
            )),
        }
    }
}

fn parse_linq_message(raw: &JsonValue) -> Message {
    let author_raw = raw.get("author").cloned().unwrap_or_default();
    let user_id = author_raw
        .get("userId")
        .and_then(JsonValue::as_str)
        .unwrap_or("unknown")
        .to_string();
    // `user_name`/`full_name` are required, non-optional strings on the real `chat` package's
    // `Author` (verified against `chat`'s `types.ts`); Linq's payload does not always carry a
    // display name, so fall back to the user id rather than an empty string.
    let user_name = author_raw
        .get("userName")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| user_id.clone());
    let full_name = author_raw
        .get("fullName")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| user_name.clone());
    let author = Author {
        user_id,
        user_name,
        full_name,
        email: author_raw
            .get("email")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        is_bot: adam_chat_adapter::message::IsBot::Known(
            author_raw
                .get("isBot")
                .and_then(JsonValue::as_bool)
                .unwrap_or(false),
        ),
        is_me: author_raw
            .get("isMe")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false),
        is_system: author_raw.get("isSystem").and_then(JsonValue::as_bool),
    };
    let text = raw
        .get("text")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string();
    let attachments = raw
        .get("attachments")
        .and_then(JsonValue::as_array)
        .map(|items| {
            items
                .iter()
                .map(|item| Attachment {
                    kind: match item.get("type").and_then(JsonValue::as_str) {
                        Some("image") => AttachmentType::Image,
                        Some("video") => AttachmentType::Video,
                        Some("audio") => AttachmentType::Audio,
                        _ => AttachmentType::File,
                    },
                    name: item
                        .get("name")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string),
                    mime_type: item
                        .get("mimeType")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string),
                    size: item.get("size").and_then(JsonValue::as_u64),
                    url: item
                        .get("url")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string),
                })
                .collect()
        })
        .unwrap_or_default();

    Message {
        id: raw
            .get("id")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string(),
        thread_id: raw
            .get("threadId")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string(),
        author,
        formatted: parse_markdown(text.clone()),
        text,
        attachments,
        // Linq's payload carries no definitive mention signal (iMessage/SMS has no `@mention`
        // concept), so leave this for `Chat::process_message`'s text heuristic to resolve.
        is_mention: None,
        raw: raw.clone(),
        ..Default::default()
    }
}

#[async_trait]
impl ChatAdapter for LinqAdapter {
    fn name(&self) -> &str {
        "linq"
    }

    fn user_name(&self) -> &str {
        // Real `LinqAdapter.userName` is a hardcoded class field, not a config option
        // (verified against `@linqapp/chat-sdk-adapter`'s `adapter.d.ts`/`adapter.js`).
        "linq"
    }

    fn streams_with_edits(&self) -> bool {
        false
    }

    async fn initialize(&self, chat: ChatInstance) -> ChatResult<()> {
        *self.chat.lock() = Some(chat);
        Ok(())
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
        let verified = self
            .verifier
            .verify(&request)
            .await
            .map_err(ChatAdapterError::Other)?;
        if !verified {
            return Ok(ChannelResponse::new(StatusCode::UNAUTHORIZED));
        }
        let body: JsonValue = request
            .json()
            .map_err(|error| ChatAdapterError::Other(Box::new(error)))?;
        if matches!(
            body["event_type"].as_str(),
            Some("reaction.added" | "reaction.removed")
        ) {
            let reaction = match crate::reactions::parse(&body) {
                Ok(value) => value,
                Err(_) => return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST)),
            };
            if let Some(reaction) = reaction {
                let chat = self.chat.lock().clone().ok_or_else(|| {
                    ChatAdapterError::Other("Linq adapter used before initialize().".into())
                })?;
                chat.process_reaction(reaction, &options)
                    .await
                    .map_err(ChatAdapterError::Other)?;
            }
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        let provider = body.get("event_type").is_some();
        if provider
            && (body["event_type"] != "message.received" || body["data"]["direction"] == "outbound")
        {
            return Ok(ChannelResponse::new(StatusCode::OK));
        }
        let raw = if provider { &body["data"] } else { &body };
        let parsed = if provider {
            crate::provider::parse(raw).unwrap_or_else(|| {
                Err(ChatAdapterError::Other(
                    "Linq event is missing chat identity.".into(),
                ))
            })
        } else {
            self.parse_message(raw)
        };
        let message = match parsed {
            Ok(message) => message,
            Err(_) => return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST)),
        };
        let thread_id = message.thread_id.clone();
        // Linq's inbound webhooks always carry the chat kind (verified against
        // `@linqapp/chat-sdk-adapter`'s `handleWebhook`, which seeds `chatKinds` from this same
        // field before dispatching), so learn it here rather than requiring a `fetchThread`
        // round-trip before `isDM()` can answer correctly.
        if let Some(is_group) = raw["chat"]
            .get("is_group")
            .or_else(|| raw.get("isGroup").or_else(|| raw.get("is_group")))
            .and_then(JsonValue::as_bool)
        {
            self.chat_kinds.lock().insert(thread_id.clone(), is_group);
        }
        let chat = self.chat.lock().clone().ok_or_else(|| {
            ChatAdapterError::Other("Linq adapter used before initialize().".into())
        })?;
        let adapter = chat.get_adapter(self.name());
        chat.process_message(adapter, &thread_id, message, &options)
            .await
            .map_err(ChatAdapterError::Other)?;
        Ok(ChannelResponse::new(StatusCode::OK))
    }

    fn is_dm(&self, thread_id: Option<&str>) -> bool {
        // `isDM(threadId) { return this.decodeThreadId(threadId).isGroup === false; }` (verified
        // against `adapter.js`): only a thread this adapter has actually seen `isGroup: false`
        // for is a DM; an unseen thread is not a DM, matching `Chat::process_message`'s own
        // `adapter.isDM?.(threadId) ?? false` fallback.
        thread_id.is_some_and(|id| {
            id.starts_with("linq:pending:")
                || id.ends_with(":dm")
                || self.chat_kinds.lock().get(id) == Some(&false)
        })
    }

    fn parse_message(&self, raw: &JsonValue) -> ChatResult<Message> {
        crate::provider::parse(raw).unwrap_or_else(|| Ok(parse_linq_message(raw)))
    }

    async fn fetch_message(
        &self,
        thread_id: &str,
        message_id: &str,
    ) -> ChatResult<Option<Message>> {
        let credentials = self.resolve_credentials().await?;
        let raw = self
            .client
            .fetch_message(&credentials, thread_id, message_id)
            .await
            .map_err(ChatAdapterError::Other)?;
        raw.map(|raw| {
            let mut message = self.parse_message(&raw)?;
            message.thread_id = thread_id.into();
            Ok(message)
        })
        .transpose()
    }

    async fn fetch_messages(
        &self,
        thread_id: &str,
        options: FetchMessagesOptions,
    ) -> ChatResult<FetchResult> {
        let credentials = self.resolve_credentials().await?;
        let raw = self
            .client
            .fetch_messages(&credentials, thread_id, &options)
            .await
            .map_err(ChatAdapterError::Other)?;
        let mut messages = raw["messages"]
            .as_array()
            .expect("client validates list")
            .iter()
            .map(|raw| {
                let mut message = self.parse_message(raw)?;
                message.thread_id = thread_id.into();
                Ok(message)
            })
            .collect::<ChatResult<Vec<_>>>()?;
        messages.sort_by_key(|message| message.metadata.date_sent);
        Ok(FetchResult {
            messages,
            next_cursor: raw["next_cursor"]
                .as_str()
                .filter(|cursor| !cursor.is_empty())
                .map(str::to_owned),
        })
    }

    async fn start_typing(&self, thread_id: &str, _status: Option<&str>) -> ChatResult<()> {
        if thread_id.ends_with(":group") || self.chat_kinds.lock().get(thread_id) == Some(&true) {
            return Ok(());
        }
        let credentials = self.resolve_credentials().await?;
        self.client
            .start_typing(&credentials, thread_id)
            .await
            .map_err(ChatAdapterError::Other)
    }

    async fn add_reaction(
        &self,
        thread_id: &str,
        message_id: &str,
        reaction: &str,
    ) -> ChatResult<()> {
        let credentials = self.resolve_credentials().await?;
        self.client
            .reaction(&credentials, thread_id, message_id, reaction, "add")
            .await
            .map_err(ChatAdapterError::Other)
    }

    async fn remove_reaction(
        &self,
        thread_id: &str,
        message_id: &str,
        reaction: &str,
    ) -> ChatResult<()> {
        let credentials = self.resolve_credentials().await?;
        self.client
            .reaction(&credentials, thread_id, message_id, reaction, "remove")
            .await
            .map_err(ChatAdapterError::Other)
    }

    async fn fetch_thread(&self, thread_id: &str) -> ChatResult<ThreadInfo> {
        let credentials = self.resolve_credentials().await?;
        let raw = self
            .client
            .fetch_thread(&credentials, thread_id)
            .await
            .map_err(ChatAdapterError::Other)?;
        if let Some(is_group) = raw
            .get("isGroup")
            .or_else(|| raw.get("is_group"))
            .and_then(JsonValue::as_bool)
        {
            self.chat_kinds
                .lock()
                .insert(thread_id.to_string(), is_group);
        }
        Ok(ThreadInfo {
            id: thread_id.to_string(),
            channel_id: raw
                .get("channelId")
                .and_then(JsonValue::as_str)
                .unwrap_or(thread_id)
                .to_string(),
            channel_visibility: Some(ChannelVisibility::Private),
            is_dm: self.is_dm(Some(thread_id)),
            metadata: Default::default(),
        })
    }

    async fn post_message(
        &self,
        thread_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        let credentials = self.resolve_credentials().await?;
        let body = serde_json::to_value(&message)
            .map_err(|error| ChatAdapterError::Other(Box::new(error)))?;
        let (id, raw) = self
            .client
            .post_message(&credentials, thread_id, &body)
            .await
            .map_err(ChatAdapterError::Other)?;
        Ok(RawMessage {
            id,
            thread_id: if thread_id.starts_with("linq:pending:") {
                format!(
                    "linq:{}",
                    raw["chat_id"]
                        .as_str()
                        .expect("client validates chat identity")
                )
            } else {
                thread_id.to_string()
            },
            raw,
        })
    }

    async fn edit_message(
        &self,
        thread_id: &str,
        message_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        let credentials = self.resolve_credentials().await?;
        let body = serde_json::to_value(&message)
            .map_err(|error| ChatAdapterError::Other(Box::new(error)))?;
        let (id, raw) = self
            .client
            .edit_message(&credentials, thread_id, message_id, &body)
            .await
            .map_err(ChatAdapterError::Other)?;
        Ok(RawMessage {
            id,
            thread_id: thread_id.to_string(),
            raw,
        })
    }

    async fn mark_read(&self, thread_id: &str, message_id: &str) -> ChatResult<()> {
        let credentials = self.resolve_credentials().await?;
        self.client
            .mark_read(&credentials, thread_id, message_id)
            .await
            .map_err(ChatAdapterError::Other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_linq_message_payload() {
        let raw = serde_json::json!({
            "id": "message-id",
            "threadId": "thread-id",
            "text": "Hello Linq",
            "author": { "userId": "user", "userName": "user", "isBot": false }
        });
        let message = parse_linq_message(&raw);
        assert_eq!(message.text, "Hello Linq");
        assert_eq!(message.author.user_id, "user");
        assert!(!message.author.is_bot.is_true());
    }

    #[tokio::test]
    async fn rejects_unverified_webhooks() {
        struct Reject;
        #[async_trait]
        impl LinqWebhookVerifier for Reject {
            async fn verify(&self, _request: &ChannelRequest) -> Result<bool, crate::BoxError> {
                Ok(false)
            }
        }
        let adapter = create_linq_adapter(LinqAdapterConfig {
            webhook_verifier: Some(Arc::new(Reject)),
            ..Default::default()
        });
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("https://example.com/eve/v1/linq").unwrap(),
        );
        let response = adapter
            .handle_webhook(request, WebhookOptions::default())
            .await
            .unwrap();
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn missing_verification_rejects_before_payload_parsing_or_dispatch() {
        let adapter = create_linq_adapter(Default::default());
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("http://localhost/linq").unwrap(),
        )
        .with_body(b"invalid json".to_vec());
        assert_eq!(
            adapter
                .handle_webhook(request, Default::default())
                .await
                .unwrap()
                .status,
            StatusCode::UNAUTHORIZED
        );
    }
}
