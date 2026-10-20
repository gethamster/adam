//! [`IMessageAdapter`]: the `ChatAdapter` implementation `create_imessage_adapter` returns
//! (`createiMessageAdapter` from `@photon-ai/chat-adapter-imessage`, as consumed by
//! `public/channels/photon/photonIMessageChannel.ts`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value as JsonValue;

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::adapter::{
    ChatAdapter, ChatAdapterError, ChatResult, RawMessage, WebhookOptions,
};
use adam_chat_adapter::chat::ChatInstance;
use adam_chat_adapter::message::{Attachment, AttachmentType, Author, Message, parse_markdown};
use adam_chat_adapter::postable::AdapterPostableMessage;
use adam_chat_adapter::thread::{ChannelVisibility, ThreadInfo};
use http::{Method, StatusCode};
use parking_lot::Mutex;

use crate::client::{IMessageApiClient, IMessageCredentials};
use crate::verify::IMessageWebhookVerifier;

/// `iMessageCredentialProvider`: always a lazy async resolver in eve (Photon project credentials
/// are typically brokered, e.g. `connectPhotonCredentials(...)`).
pub type IMessageCredentialProvider = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Result<IMessageCredentials, crate::BoxError>> + Send>>
        + Send
        + Sync,
>;

/// Configuration for [`create_imessage_adapter`] (`iMessageAdapterConfig`).
pub struct IMessageAdapterConfig {
    pub credentials: IMessageCredentialProvider,
    pub webhook_verifier: Option<Arc<dyn IMessageWebhookVerifier>>,
    pub base_url: Option<String>,
    pub user_name: Option<String>,
}

const DEFAULT_BASE_URL: &str = "https://spectrum.photon.codes";

/// The Photon iMessage `ChatAdapter`.
pub struct IMessageAdapter {
    user_name: String,
    credentials: IMessageCredentialProvider,
    verifier: Arc<dyn IMessageWebhookVerifier>,
    client: IMessageApiClient,
    chat: Mutex<Option<ChatInstance>>,
}

/// `createiMessageAdapter(config)`.
pub fn create_imessage_adapter(config: IMessageAdapterConfig) -> Arc<IMessageAdapter> {
    let base_url = config
        .base_url
        .unwrap_or_else(|| DEFAULT_BASE_URL.to_string());
    Arc::new(IMessageAdapter {
        user_name: config.user_name.unwrap_or_else(|| "eve".to_string()),
        credentials: config.credentials,
        verifier: config
            .webhook_verifier
            .unwrap_or_else(|| Arc::new(crate::verify::RejectUnconfiguredVerifier)),
        client: IMessageApiClient::new(base_url),
        chat: Mutex::new(None),
    })
}

/// `THREAD_PREFIX = "imessage:"` (verified against `@photon-ai/chat-adapter-imessage`'s
/// `index.js`).
const THREAD_PREFIX: &str = "imessage:";
/// `LINE_SEP = "~"`: separates the chat GUID from the sending line, when present.
const LINE_SEP: &str = "~";

/// `decodeThreadId(threadId).chatGuid`: strips the `imessage:` prefix and, if present, the
/// `~`-separated sending-line suffix, leaving the raw iMessage chat GUID.
fn decode_imessage_chat_guid(thread_id: &str) -> &str {
    let rest = thread_id.strip_prefix(THREAD_PREFIX).unwrap_or(thread_id);
    match rest.find(LINE_SEP) {
        Some(index) => &rest[..index],
        None => rest,
    }
}

fn parse_imessage_message(raw: &JsonValue) -> Message {
    let author_raw = raw.get("author").cloned().unwrap_or_default();
    let user_id = author_raw
        .get("userId")
        .and_then(JsonValue::as_str)
        .unwrap_or("unknown")
        .to_string();
    // `user_name`/`full_name` are required, non-optional strings on the real `chat` package's
    // `Author` (verified against `chat`'s `types.ts`); fall back to the user id when Photon's
    // payload has no display name.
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
        // Photon's payload carries no definitive mention signal (iMessage has no `@mention`
        // concept), so leave this for `Chat::process_message`'s text heuristic to resolve.
        is_mention: None,
        raw: raw.clone(),
        ..Default::default()
    }
}

#[async_trait]
impl ChatAdapter for IMessageAdapter {
    fn name(&self) -> &str {
        "imessage"
    }

    fn user_name(&self) -> &str {
        &self.user_name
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
        let message = if body.get("event").is_some() {
            if body["event"] != "messages"
                || request
                    .header("x-spectrum-event")
                    .is_some_and(|event| event != "messages")
            {
                return Ok(ChannelResponse::new(StatusCode::NO_CONTENT));
            }
            let raw = &body["message"];
            if raw["direction"] == "outbound"
                || matches!(
                    raw["content"]["type"].as_str(),
                    Some(
                        "reaction"
                            | "addMember"
                            | "removeMember"
                            | "leaveSpace"
                            | "rename"
                            | "avatar"
                            | "typing"
                    )
                )
            {
                return Ok(ChannelResponse::new(StatusCode::OK));
            }
            match crate::provider::parse(raw, &body["space"]) {
                Ok(message) => message,
                Err(_) => return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST)),
            }
        } else {
            self.parse_message(&body)?
        };
        let thread_id = message.thread_id.clone();
        let chat = self.chat.lock().clone().ok_or_else(|| {
            ChatAdapterError::Other("iMessage adapter used before initialize().".into())
        })?;
        let adapter = chat.get_adapter(self.name());
        chat.process_message(adapter, &thread_id, message, &options)
            .await
            .map_err(ChatAdapterError::Other)?;
        Ok(ChannelResponse::new(StatusCode::OK))
    }

    fn is_dm(&self, thread_id: Option<&str>) -> bool {
        // `isDM(threadId) { return isDMChatGuid(decodeThreadId(threadId).chatGuid); }` where
        // `isDMChatGuid(chatGuid) { return chatGuid.includes(";-;"); }` (verified against
        // `@photon-ai/chat-adapter-imessage`'s `index.js`): decode the `imessage:`-prefixed,
        // optionally `~`-suffixed thread id back to its raw chat GUID and check the DM
        // separator iMessage embeds in every one-on-one chat GUID.
        thread_id.is_some_and(|id| decode_imessage_chat_guid(id).contains(";-;"))
    }

    fn parse_message(&self, raw: &JsonValue) -> ChatResult<Message> {
        if raw["content"].is_object() && raw["space"].is_object() {
            return crate::provider::parse(raw, &raw["space"]);
        }
        Ok(parse_imessage_message(raw))
    }
    async fn fetch_message(
        &self,
        thread_id: &str,
        message_id: &str,
    ) -> ChatResult<Option<Message>> {
        let credentials = (self.credentials)()
            .await
            .map_err(ChatAdapterError::Other)?;
        self.client
            .fetch_message(&credentials, thread_id, message_id)
            .await
            .map_err(ChatAdapterError::Other)?
            .map(|raw| {
                let mut message = self.parse_message(&raw)?;
                message.thread_id = thread_id.into();
                Ok(message)
            })
            .transpose()
    }
    fn streams_with_edits(&self) -> bool {
        false
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "Transient provider typing cleanup runs outside durable workflow bodies."
    )]
    async fn start_typing(&self, thread_id: &str, _status: Option<&str>) -> ChatResult<()> {
        let credentials = (self.credentials)()
            .await
            .map_err(ChatAdapterError::Other)?;
        self.client
            .start_typing(&credentials, thread_id, true)
            .await
            .map_err(ChatAdapterError::Other)?;
        let client = self.client.clone();
        let thread_id = thread_id.to_owned();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            if let Err(error) = client.start_typing(&credentials, &thread_id, false).await {
                tracing::warn!(error=%error,"Photon typing indicator cleanup failed");
            }
        });
        Ok(())
    }

    async fn fetch_thread(&self, thread_id: &str) -> ChatResult<ThreadInfo> {
        let credentials = (self.credentials)()
            .await
            .map_err(ChatAdapterError::Other)?;
        let raw = self
            .client
            .fetch_thread(&credentials, thread_id)
            .await
            .map_err(ChatAdapterError::Other)?;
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
        let credentials = (self.credentials)()
            .await
            .map_err(ChatAdapterError::Other)?;
        let body = serde_json::to_value(&message)
            .map_err(|error| ChatAdapterError::Other(Box::new(error)))?;
        let (id, raw) = self
            .client
            .post_message(&credentials, thread_id, &body)
            .await
            .map_err(ChatAdapterError::Other)?;
        Ok(RawMessage {
            id,
            thread_id: thread_id.to_string(),
            raw,
        })
    }

    async fn edit_message(
        &self,
        thread_id: &str,
        message_id: &str,
        message: AdapterPostableMessage,
    ) -> ChatResult<RawMessage> {
        let credentials = (self.credentials)()
            .await
            .map_err(ChatAdapterError::Other)?;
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
        let credentials = (self.credentials)()
            .await
            .map_err(ChatAdapterError::Other)?;
        self.client
            .mark_read(&credentials, thread_id, message_id)
            .await
            .map_err(ChatAdapterError::Other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider() -> IMessageCredentialProvider {
        Arc::new(|| {
            Box::pin(async {
                Ok(IMessageCredentials {
                    project_id: "project-id".into(),
                    project_secret: "project-secret".into(),
                })
            })
        })
    }

    #[test]
    fn parses_an_imessage_payload() {
        let raw = serde_json::json!({
            "id": "message-id",
            "threadId": "thread-id",
            "text": "Hello Photon",
            "author": { "userId": "user", "userName": "user", "isBot": false }
        });
        let message = parse_imessage_message(&raw);
        assert_eq!(message.text, "Hello Photon");
        assert_eq!(message.author.user_id, "user");
    }

    #[tokio::test]
    async fn rejects_unverified_webhooks() {
        struct Reject;
        #[async_trait]
        impl IMessageWebhookVerifier for Reject {
            async fn verify(&self, _request: &ChannelRequest) -> Result<bool, crate::BoxError> {
                Ok(false)
            }
        }
        let adapter = create_imessage_adapter(IMessageAdapterConfig {
            credentials: provider(),
            webhook_verifier: Some(Arc::new(Reject)),
            base_url: None,
            user_name: None,
        });
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("https://example.com/eve/v1/photon").unwrap(),
        );
        let response = adapter
            .handle_webhook(request, WebhookOptions::default())
            .await
            .unwrap();
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn missing_verification_rejects_before_payload_parsing_or_dispatch() {
        let adapter = create_imessage_adapter(IMessageAdapterConfig {
            credentials: Arc::new(|| {
                Box::pin(async { panic!("no outbound credential lookup permitted") })
            }),
            webhook_verifier: None,
            base_url: None,
            user_name: None,
        });
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("http://localhost/photon").unwrap(),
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
