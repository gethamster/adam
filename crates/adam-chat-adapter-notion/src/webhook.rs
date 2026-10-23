use crate::{NotionAdapter, NotionError, NotionThreadId, types::chat_error};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::{ChatResult, WebhookOptions};
use hmac::{Hmac, Mac};
use http::{Method, StatusCode};
use serde_json::Value;
use sha2::Sha256;

impl NotionAdapter {
    pub(crate) async fn webhook(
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
        let signature = request
            .header("x-notion-signature")
            .and_then(|signature| signature.strip_prefix("sha256="))
            .unwrap_or_default();
        let mut mac = Hmac::<Sha256>::new_from_slice(self.config.verification_token.as_bytes())
            .map_err(|_| chat_error(NotionError::Configuration))?;
        mac.update(&request.body);
        let signature: Option<Vec<u8>> =
            if signature.len() == 64 && signature.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                (0..64)
                    .step_by(2)
                    .map(|index| u8::from_str_radix(&signature[index..index + 2], 16).ok())
                    .collect()
            } else {
                None
            };
        if signature.is_none_or(|signature| mac.verify_slice(&signature).is_err()) {
            return Ok(ChannelResponse::new(StatusCode::UNAUTHORIZED));
        }
        let payload: Value = match request.json() {
            Ok(payload) => payload,
            Err(_) => return Ok(ChannelResponse::new(StatusCode::BAD_REQUEST)),
        };
        let events = payload["events"]
            .as_array()
            .cloned()
            .unwrap_or_else(|| vec![payload]);
        let chat = self
            .chat
            .lock()
            .as_ref()
            .and_then(adam_chat_adapter::WeakChat::upgrade)
            .ok_or_else(|| chat_error(NotionError::NotInitialized))?;
        let (_, adapter) = chat
            .receiving_adapter(self)
            .ok_or_else(|| chat_error(NotionError::Configuration))?;
        for event in events {
            if event["type"] != "comment.created" {
                continue;
            }
            let id = event["entity"]["id"]
                .as_str()
                .ok_or_else(|| chat_error(NotionError::Response))?;
            let Some(comment) = self.retrieve_comment(id).await.map_err(chat_error)? else {
                continue;
            };
            if !self.is_posted(id) {
                self.current_user_id().await.map_err(chat_error)?;
            }
            let page = match comment["parent"]["type"].as_str() {
                Some("page_id") => crate::normalize_uuid(
                    comment["parent"]["page_id"]
                        .as_str()
                        .ok_or_else(|| chat_error(NotionError::Response))?,
                )
                .map_err(chat_error)?,
                Some("block_id") => self
                    .block_page_id(
                        comment["parent"]["block_id"]
                            .as_str()
                            .ok_or_else(|| chat_error(NotionError::Response))?,
                        true,
                    )
                    .await
                    .map_err(chat_error)?,
                _ => return Err(chat_error(NotionError::Response)),
            };
            let thread = NotionThreadId {
                page_id: page,
                discussion_id: comment["discussion_id"]
                    .as_str()
                    .map(crate::normalize_uuid)
                    .transpose()
                    .map_err(chat_error)?,
                block_id: None,
            };
            let message = self.comment_message(&comment, &thread)?;
            chat.process_message(
                adapter.clone(),
                &message.thread_id.clone(),
                message,
                &options,
            )
            .await
            .map_err(adam_chat_adapter::ChatAdapterError::Other)?;
        }
        Ok(ChannelResponse::new(StatusCode::OK))
    }
}
