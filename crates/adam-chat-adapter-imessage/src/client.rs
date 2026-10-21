//! Photon native Spectrum Cloud + protobuf/gRPC client; no JavaScript runtime.
use crate::{BoxError, spectrum_transport::SpectrumTransport, spectrum_wire as wire};
use serde_json::{Value as JsonValue, json};
use std::sync::Arc;
#[derive(Clone, PartialEq)]
pub struct IMessageCredentials {
    pub project_id: String,
    pub project_secret: String,
}
impl std::fmt::Debug for IMessageCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IMessageCredentials")
            .field("project_id", &self.project_id)
            .field("project_secret", &"[redacted]")
            .finish()
    }
}
#[derive(Clone)]
pub struct IMessageApiClient {
    transport: Arc<SpectrumTransport>,
}
pub(crate) fn address(thread: &str) -> Result<(&str, Option<&str>), BoxError> {
    let value = thread
        .strip_prefix("imessage:")
        .ok_or("Invalid Photon thread ID.")?;
    let (chat, phone) = value
        .split_once('~')
        .map_or((value, None), |(chat, phone)| (chat, Some(phone)));
    if chat.is_empty()
        || chat.len() > 1024
        || chat.chars().any(char::is_control)
        || phone.is_some_and(|p| {
            p.is_empty() || p.len() > 256 || p.contains('~') || p.chars().any(char::is_control)
        })
    {
        return Err("Invalid Photon thread ID.".into());
    }
    Ok((chat, phone))
}
fn valid_message_id(id: &str) -> Result<(), BoxError> {
    if id.is_empty() || id.len() > 512 || id.chars().any(char::is_control) {
        return Err("Invalid Photon message ID.".into());
    }
    Ok(())
}
fn normalized(message: wire::Message, chat: &str) -> Result<JsonValue, BoxError> {
    valid_message_id(&message.guid)?;
    if message.send_error_code != 0 {
        return Err("Photon reported a failed message send.".into());
    }
    if !message.chat_guids.iter().any(|id| id == chat) {
        return Err("Photon returned a message outside the requested conversation.".into());
    }
    let timestamp = message
        .date_created
        .and_then(|date| {
            chrono::DateTime::from_timestamp(date.seconds, date.nanos.try_into().ok()?)
        })
        .map(|date| date.to_rfc3339());
    let mut content = json!({"type":"text","text":message.content.and_then(|content|content.text).unwrap_or_default()});
    if let Some(target) = message.reply_target_guid {
        content = json!({"type":"reply","content":content,"target":{"id":target}});
    }
    Ok(
        json!({"id":message.guid,"direction":if message.is_from_me{"outbound"}else{"inbound"},"sender":{"id":message.sender.map(|sender|sender.address).unwrap_or_else(||"unknown".into())},"timestamp":timestamp,"space":{"id":chat},"content":content}),
    )
}
impl IMessageApiClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            transport: Arc::new(SpectrumTransport::new(base_url.into(), None)),
        }
    }
    /// Overrides the resolved RPC destination for a trusted self-hosted deployment or protocol test.
    /// The configured endpoint receives the selected bearer token.
    pub fn with_grpc_endpoint(
        base_url: impl Into<String>,
        grpc_endpoint: impl Into<String>,
    ) -> Self {
        Self {
            transport: Arc::new(SpectrumTransport::new(
                base_url.into(),
                Some(grpc_endpoint.into()),
            )),
        }
    }
    pub async fn post_message(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        let (chat, phone) = address(thread_id)?;
        let (text, formatting) = crate::format::render(body)?;
        let response: wire::MessageResponse = self
            .transport
            .unary(
                credentials,
                phone,
                "/photon.imessage.v1.MessageService/SendTextMessage",
                wire::SendText {
                    chat_guid: chat.into(),
                    text,
                    formatting,
                    client_message_id: Some(uuid::Uuid::new_v4().to_string()),
                },
            )
            .await?;
        let raw = normalized(
            response
                .message
                .ok_or("Photon did not return a sent message.")?,
            chat,
        )?;
        Ok((raw["id"].as_str().expect("normalized id").into(), raw))
    }
    pub async fn fetch_message(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        message_id: &str,
    ) -> Result<Option<JsonValue>, BoxError> {
        let (chat, phone) = address(thread_id)?;
        valid_message_id(message_id)?;
        let response: Result<wire::MessageResponse, BoxError> = self
            .transport
            .unary(
                credentials,
                phone,
                "/photon.imessage.v1.MessageService/GetMessage",
                wire::GetMessage {
                    message_guid: message_id.into(),
                },
            )
            .await;
        let response = match response {
            Err(error)
                if error
                    .downcast_ref::<tonic::Status>()
                    .is_some_and(|status| status.code() == tonic::Code::NotFound) =>
            {
                return Ok(None);
            }
            other => other?,
        };
        let raw = normalized(
            response
                .message
                .ok_or("Photon message response is missing its message.")?,
            chat,
        )?;
        if raw["id"] != message_id {
            return Err("Photon returned a different message ID.".into());
        }
        Ok(Some(raw))
    }
    pub async fn edit_message(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        message_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        let (chat, phone) = address(thread_id)?;
        self.fetch_message(credentials, thread_id, message_id)
            .await?
            .ok_or("Photon message was not found.")?;
        let (new_text, _) = crate::format::render(body)?;
        let response: wire::MessageResponse = self
            .transport
            .unary(
                credentials,
                phone,
                "/photon.imessage.v1.MessageService/EditMessage",
                wire::Edit {
                    target: Some(wire::Target {
                        chat_guid: chat.into(),
                        message_guid: message_id.into(),
                    }),
                    new_text,
                    client_message_id: Some(uuid::Uuid::new_v4().to_string()),
                },
            )
            .await?;
        let raw = normalized(
            response
                .message
                .ok_or("Photon edit response is missing its message.")?,
            chat,
        )?;
        if raw["id"] != message_id {
            return Err("Photon edit changed message identity.".into());
        }
        Ok((message_id.into(), raw))
    }
    pub async fn mark_read(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        _message_id: &str,
    ) -> Result<(), BoxError> {
        let (chat, phone) = address(thread_id)?;
        let _: wire::Empty = self
            .transport
            .unary(
                credentials,
                phone,
                "/photon.imessage.v1.ChatService/MarkChatRead",
                wire::ChatTarget {
                    chat_guid: chat.into(),
                },
            )
            .await?;
        Ok(())
    }
    pub async fn fetch_thread(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
    ) -> Result<JsonValue, BoxError> {
        let (chat, phone) = address(thread_id)?;
        let response: wire::ChatResponse = self
            .transport
            .unary(
                credentials,
                phone,
                "/photon.imessage.v1.ChatService/GetChat",
                wire::ChatTarget {
                    chat_guid: chat.into(),
                },
            )
            .await?;
        let found = response
            .chat
            .ok_or("Photon chat response is missing its chat.")?;
        if found.guid != chat {
            return Err("Photon chat response changed conversation identity.".into());
        }
        Ok(
            json!({"id":found.guid,"channelId":thread_id,"displayName":found.display_name,"isGroup":found.is_group}),
        )
    }
    pub async fn start_typing(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        is_typing: bool,
    ) -> Result<(), BoxError> {
        let (chat, phone) = address(thread_id)?;
        let _: wire::Empty = self
            .transport
            .unary(
                credentials,
                phone,
                "/photon.imessage.v1.ChatService/SetTyping",
                wire::SetTyping {
                    chat_guid: chat.into(),
                    is_typing,
                },
            )
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod cloud_contract_tests {
    use super::*;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    #[tokio::test]
    async fn exchanges_project_credentials_using_spectrum_cloud_basic_auth() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/projects/project-1/imessage/tokens"))
            .and(header("authorization", "Basic cHJvamVjdC0xOnNlY3JldA=="))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"succeed":false,"data":null})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let client = IMessageApiClient::new(server.uri());
        assert!(
            client
                .post_message(
                    &IMessageCredentials {
                        project_id: "project-1".into(),
                        project_secret: "secret".into()
                    },
                    "imessage:iMessage;-;+15550000001",
                    &serde_json::json!({"markdown":"hello"})
                )
                .await
                .is_err()
        );
    }
}
