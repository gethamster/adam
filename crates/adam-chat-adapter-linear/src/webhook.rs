use crate::{LinearAdapter, LinearError, LinearThreadId, types::chat_error};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_chat_adapter::{ChatResult, WebhookOptions};
use hmac::{Hmac, Mac};
use http::{Method, StatusCode};
use serde_json::{Value, json};
use sha2::Sha256;

impl LinearAdapter {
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
        let signature = request.header("linear-signature").unwrap_or_default();
        let mut mac = Hmac::<Sha256>::new_from_slice(self.config.webhook_secret.as_bytes())
            .map_err(|_| chat_error(LinearError::Configuration))?;
        mac.update(&request.body);
        let signature: Option<Vec<u8>> =
            if signature.len() == 64 && signature.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                (0..64)
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&signature[i..i + 2], 16).ok())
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
        let now = chrono::Utc::now().timestamp_millis();
        if payload["webhookTimestamp"]
            .as_i64()
            .is_none_or(|timestamp| now.abs_diff(timestamp) > 60_000)
        {
            return Ok(ChannelResponse::new(StatusCode::UNAUTHORIZED));
        }
        let chat = self
            .chat
            .lock()
            .as_ref()
            .and_then(adam_chat_adapter::WeakChat::upgrade)
            .ok_or_else(|| chat_error(LinearError::NotInitialized))?;
        let (_, adapter) = chat
            .receiving_adapter(self)
            .ok_or_else(|| chat_error(LinearError::Configuration))?;
        let data = &payload["data"];
        let raw = match (payload["type"].as_str(), payload["action"].as_str()) {
            (Some("Comment"), Some("create")) => {
                if data["issueId"].as_str().is_none_or(str::is_empty)
                    || data["user"]["id"].as_str().is_none_or(str::is_empty)
                {
                    return Ok(ChannelResponse::new(StatusCode::OK));
                }
                let id = data["id"]
                    .as_str()
                    .ok_or_else(|| chat_error(LinearError::Response))?;
                if !self.is_posted(id) {
                    self.current_user_id().await.map_err(chat_error)?;
                }
                let issue = data["issueId"]
                    .as_str()
                    .ok_or_else(|| chat_error(LinearError::Response))?;
                let root = data["parentId"]
                    .as_str()
                    .or_else(|| data["id"].as_str())
                    .ok_or_else(|| chat_error(LinearError::Response))?;
                let thread = LinearThreadId {
                    issue_id: issue.into(),
                    comment_id: Some(root.into()),
                    session_id: None,
                };
                json!({"threadId":thread.encode().map_err(chat_error)?,"comment":data})
            }
            (Some("AgentSessionEvent"), Some("created" | "prompted")) => {
                let session = &payload["agentSession"];
                let issue = session["issueId"]
                    .as_str()
                    .or_else(|| session["issue"]["id"].as_str())
                    .ok_or_else(|| chat_error(LinearError::Response))?;
                let id = session["id"]
                    .as_str()
                    .ok_or_else(|| chat_error(LinearError::Response))?;
                let thread = LinearThreadId {
                    issue_id: issue.into(),
                    comment_id: None,
                    session_id: Some(id.into()),
                };
                let comment = if payload["action"] == "created" {
                    let viewer = self.current_user_id().await.map_err(chat_error)?;
                    if session["appUserId"]
                        .as_str()
                        .or_else(|| session["appUser"]["id"].as_str())
                        != Some(viewer)
                    {
                        return Ok(ChannelResponse::new(StatusCode::OK));
                    }
                    let id = session["comment"]["id"]
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| {
                            format!(
                                "agent-session-{}",
                                thread.session_id.as_deref().unwrap_or_default()
                            )
                        });
                    json!({"id":id,"body":session["comment"]["body"].as_str().or_else(||payload["promptContext"].as_str()).unwrap_or_default(),"user":session["creator"],"createdAt":payload["createdAt"]})
                } else {
                    json!({"id":payload["agentActivity"].get("sourceCommentId").filter(|id|id.is_string()).unwrap_or(&payload["agentActivity"]["id"]),"body":payload["agentActivity"]["content"]["body"],"user":payload["agentActivity"]["user"],"createdAt":payload["agentActivity"]["createdAt"]})
                };
                json!({"threadId":thread.encode().map_err(chat_error)?,"comment":comment})
            }
            _ => return Ok(ChannelResponse::new(StatusCode::OK)),
        };
        let message = <Self as adam_chat_adapter::ChatAdapter>::parse_message(self, &raw)?;
        let thread = message.thread_id.clone();
        chat.process_message(adapter, &thread, message, &options)
            .await
            .map_err(adam_chat_adapter::ChatAdapterError::Other)?;
        Ok(ChannelResponse::new(StatusCode::OK))
    }
}
