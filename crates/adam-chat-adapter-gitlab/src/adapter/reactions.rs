//! GitLab Emoji Hook normalization from vercel/chat#1006, with current parent visibility checks.
use super::*;
impl GitLabAdapter {
    pub(super) async fn handle_emoji(
        &self,
        payload: &Value,
        options: &WebhookOptions,
    ) -> ChatResult<()> {
        let attrs = &payload["object_attributes"];
        let note = &payload["note"];
        if payload["object_kind"] != "emoji"
            || attrs["awardable_type"] != "Note"
            || !note.is_object()
            || !matches!(payload["event_type"].as_str(), Some("award" | "revoke"))
            || note["internal"] == true
            || note["confidential"] == true
            || payload["issue"]["confidential"] == true
        {
            return Ok(());
        }
        let Some(emoji) = attrs["name"].as_str().filter(|value| {
            !value.is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
        }) else {
            return Ok(());
        };
        if !self.ensure_identity(false).await {
            return Ok(());
        }
        let Some(_) = payload["user"]["id"].as_u64().filter(|id| *id > 0) else {
            return Ok(());
        };
        if self.is_self(&payload["user"]) {
            return Ok(());
        }
        let (kind, parent) = match note["noteable_type"].as_str() {
            Some("MergeRequest") => ("merge_request", &payload["merge_request"]),
            Some("Issue") => ("issue", &payload["issue"]),
            _ => return Ok(()),
        };
        let project = payload["project_id"]
            .as_u64()
            .or_else(|| payload["project"]["id"].as_u64());
        if payload["project"]["id"]
            .as_u64()
            .is_some_and(|id| Some(id) != project)
        {
            return Ok(());
        }
        let message=match self.parse_message(&json!({"projectId":project,"noteableType":kind,"noteableIid":parent["iid"],"discussionId":note["discussion_id"],"note":{"id":note["id"],"body":"","author":payload["user"]}})){Ok(message)=>message,Err(_)=>return Ok(())};
        match self.fetch_subject(&message.thread_id).await {
            Ok(_) => {}
            Err(GitLabError::Api(403 | 404)) => return Ok(()),
            Err(error) => return Err(chat_error(error)),
        }
        let canonical = match emoji {
            "thumbsup" => "thumbs_up",
            "thumbsdown" => "thumbs_down",
            "face_palm" => "facepalm",
            "hugging" => "hug",
            "first_place" => "medal",
            "pencil" => "memo",
            "e-mail" => "email",
            "cloud_rain" => "rain",
            name => name,
        };
        let chat = self
            .chat
            .lock()
            .clone()
            .ok_or_else(|| chat_error(GitLabError::NotInitialized))?;
        chat.process_reaction(
            adam_chat_adapter::ReactionInput {
                adapter_name: "gitlab".into(),
                added: payload["event_type"] == "award",
                emoji: canonical.into(),
                raw_emoji: emoji.into(),
                message_id: message.id,
                thread_id: message.thread_id,
                user: message.author,
                raw: payload.clone(),
                message: None,
            },
            options,
        )
        .await
        .map_err(ChatAdapterError::Other)
    }
}
