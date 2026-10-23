use crate::{LinearAdapter, LinearError, LinearThreadId, types::entity_id};
use adam_chat_adapter::{AdapterPostableMessage, RawMessage};
use serde_json::{Value, json};

pub(crate) const COMMENT_FIELDS: &str = "id body issueId parentId createdAt updatedAt user { id } botActor { id name userDisplayName type }";

pub(crate) fn render(message: AdapterPostableMessage) -> Result<String, LinearError> {
    match message {
        AdapterPostableMessage::Markdown { markdown } => Ok(markdown),
        AdapterPostableMessage::Card(_) => Err(LinearError::Validation(
            "Linear comment cards are not supported",
        )),
    }
}

impl LinearAdapter {
    pub(crate) async fn hydrate_author(&self, mut comment: Value) -> Result<Value, LinearError> {
        if let Some(id) = comment["user"]["id"].as_str().filter(|_| {
            comment["user"]["name"].is_null() && comment["user"]["displayName"].is_null()
        }) {
            entity_id(id)?;
            let data = self
                .graphql(
                    "User",
                    "query User($id: String!) { user(id: $id) { id name displayName } }",
                    json!({"id":id}),
                )
                .await?;
            if !data["user"].is_object() {
                return Err(LinearError::Response);
            }
            comment["user"] = data["user"].clone();
        }
        Ok(comment)
    }

    pub(crate) async fn find_comment(&self, id: &str) -> Result<Option<Value>, LinearError> {
        entity_id(id)?;
        match self
            .graphql(
                "Comment",
                &format!(
                    "query Comment($id: String!) {{ comment(id: $id) {{ {COMMENT_FIELDS} }} }}"
                ),
                json!({"id":id}),
            )
            .await
        {
            Ok(data) => Ok(data
                .get("comment")
                .filter(|comment| comment.is_object())
                .cloned()),
            Err(LinearError::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn post(
        &self,
        id: &str,
        message: AdapterPostableMessage,
    ) -> Result<RawMessage, LinearError> {
        let thread = LinearThreadId::parse(id)?;
        let body = render(message)?;
        let (data, key, entity) = if let Some(session) = &thread.session_id {
            (self.graphql("AgentActivityCreate", "mutation AgentActivityCreate($input: AgentActivityCreateInput!) { agentActivityCreate(input: $input) { success agentActivity { id } } }", json!({"input":{"agentSessionId":session,"content":{"type":"response","body":body}}})).await?, "agentActivityCreate", "agentActivity")
        } else {
            (self.graphql("CommentCreate", &format!("mutation CommentCreate($input: CommentCreateInput!) {{ commentCreate(input: $input) {{ success comment {{ {COMMENT_FIELDS} }} }} }}"), json!({"input":{"issueId":thread.issue_id,"parentId":thread.comment_id,"body":body}})).await?, "commentCreate", "comment")
        };
        let raw = data[key][entity].clone();
        let message_id = raw["id"].as_str().ok_or(LinearError::Response)?;
        entity_id(message_id)?;
        if thread.session_id.is_none() {
            self.remember_post(&raw);
        }
        Ok(RawMessage {
            id: message_id.into(),
            thread_id: thread.encode()?,
            raw,
        })
    }

    // Only public guarded mutation and this adapter's own-anchor streamer call this helper.
    pub(crate) async fn update_comment(
        &self,
        thread: &str,
        id: &str,
        message: AdapterPostableMessage,
    ) -> Result<RawMessage, LinearError> {
        let thread = LinearThreadId::parse(thread)?;
        if thread.session_id.is_some() {
            return Err(LinearError::AppendOnly);
        }
        entity_id(id)?;
        let data = self.graphql("CommentUpdate", &format!("mutation CommentUpdate($id: String!, $input: CommentUpdateInput!) {{ commentUpdate(id: $id, input: $input) {{ success comment {{ {COMMENT_FIELDS} }} }} }}"), json!({"id":id,"input":{"body":render(message)?}})).await?;
        let raw = data["commentUpdate"]["comment"].clone();
        let message_id = raw["id"].as_str().ok_or(LinearError::Response)?;
        Ok(RawMessage {
            id: message_id.into(),
            thread_id: thread.encode()?,
            raw,
        })
    }

    pub(crate) async fn delete_comment(&self, id: &str) -> Result<(), LinearError> {
        entity_id(id)?;
        let data = self
            .graphql(
                "CommentDelete",
                "mutation CommentDelete($id: String!) { commentDelete(id: $id) { success } }",
                json!({"id":id}),
            )
            .await?;
        if data["commentDelete"]["success"].as_bool() != Some(true) {
            return Err(LinearError::Response);
        }
        Ok(())
    }

    pub(crate) async fn react(&self, id: &str, reaction: &str) -> Result<(), LinearError> {
        entity_id(id)?;
        if reaction.is_empty() || reaction.len() > 128 {
            return Err(LinearError::Validation("Linear reaction is invalid"));
        }
        let data = self.graphql("ReactionCreate", "mutation ReactionCreate($input: ReactionCreateInput!) { reactionCreate(input: $input) { success } }", json!({"input":{"commentId":id,"emoji":reaction}})).await?;
        if data["reactionCreate"]["success"].as_bool() != Some(true) {
            return Err(LinearError::Response);
        }
        Ok(())
    }
}
