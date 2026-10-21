//! Channel root receipts preserve a typed, credential-bound reply target (Chat #1012).

use super::*;

/// Result of posting a fresh channel root. `thread.post(...)` replies to that root; calling
/// `thread.post_channel_message(...)` starts another root. The handle retains this sender's
/// service, tenant and credential binding without changing the original session's anchor.
#[derive(Clone)]
pub struct TeamsPostedThreadMessage {
    pub activity: TeamsPostedActivity,
    pub thread: TeamsThread,
}

impl TeamsPostedThreadMessage {
    /// Edits this receipt's activity using its original installation-bound thread.
    pub async fn edit(
        &self,
        message: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedActivity, BoxError> {
        if self.activity.id.is_empty() {
            return Err("teamsChannel: cannot edit a receipt without an activity id.".into());
        }
        self.thread.update(&self.activity.id, message).await
    }
}

pub(super) fn is_channel(state: &TeamsChannelState) -> bool {
    match state.conversation_type.as_deref() {
        Some(kind) => kind == "channel",
        None => state.conversation_id.as_deref().is_some_and(|id| {
            normalize_teams_continuation_address(id, None)
                .conversation_id
                .ends_with("@thread.tacv2")
        }),
    }
}

impl TeamsHandle {
    /// Posts a fresh root to the bound conversation and returns a replyable thread handle.
    /// Explicit group/personal conversation types override legacy channel-id suffixes.
    pub async fn post_channel_message(
        &self,
        message: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedThreadMessage, BoxError> {
        let (conversation_id, service_url) = self.require_address()?;
        let conversation_id =
            normalize_teams_continuation_address(&conversation_id, None).conversation_id;
        if conversation_id.is_empty() {
            return Err("teamsChannel: missing base conversation id for channel post.".into());
        }
        let message = message.into();
        if matches!(&message, TeamsPostInput::Typing) {
            return Err("teamsChannel: a typing indicator cannot create a replyable root.".into());
        }
        let current = read_teams_state(&self.state);
        let root = TeamsChannelState {
            conversation_id: Some(conversation_id.clone()),
            reply_to_activity_id: None,
            ..current
        };
        let body = build_outbound_activity(&root, message);
        let activity =
            send_teams_activity(&service_url, &conversation_id, &body, &self.api_options()).await?;
        let reply_to_activity_id =
            (is_channel(&root) && !activity.id.is_empty()).then(|| activity.id.clone());
        let state = new_state_handle(TeamsChannelState {
            reply_to_activity_id: reply_to_activity_id.clone(),
            ..root
        });
        let thread = TeamsThread {
            handle: TeamsHandle {
                conversation_id,
                reply_to_activity_id,
                state,
                // This is a receipt's independent reply target, not a rebind or alias of
                // the durable session from which the author created a separate root.
                session: None,
                ..self.clone()
            },
        };
        Ok(TeamsPostedThreadMessage { activity, thread })
    }
}

impl TeamsThread {
    /// Stable native continuation address for this receipt's current target.
    pub fn continuation_token(&self) -> String {
        let current = read_teams_state(&self.handle.state);
        teams_continuation_token(
            current.conversation_id.as_deref().unwrap_or_default(),
            current.reply_to_activity_id.as_deref(),
            current.tenant_id.as_deref(),
        )
    }

    /// Starts another channel root while retaining this thread's installation binding.
    pub async fn post_channel_message(
        &self,
        message: impl Into<TeamsPostInput>,
    ) -> Result<TeamsPostedThreadMessage, BoxError> {
        self.handle.post_channel_message(message).await
    }
}
