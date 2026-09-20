//! Preserving the message of a cancelled turn (`execution/cancelled-turn-message.ts`).
//!
//! A turn cancelled before its first model call still consumed the user's message: without this
//! the message would vanish from history and the next turn would answer nothing.

use adam_harness::attachment_staging::stage_attachments_to_sandbox;
use adam_harness::messages::{
    create_framework_user_message, create_user_message, framework_message_kind_for_step_input,
    normalize_user_content,
};
use adam_harness::types::{HarnessSession, StepInput};
use adam_protocol::UserMessageKind;

use crate::error::SessionResult;

/// Appends the cancelled turn's delivered message to the session history.
pub async fn preserve_cancelled_turn_message(
    session: &HarnessSession,
    input: Option<&StepInput>,
) -> SessionResult<HarnessSession> {
    let Some(message) = normalize_user_content(input.and_then(|input| input.message.as_ref()))
    else {
        return Ok(session.clone());
    };
    let content = stage_attachments_to_sandbox(message).await?;
    let message = match framework_message_kind_for_step_input(input) {
        Some(kind) => create_framework_user_message(kind, content),
        None => create_user_message(UserMessageKind::User, content, None),
    };
    let mut history = session.history.clone();
    history.push(message);
    Ok(session.with_history(history))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::UserContent;

    #[tokio::test]
    async fn appends_the_delivered_message() {
        let session = HarnessSession::default();
        let input = StepInput {
            message: Some(UserContent::text("hi")),
            ..Default::default()
        };
        let next = preserve_cancelled_turn_message(&session, Some(&input))
            .await
            .unwrap();
        assert_eq!(next.history.len(), 1);
    }

    #[tokio::test]
    async fn a_step_without_a_message_keeps_the_session_unchanged() {
        let session = HarnessSession::default();
        assert_eq!(
            preserve_cancelled_turn_message(&session, None)
                .await
                .unwrap(),
            session
        );
        let empty = StepInput {
            message: Some(UserContent::text("   ")),
            ..Default::default()
        };
        assert_eq!(
            preserve_cancelled_turn_message(&session, Some(&empty))
                .await
                .unwrap(),
            session
        );
    }

    #[tokio::test]
    async fn a_framework_message_keeps_its_kind() {
        let input = StepInput {
            message: Some(UserContent::text("task output")),
            framework_message_kind: Some(UserMessageKind::ExecutionBackgroundTask),
            ..Default::default()
        };
        let next = preserve_cancelled_turn_message(&HarnessSession::default(), Some(&input))
            .await
            .unwrap();
        match &next.history[0] {
            adam_protocol::ModelMessage::User { kind, .. } => {
                assert_eq!(*kind, Some(UserMessageKind::ExecutionBackgroundTask))
            }
            other => panic!("{other:?}"),
        }
    }
}
