//! Preserving the message of a cancelled turn (`execution/cancelled-turn-message.ts`).
//!
//! A turn cancelled before its first model call still consumed the user's message: without this
//! the message would vanish from history and the next turn would answer nothing.
//!
//! Both eve cases are ported below: "preserves the framework kind on a cancelled task delivery"
//! and "brands a cancelled real user message as user".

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
        let mut history = session.history.clone();
        history.extend(adam_harness::messages::create_imported_history_messages(
            input.and_then(|i| i.history.as_deref()).unwrap_or_default(),
        ));
        return Ok(session.with_history(history));
    };
    let content = stage_attachments_to_sandbox(message).await?;
    let message = match framework_message_kind_for_step_input(input) {
        Some(kind) => create_framework_user_message(kind, content),
        None => create_user_message(UserMessageKind::User, content, None),
    };
    let mut history = session.history.clone();
    history.extend(adam_harness::messages::create_imported_history_messages(
        input.and_then(|i| i.history.as_deref()).unwrap_or_default(),
    ));
    history.push(message);
    Ok(session.with_history(history))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::UserContent;

    #[tokio::test]
    async fn preserves_imported_roles_before_a_cancelled_message_or_history_only_turn() {
        for message in [None, Some(UserContent::text("current"))] {
            let input = StepInput {
                history: Some(vec![adam_protocol::SessionHistoryMessage {
                    id: Some("app-id".into()),
                    role: adam_protocol::SessionHistoryRole::Assistant,
                    text: "prior reply".into(),
                }]),
                message: message.clone(),
                ..Default::default()
            };
            let next = preserve_cancelled_turn_message(&HarnessSession::default(), Some(&input))
                .await
                .unwrap();
            assert_eq!(
                next.history[0],
                adam_protocol::ModelMessage::assistant_text("prior reply")
            );
            assert_eq!(next.history.len(), if message.is_some() { 2 } else { 1 });
        }
    }

    /// Port of eve's "preserves the framework kind on a cancelled task delivery".
    #[tokio::test]
    async fn preserves_the_framework_kind_on_a_cancelled_task_delivery() {
        let input = StepInput {
            message: Some(UserContent::text("Background task task_1 completed.")),
            framework_message_kind: Some(UserMessageKind::ExecutionBackgroundTask),
            ..Default::default()
        };
        let next = preserve_cancelled_turn_message(&HarnessSession::default(), Some(&input))
            .await
            .unwrap();
        assert_eq!(next.history.len(), 1);
        match &next.history[0] {
            adam_protocol::ModelMessage::User { kind, content, .. } => {
                assert_eq!(*kind, Some(UserMessageKind::ExecutionBackgroundTask));
                assert_eq!(
                    *content,
                    adam_protocol::UserMessageContent::Text(
                        "Background task task_1 completed.".to_string()
                    )
                );
            }
            other => panic!("{other:?}"),
        }
    }

    /// Port of eve's "brands a cancelled real user message as user".
    #[tokio::test]
    async fn brands_a_cancelled_real_user_message_as_user() {
        let input = StepInput {
            message: Some(UserContent::text("Cancel this turn.")),
            ..Default::default()
        };
        let next = preserve_cancelled_turn_message(&HarnessSession::default(), Some(&input))
            .await
            .unwrap();
        assert_eq!(next.history.len(), 1);
        match &next.history[0] {
            adam_protocol::ModelMessage::User { kind, content, .. } => {
                assert_eq!(*kind, Some(UserMessageKind::User));
                assert_eq!(
                    *content,
                    adam_protocol::UserMessageContent::Text("Cancel this turn.".to_string())
                );
            }
            other => panic!("{other:?}"),
        }
    }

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
