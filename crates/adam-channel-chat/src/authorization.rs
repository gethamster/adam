//! Built-in connection-authorization handlers for Chat SDK threads
//! (`public/channels/chat-sdk/authorization.ts`).

use adam_chat_adapter::postable::AdapterPostableMessage;
use adam_chat_adapter::{Thread, is_not_implemented};
use adam_protocol::{AuthorizationCompletedData, AuthorizationOutcome, AuthorizationRequiredData};

use crate::channel::ChatSdkChannelContext;

/// `authorization.required`: posts a challenge in a DM thread (with instructions/URL/code) or a
/// short pointer to continue in a DM otherwise; records the posted message id so the matching
/// `authorization.completed` can edit it in place.
pub async fn handle_authorization_required(
    event: AuthorizationRequiredData,
    channel: &ChatSdkChannelContext,
) -> Result<(), crate::BoxError> {
    let Some(thread) = &channel.thread else {
        return Ok(());
    };
    if event.candidate_id.is_some() {
        return Ok(());
    }
    let pending = channel.state_snapshot().pending_auth_message_ids;
    if pending.contains_key(&event.name) {
        return Ok(());
    }

    let display_name = authorization_display_name(
        &event.name,
        event
            .authorization
            .as_ref()
            .and_then(|a| a.display_name.clone()),
    );
    let message = if thread.is_dm {
        authorization_prompt(
            &display_name,
            event
                .authorization
                .as_ref()
                .and_then(|a| a.instructions.clone()),
            event.authorization.as_ref().and_then(|a| a.url.clone()),
            event
                .authorization
                .as_ref()
                .and_then(|a| a.user_code.clone()),
        )
    } else {
        format!(
            "Authorization required for {display_name}. Continue in a direct message with this agent."
        )
    };
    let posted = thread
        .post(AdapterPostableMessage::markdown(message))
        .await?;
    channel.update_state(|state| {
        state
            .pending_auth_message_ids
            .insert(event.name.clone(), posted.id.clone());
    });
    Ok(())
}

/// `authorization.completed`: edits the posted challenge in place (falling back to a fresh post
/// when the adapter cannot edit), and clears the pending marker.
pub async fn handle_authorization_completed(
    event: AuthorizationCompletedData,
    channel: &ChatSdkChannelContext,
) -> Result<(), crate::BoxError> {
    let Some(thread) = &channel.thread else {
        return Ok(());
    };
    if event.candidate_id.is_some() {
        return Ok(());
    }
    let pending = channel.state_snapshot().pending_auth_message_ids;
    let Some(message_id) = pending.get(&event.name).cloned() else {
        return Ok(());
    };

    let display_name = authorization_display_name(
        &event.name,
        event
            .authorization
            .as_ref()
            .and_then(|a| a.display_name.clone()),
    );
    let message =
        authorization_completed_message(&display_name, event.outcome, event.reason.as_deref());
    match thread
        .adapter
        .edit_message(
            &thread.id,
            &message_id,
            AdapterPostableMessage::markdown(message.clone()),
        )
        .await
    {
        Ok(_) => {}
        Err(error) if is_not_implemented(&error) => {
            channel.update_state(|state| state.edit_supported = Some(false));
            thread
                .post(AdapterPostableMessage::markdown(message))
                .await?;
        }
        Err(error) => return Err(error.into()),
    }
    channel.update_state(|state| {
        state.pending_auth_message_ids.remove(&event.name);
    });
    if matches!(event.outcome, AuthorizationOutcome::Authorized) {
        safe_start_typing(thread, "Connected. Resuming...").await?;
    }
    Ok(())
}

async fn safe_start_typing(thread: &Thread, status: &str) -> Result<(), crate::BoxError> {
    match thread
        .adapter
        .start_typing_with_options(
            &thread.id,
            adam_chat_adapter::TypingOptions {
                status: Some(status.into()),
                message_id: thread
                    .current_message
                    .as_ref()
                    .map(|message| message.id.clone())
                    .filter(|id| !id.is_empty()),
            },
        )
        .await
    {
        Ok(()) => Ok(()),
        Err(error) if is_not_implemented(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn authorization_display_name(name: &str, display_name: Option<String>) -> String {
    if let Some(display_name) = display_name {
        return display_name;
    }
    if name.is_empty() {
        return name.to_string();
    }
    let mut chars = name.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

fn authorization_prompt(
    display_name: &str,
    instructions: Option<String>,
    url: Option<String>,
    user_code: Option<String>,
) -> String {
    let mut parts = vec![format!("Authorization required for {display_name}.")];
    if let Some(instructions) = instructions.filter(|s| !s.is_empty()) {
        parts.push(instructions);
    }
    if let Some(user_code) = user_code {
        parts.push(format!("Code: {user_code}"));
    }
    if let Some(url) = url.filter(|s| !s.is_empty()) {
        parts.push(url);
    }
    parts.join("\n\n")
}

fn authorization_completed_message(
    display_name: &str,
    outcome: AuthorizationOutcome,
    reason: Option<&str>,
) -> String {
    if matches!(outcome, AuthorizationOutcome::Authorized) {
        return format!("{display_name} connected.");
    }
    let reason = reason.map(|r| format!(" ({r})")).unwrap_or_default();
    let outcome = match outcome {
        AuthorizationOutcome::TimedOut => "timed out".to_string(),
        AuthorizationOutcome::Declined => "declined".to_string(),
        AuthorizationOutcome::Failed => "failed".to_string(),
        AuthorizationOutcome::Authorized => unreachable!(),
    };
    format!("{display_name} authorization {outcome}{reason}.")
}
