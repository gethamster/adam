//! Default Teams auth, dispatch, and event handlers (`public/channels/teams/defaults.ts`).

use adam_protocol::{
    AssistantStepFinishReason, AuthAttributeValue, AuthAttributes, AuthorizationOutcome,
    SessionAuthContext,
};
use serde_json::json;

use crate::BoxError;
use crate::api::{TeamsAttachment, split_teams_message_text};
use crate::error_hint::{extract_error_id, format_error_hint};
use crate::hitl::{
    RenderAnsweredInputRequestOptions, RenderInputRequestOptions,
    render_answered_input_request_message, render_input_request_message,
};
use crate::inbound::{TeamsConversationScope, TeamsMessageActivity, TeamsMessageOrInvokeActivity};
use crate::teams_channel::{
    TeamsChannelEvents, TeamsInboundMessageContext, TeamsInboundResult, TeamsInboundResultValue,
    TeamsPendingApprovalCard,
};

/// Default auth projection for Teams message actors.
pub fn default_teams_auth(message: &TeamsMessageOrInvokeActivity) -> SessionAuthContext {
    let tenant_id = message.tenant_id.clone();
    let mut attributes: AuthAttributes = AuthAttributes::new();
    attributes.insert(
        "activity_id".to_string(),
        AuthAttributeValue::One(message.id.clone()),
    );
    attributes.insert(
        "conversation_id".to_string(),
        AuthAttributeValue::One(message.conversation.id.clone()),
    );
    attributes.insert(
        "scope".to_string(),
        AuthAttributeValue::One(message.scope().as_str().to_string()),
    );
    attributes.insert(
        "user_id".to_string(),
        AuthAttributeValue::One(message.from.id.clone()),
    );
    if let Some(name) = &message.from.name {
        attributes.insert(
            "user_name".to_string(),
            AuthAttributeValue::One(name.clone()),
        );
    }
    if let Some(aad_object_id) = &message.from.aad_object_id {
        attributes.insert(
            "aad_object_id".to_string(),
            AuthAttributeValue::One(aad_object_id.clone()),
        );
    }
    if let Some(tenant_id) = &tenant_id {
        attributes.insert(
            "tenant_id".to_string(),
            AuthAttributeValue::One(tenant_id.clone()),
        );
    }
    if let Some(team_id) = &message.team_id {
        attributes.insert(
            "team_id".to_string(),
            AuthAttributeValue::One(team_id.clone()),
        );
    }
    if let Some(teams_channel_id) = &message.teams_channel_id {
        attributes.insert(
            "channel_id".to_string(),
            AuthAttributeValue::One(teams_channel_id.clone()),
        );
    }

    let principal_id = match &tenant_id {
        Some(tenant_id) => format!("teams:{tenant_id}:{}", message.from.id),
        None => format!("teams:{}", message.from.id),
    };

    SessionAuthContext {
        attributes,
        authenticator: "teams-activity".to_string(),
        issuer: Some(match &tenant_id {
            Some(tenant_id) => format!("teams:{tenant_id}"),
            None => "teams".to_string(),
        }),
        principal_id,
        principal_type: if message.from.role.as_deref() == Some("bot") {
            "service"
        } else {
            "user"
        }
        .to_string(),
        subject: message.from.aad_object_id.clone(),
    }
}

/// Default message hook: mention-gated dispatch with Teams user auth.
pub async fn default_on_message(
    ctx: TeamsInboundMessageContext,
    message: TeamsMessageActivity,
) -> Result<TeamsInboundResult, BoxError> {
    if message.from.role.as_deref() == Some("bot") || message.from.id == message.recipient.id {
        return Ok(None);
    }
    if message.scope != TeamsConversationScope::Personal && !message.is_bot_mentioned {
        return Ok(None);
    }
    ctx.thread.start_typing().await;
    Ok(Some(TeamsInboundResultValue {
        auth: Some(default_teams_auth(&TeamsMessageOrInvokeActivity::Message(
            message,
        ))),
        context: None,
        title: None,
    }))
}

/// Capitalizes the first character of a connection name for Teams auth card display (e.g.
/// `"linear"` -> `"Linear"`).
pub fn format_connection_display_name(connection_name: &str) -> String {
    let mut chars = connection_name.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

/// Builds final-state text for a completed connection authorization attempt.
pub fn build_auth_completed_text(
    display_name: &str,
    outcome: AuthorizationOutcome,
    reason: Option<&str>,
) -> String {
    if outcome == AuthorizationOutcome::Authorized {
        return format!("{display_name} connected.");
    }
    let outcome_str = match outcome {
        AuthorizationOutcome::Authorized => unreachable!(),
        AuthorizationOutcome::Declined => "declined",
        AuthorizationOutcome::Failed => "failed",
        AuthorizationOutcome::TimedOut => "timed-out",
    };
    let tail = reason
        .map(|reason| format!(" ({reason})"))
        .unwrap_or_default();
    format!("{display_name} authorization {outcome_str}{tail}.")
}

/// Built-in Teams event handlers for typing, replies, HITL, auth cards, and terminal errors.
pub fn default_events() -> TeamsChannelEvents {
    TeamsChannelEvents::default()
        .turn_started(|_event, channel, _ctx| async move {
            channel.channel.thread.start_typing().await;
            Ok(())
        })
        .actions_requested(|_event, channel, _ctx| async move {
            channel.channel.thread.start_typing().await;
            Ok(())
        })
        .input_requested(|event, channel, _ctx| async move {
            for request in &event.requests {
                let posted = channel
                    .channel
                    .thread
                    .post(render_input_request_message(
                        request,
                        &RenderInputRequestOptions {
                            adaptive_card_version: Some(channel.channel.adaptive_card_version.clone()),
                            reply_to_activity_id: channel.channel.teams.reply_to_activity_id.clone(),
                        },
                    ))
                    .await?;
                if request.kind == adam_protocol::InputRequestKind::ToolApproval && !posted.id.is_empty() {
                    let request_id = request.request_id.clone();
                    let prompt = request.prompt.clone();
                    channel.channel.update_state(|state| {
                        state.pending_approval_cards.insert(
                            request_id,
                            TeamsPendingApprovalCard { activity_id: posted.id.clone(), prompt },
                        );
                    });
                }
            }
            Ok(())
        })
        .approval_settled(|event, channel, _ctx| async move {
            let state = channel.channel.state();
            let Some(card) = state.pending_approval_cards.get(&event.request_id).cloned() else {
                return Ok(());
            };
            let account = state.approval_responder_accounts.get(&event.responder_principal_id);
            let label = if event.outcome == adam_protocol::ApprovalSettledOutcome::Approved {
                "Approved"
            } else {
                "Cancelled"
            };
            let actor = account.and_then(|account| account.name.clone().or_else(|| Some(account.id.clone())));
            let label = match actor {
                Some(actor) => format!("{label} by {actor}"),
                None => label.to_string(),
            };
            channel
                .channel
                .thread
                .update(
                    &card.activity_id,
                    render_answered_input_request_message(&RenderAnsweredInputRequestOptions {
                        include_text: Some(false),
                        label: Some(label),
                        prompt: card.prompt.clone(),
                    }),
                )
                .await?;
            let request_id = event.request_id.clone();
            channel.channel.update_state(|state| {
                state.pending_approval_cards.remove(&request_id);
            });
            Ok(())
        })
        .message_completed(|event, channel, _ctx| async move {
            if event.finish_reason == AssistantStepFinishReason::ToolCalls {
                return Ok(());
            }
            let Some(message) = &event.message else {
                return Ok(());
            };
            for chunk in split_teams_message_text(message) {
                channel.channel.thread.post(chunk).await?;
            }
            Ok(())
        })
        .session_failed(|event, channel| async move {
            let hint = format_error_hint(Some(&event.message), event.details.as_ref());
            let error_id = extract_error_id(event.details.as_ref());
            let mut lines = vec![
                format!("This session could not recover from an error{hint}."),
                String::new(),
                "Start a new Teams conversation to continue.".to_string(),
            ];
            if let Some(error_id) = error_id {
                lines.push(String::new());
                lines.push(format!("Error id: {error_id}"));
            }
            channel.channel.thread.post(lines.join("\n")).await?;
            Ok(())
        })
        .turn_failed(|event, channel, _ctx| async move {
            let hint = format_error_hint(Some(&event.message), event.details.as_ref());
            let error_id = extract_error_id(event.details.as_ref());
            let mut lines = vec![
                format!("I hit an error while handling your request{hint}."),
                String::new(),
                "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
            ];
            if let Some(error_id) = error_id {
                lines.push(String::new());
                lines.push(format!("Error id: {error_id}"));
            }
            channel.channel.thread.post(lines.join("\n")).await?;
            Ok(())
        })
        .authorization_required(|event, channel, _ctx| async move {
            let display_name = event
                .authorization
                .as_ref()
                .and_then(|authorization| authorization.display_name.clone())
                .unwrap_or_else(|| format_connection_display_name(&event.name));
            let url = event.authorization.as_ref().and_then(|authorization| authorization.url.clone());
            let text = match &url {
                Some(url) => format!("Authorization required for {display_name}: {url}"),
                None => format!("Authorization required for {display_name}."),
            };
            let triggering_user_text = match channel.channel.state().triggering_user {
                Some(user) => format!("Requested by {}.", user.name.unwrap_or(user.id)),
                None => "No triggering user is available for a private prompt.".to_string(),
            };
            let mut actions = Vec::new();
            if let Some(url) = &url {
                actions.push(json!({
                    "title": format!("Sign in with {display_name}"),
                    "type": "Action.OpenUrl",
                    "url": url,
                }));
            }
            let card = json!({
                "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                "actions": actions,
                "body": [
                    { "text": format!("Authorization required for {display_name}"), "type": "TextBlock", "weight": "Bolder", "wrap": true },
                    { "text": triggering_user_text, "type": "TextBlock", "wrap": true },
                ],
                "type": "AdaptiveCard",
                "version": channel.channel.adaptive_card_version.clone(),
            });
            let attachment = TeamsAttachment {
                content: card.as_object().cloned(),
                content_type: "application/vnd.microsoft.card.adaptive".to_string(),
                content_url: None,
                name: None,
            };
            let posted = channel
                .channel
                .thread
                .post(crate::api::TeamsMessageBody {
                    attachments: Some(vec![attachment]),
                    text: Some(text),
                    ..Default::default()
                })
                .await?;
            if !posted.id.is_empty() {
                channel.channel.update_state(|state| {
                    state.pending_auth_activity_id = Some(posted.id.clone());
                });
            }
            Ok(())
        })
        .authorization_completed(|event, channel, _ctx| async move {
            if event.outcome == AuthorizationOutcome::Authorized {
                channel.channel.thread.start_typing().await;
            }
            let Some(activity_id) = channel.channel.state().pending_auth_activity_id else {
                return Ok(());
            };
            let display_name = event
                .authorization
                .as_ref()
                .and_then(|authorization| authorization.display_name.clone())
                .unwrap_or_else(|| format_connection_display_name(&event.name));
            let text = build_auth_completed_text(&display_name, event.outcome, event.reason.as_deref());
            channel
                .channel
                .thread
                .update(
                    &activity_id,
                    render_answered_input_request_message(&RenderAnsweredInputRequestOptions {
                        include_text: None,
                        label: None,
                        prompt: text,
                    }),
                )
                .await?;
            channel.channel.update_state(|state| {
                state.pending_auth_activity_id = None;
            });
            Ok(())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_connection_display_names() {
        assert_eq!(format_connection_display_name("linear"), "Linear");
        assert_eq!(format_connection_display_name(""), "");
        assert_eq!(format_connection_display_name("notion"), "Notion");
    }

    #[test]
    fn builds_auth_completed_text() {
        assert_eq!(
            build_auth_completed_text("Notion", AuthorizationOutcome::Authorized, None),
            "Notion connected."
        );
        assert_eq!(
            build_auth_completed_text(
                "Notion",
                AuthorizationOutcome::Declined,
                Some("user cancelled")
            ),
            "Notion authorization declined (user cancelled)."
        );
        assert_eq!(
            build_auth_completed_text("Notion", AuthorizationOutcome::Failed, None),
            "Notion authorization failed."
        );
    }
}
