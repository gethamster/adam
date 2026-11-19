//! Default auth projection, inbound dispatch gating, and built-in event handlers (eve
//! `telegram/defaults.ts`).

use std::collections::BTreeMap;
use std::sync::LazyLock;

use adam_channel::define_channel::ChannelContext;
use adam_protocol::{
    AssistantStepFinishReason, AuthAttributeValue, AuthAttributes, AuthorizationCompletedData,
    AuthorizationOutcome, AuthorizationRequiredData, InputRequestedData, JsonObject,
    MessageCompletedData, SessionAuthContext, SessionFailedData, TurnFailedData,
};
use regex::Regex;
use serde_json::Value as JsonValue;

use crate::BoxError;
use crate::authorization::{
    format_telegram_authorization_display_name, render_telegram_authorization_completed,
    render_telegram_authorization_prompt, render_telegram_authorization_status,
};
use crate::channel::{TelegramChannelEvents, TelegramContext, TelegramInboundResult};
use crate::hitl::{register_telegram_freeform_prompt, render_telegram_input_request};
use crate::inbound::{
    TelegramCallbackQuery, TelegramChat, TelegramChatType, TelegramMessage, TelegramUser,
};
use crate::state::{read_state, write_state};

/// Default auth projection for Telegram webhook actors.
pub fn default_telegram_auth(message: &TelegramMessage) -> Option<SessionAuthContext> {
    Some(telegram_actor_auth(
        &message.chat,
        &message.message_id,
        message.message_thread_id,
        message.from.as_ref()?,
    ))
}

/// Uses the verified callback's presser, rather than the bot that authored its message.
pub(crate) fn default_telegram_callback_auth(
    query: &TelegramCallbackQuery,
) -> Option<SessionAuthContext> {
    let message = query.message.as_ref()?;
    Some(telegram_actor_auth(
        &message.chat,
        &message.message_id,
        message.message_thread_id,
        &query.from,
    ))
}

fn telegram_actor_auth(
    chat: &TelegramChat,
    message_id: &str,
    message_thread_id: Option<i64>,
    user: &TelegramUser,
) -> SessionAuthContext {
    let mut attributes: AuthAttributes = BTreeMap::new();
    attributes.insert(
        "chat_id".to_string(),
        AuthAttributeValue::One(chat.id.clone()),
    );
    attributes.insert(
        "chat_type".to_string(),
        AuthAttributeValue::One(chat.chat_type.as_str().to_string()),
    );
    attributes.insert(
        "message_id".to_string(),
        AuthAttributeValue::One(message_id.to_string()),
    );
    attributes.insert(
        "user_id".to_string(),
        AuthAttributeValue::One(user.id.clone()),
    );
    if let Some(title) = &chat.title {
        attributes.insert(
            "chat_title".to_string(),
            AuthAttributeValue::One(title.clone()),
        );
    }
    if let Some(thread_id) = message_thread_id {
        attributes.insert(
            "message_thread_id".to_string(),
            AuthAttributeValue::One(thread_id.to_string()),
        );
    }
    if let Some(username) = &user.username {
        attributes.insert(
            "username".to_string(),
            AuthAttributeValue::One(username.clone()),
        );
    }

    let group_scoped = matches!(
        chat.chat_type,
        TelegramChatType::Group | TelegramChatType::Supergroup
    );
    let principal_id = if group_scoped {
        format!("telegram:{}:{}", chat.id, user.id)
    } else {
        format!("telegram:{}", user.id)
    };

    SessionAuthContext {
        attributes,
        authenticator: "telegram-webhook".to_string(),
        issuer: Some(if group_scoped {
            format!("telegram:{}", chat.id)
        } else {
            "telegram".to_string()
        }),
        principal_id,
        principal_type: if user.is_bot { "service" } else { "user" }.to_string(),
        subject: None,
    }
}

/// Default inbound message hook: dispatch allowed messages with Telegram user auth.
pub async fn default_on_message(
    ctx: TelegramContext,
    message: TelegramMessage,
) -> Result<Option<TelegramInboundResult>, BoxError> {
    if !should_dispatch_telegram_message(&message, ctx.telegram.bot_username.as_deref()) {
        return Ok(None);
    }
    ctx.telegram.start_typing(None).await;
    Ok(Some(TelegramInboundResult {
        auth: default_telegram_auth(&message),
        context: None,
        title: None,
    }))
}

static BOT_COMMAND_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^/(?P<command>[A-Za-z0-9_]+)(?:@(?P<target>[A-Za-z0-9_]+))?(?:\s|$)")
        .expect("valid regex")
});
static TARGETED_BOT_COMMAND_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^/[A-Za-z0-9_]+@(?P<target>[A-Za-z0-9_]+)(?:\s|$)").expect("valid regex")
});

/// True when `text`/`caption` targets or mentions `bot_username` (eve `isTelegramBotMentioned`).
pub fn is_telegram_bot_mentioned(message: &TelegramMessage, bot_username: Option<&str>) -> bool {
    let Some(bot_username) = bot_username else {
        return false;
    };
    let text = pick_text(&message.text, &message.caption);
    if is_targeted_bot_command(text, bot_username) {
        return true;
    }
    matches_bot_mention(text, bot_username)
}

/// Case-insensitive `(?:^|[^A-Za-z0-9_])@username(?=$|[^A-Za-z0-9_])` check, hand-rolled because
/// the `regex` crate deliberately does not support lookahead assertions (unlike the JS engine
/// eve's original regex targets).
fn matches_bot_mention(text: &str, bot_username: &str) -> bool {
    let haystack: Vec<char> = text.to_lowercase().chars().collect();
    let needle: Vec<char> = format!("@{}", bot_username.to_lowercase())
        .chars()
        .collect();
    let needle_len = needle.len();
    if needle_len == 0 || haystack.len() < needle_len {
        return false;
    }
    for start in 0..=(haystack.len() - needle_len) {
        if haystack[start..start + needle_len] != needle[..] {
            continue;
        }
        let before_ok = start == 0 || !is_word_char(haystack[start - 1]);
        let after_index = start + needle_len;
        let after_ok = after_index == haystack.len() || !is_word_char(haystack[after_index]);
        if before_ok && after_ok {
            return true;
        }
    }
    false
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn should_dispatch_telegram_message(message: &TelegramMessage, bot_username: Option<&str>) -> bool {
    if message.from.as_ref().is_some_and(|user| user.is_bot) {
        return false;
    }
    if message.chat.chat_type == TelegramChatType::Channel {
        return false;
    }

    let text = pick_text(&message.text, &message.caption);
    let has_content = !text.trim().is_empty() || !message.attachments.is_empty();
    if !has_content {
        return false;
    }

    if message.chat.chat_type == TelegramChatType::Private {
        return true;
    }
    if message
        .reply_to_message
        .as_ref()
        .and_then(|reply| reply.from.as_ref())
        .is_some_and(|from| from.is_bot)
    {
        return true;
    }
    if is_bot_command(text, bot_username) {
        return true;
    }
    if let Some(bot_username) = bot_username
        && mentions_bot_username(text, bot_username)
    {
        return true;
    }
    false
}

fn pick_text<'a>(text: &'a str, caption: &'a str) -> &'a str {
    if !text.is_empty() { text } else { caption }
}

fn is_bot_command(text: &str, bot_username: Option<&str>) -> bool {
    let Some(captures) = BOT_COMMAND_RE.captures(text) else {
        return false;
    };
    match captures.name("target") {
        None => true,
        Some(target) => {
            bot_username.is_some_and(|username| target.as_str().eq_ignore_ascii_case(username))
        }
    }
}

fn is_targeted_bot_command(text: &str, bot_username: &str) -> bool {
    TARGETED_BOT_COMMAND_RE
        .captures(text)
        .and_then(|captures| captures.name("target"))
        .is_some_and(|target| target.as_str().eq_ignore_ascii_case(bot_username))
}

fn mentions_bot_username(text: &str, bot_username: &str) -> bool {
    text.to_lowercase()
        .contains(&format!("@{}", bot_username.to_lowercase()))
}

/// Pulls the correlated `errorId` off a failed-event's `details` payload (eve `extractErrorId`).
fn extract_error_id(details: Option<&JsonObject>) -> Option<String> {
    details?
        .get("errorId")
        .and_then(JsonValue::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// Formats an "in parentheses" hint summarizing a failed-event payload (eve `formatErrorHint`).
fn format_error_hint(message: &str, details: Option<&JsonObject>) -> String {
    let name = details
        .and_then(|details| details.get("name"))
        .and_then(JsonValue::as_str)
        .filter(|name| !name.is_empty());
    let message = message.trim();
    match (name, !message.is_empty()) {
        (Some(name), true) => format!(" ({name}: {})", truncate_for_display(message, 160)),
        (Some(name), false) => format!(" ({name})"),
        (None, true) => format!(" ({})", truncate_for_display(message, 160)),
        (None, false) => String::new(),
    }
}

fn truncate_for_display(value: &str, max_chars: usize) -> String {
    let chars: Vec<char> = value.chars().collect();
    if chars.len() <= max_chars {
        return value.to_string();
    }
    let head: String = chars[..max_chars.saturating_sub(1)].iter().collect();
    format!("{}\u{2026}", head.trim_end())
}

/// Built-in Telegram event handlers for typing, replies, HITL, and terminal errors.
pub fn default_events() -> TelegramChannelEvents {
    TelegramChannelEvents::default()
        .turn_started(|_event, channel, _ctx| async move {
            channel.channel.telegram.start_typing(None).await;
            Ok(())
        })
        .authorization_required(|event, channel, _ctx| {
            handle_authorization_required(event, channel)
        })
        .authorization_completed(|event, channel, _ctx| {
            handle_authorization_completed(event, channel)
        })
        .actions_requested(|_event, channel, _ctx| async move {
            channel.channel.telegram.start_typing(None).await;
            Ok(())
        })
        .input_requested(|event, channel, _ctx| handle_input_requested(event, channel))
        .message_completed(|event, channel, _ctx| handle_message_completed(event, channel))
        .turn_failed(|event, channel, _ctx| handle_turn_failed(event, channel))
        .session_failed(handle_session_failed)
}

async fn handle_authorization_required(
    event: AuthorizationRequiredData,
    channel: ChannelContext<TelegramContext>,
) -> Result<(), BoxError> {
    if event.candidate_id.is_some() {
        return Ok(());
    }
    let display_name = format_telegram_authorization_display_name(
        &event.name,
        event
            .authorization
            .as_ref()
            .and_then(|auth| auth.display_name.as_deref()),
    );
    let is_private = channel.channel.telegram.chat_type == Some(TelegramChatType::Private);
    let mut current = read_state(&channel.state);

    if is_private {
        let prompt = render_telegram_authorization_prompt(&event);
        match channel
            .channel
            .telegram
            .post(crate::api::TelegramMessageBody {
                text: prompt.text,
                reply_markup: prompt.reply_markup,
                ..Default::default()
            })
            .await
        {
            Ok(posted) if !posted.id.is_empty() => {
                current
                    .pending_auth_message_ids
                    .insert(event.name.clone(), posted.id);
                write_state(&channel.state, &current);
            }
            Ok(_) => {}
            Err(error) => {
                tracing::error!(error = %error, name = %event.name, "Telegram authorization prompt delivery failed");
            }
        }
        return Ok(());
    }

    if !current.pending_auth_message_ids.contains_key(&event.name) {
        let status = render_telegram_authorization_status(
            &display_name,
            current.triggering_user_id.as_deref(),
        );
        match channel
            .channel
            .telegram
            .post(crate::api::TelegramMessageBody {
                text: status.text,
                reply_markup: status.reply_markup,
                ..Default::default()
            })
            .await
        {
            Ok(posted) if !posted.id.is_empty() => {
                current
                    .pending_auth_message_ids
                    .insert(event.name.clone(), posted.id);
                write_state(&channel.state, &current);
            }
            Ok(_) => {}
            Err(error) => {
                tracing::error!(error = %error, name = %event.name, "Telegram authorization status delivery failed");
            }
        }
    }
    Ok(())
}

async fn handle_authorization_completed(
    event: AuthorizationCompletedData,
    channel: ChannelContext<TelegramContext>,
) -> Result<(), BoxError> {
    if event.outcome == AuthorizationOutcome::Authorized && event.candidate_id.is_none() {
        channel.channel.telegram.start_typing(None).await;
    }
    if event.candidate_id.is_some() {
        return Ok(());
    }
    let mut current = read_state(&channel.state);
    let Some(message_id) = current.pending_auth_message_ids.get(&event.name).cloned() else {
        return Ok(());
    };
    let display_name = format_telegram_authorization_display_name(
        &event.name,
        event
            .authorization
            .as_ref()
            .and_then(|auth| auth.display_name.as_deref()),
    );
    let text = render_telegram_authorization_completed(
        &display_name,
        event.outcome,
        event.reason.as_deref(),
    );
    if let Err(error) = channel
        .channel
        .telegram
        .edit_message_text(
            &message_id,
            Some(&serde_json::json!({ "inline_keyboard": [] })),
            &text,
        )
        .await
    {
        tracing::error!(error = %error, name = %event.name, "Telegram authorization status edit failed");
    }
    current.pending_auth_message_ids.remove(&event.name);
    write_state(&channel.state, &current);
    Ok(())
}

async fn handle_input_requested(
    event: InputRequestedData,
    channel: ChannelContext<TelegramContext>,
) -> Result<(), BoxError> {
    for request in &event.requests {
        let mut current = read_state(&channel.state);
        let rendered = render_telegram_input_request(request, &mut current.hitl);
        write_state(&channel.state, &current);

        let posted = channel
            .channel
            .telegram
            .post(crate::api::TelegramMessageBody {
                text: rendered.text.clone(),
                reply_markup: rendered.reply_markup.clone(),
                ..Default::default()
            })
            .await?;

        if let Some(freeform_id) = &rendered.freeform_request_id
            && !posted.id.is_empty()
        {
            let mut current = read_state(&channel.state);
            register_telegram_freeform_prompt(&mut current.hitl, &posted.id, freeform_id);
            write_state(&channel.state, &current);
        }
    }
    Ok(())
}

async fn handle_message_completed(
    event: MessageCompletedData,
    channel: ChannelContext<TelegramContext>,
) -> Result<(), BoxError> {
    if event.finish_reason == AssistantStepFinishReason::ToolCalls {
        return Ok(());
    }
    let Some(message) = &event.message else {
        return Ok(());
    };
    channel.channel.telegram.post(message.as_str()).await?;
    Ok(())
}

async fn handle_turn_failed(
    event: TurnFailedData,
    channel: ChannelContext<TelegramContext>,
) -> Result<(), BoxError> {
    let hint = format_error_hint(&event.message, event.details.as_ref());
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
    channel.channel.telegram.post(lines.join("\n")).await?;
    Ok(())
}

async fn handle_session_failed(
    event: SessionFailedData,
    channel: ChannelContext<TelegramContext>,
) -> Result<(), BoxError> {
    let hint = format_error_hint(&event.message, event.details.as_ref());
    let error_id = extract_error_id(event.details.as_ref());
    let mut lines = vec![
        format!("This session could not recover from an error{hint}."),
        String::new(),
        "Start a new message to continue.".to_string(),
    ];
    if let Some(error_id) = error_id {
        lines.push(String::new());
        lines.push(format!("Error id: {error_id}"));
    }
    channel.channel.telegram.post(lines.join("\n")).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbound::{TelegramAttachment, TelegramAttachmentKind, TelegramChat, TelegramUser};

    fn user(is_bot: bool) -> TelegramUser {
        TelegramUser {
            first_name: None,
            id: "42".to_string(),
            is_bot,
            language_code: None,
            last_name: None,
            username: Some("ada".to_string()),
        }
    }

    fn message(chat_type: TelegramChatType, text: &str) -> TelegramMessage {
        TelegramMessage {
            attachments: Vec::new(),
            caption: String::new(),
            chat: TelegramChat {
                id: "-1001".to_string(),
                title: None,
                chat_type,
                username: None,
            },
            from: Some(user(false)),
            message_id: "1".to_string(),
            message_thread_id: None,
            raw: serde_json::Map::new(),
            reply_to_message: None,
            text: text.to_string(),
        }
    }

    #[test]
    fn dispatches_private_messages_unconditionally() {
        assert!(should_dispatch_telegram_message(
            &message(TelegramChatType::Private, "hi"),
            None
        ));
    }

    #[test]
    fn requires_a_command_or_mention_in_group_chats() {
        assert!(!should_dispatch_telegram_message(
            &message(TelegramChatType::Group, "hi"),
            Some("testbot")
        ));
        assert!(should_dispatch_telegram_message(
            &message(TelegramChatType::Group, "/ask hello"),
            Some("testbot")
        ));
        assert!(should_dispatch_telegram_message(
            &message(TelegramChatType::Group, "hey @testbot"),
            Some("testbot")
        ));
    }

    #[test]
    fn never_dispatches_channel_posts_or_bot_authored_messages() {
        assert!(!should_dispatch_telegram_message(
            &message(TelegramChatType::Channel, "hi"),
            None
        ));
        let mut bot_message = message(TelegramChatType::Private, "hi");
        bot_message.from = Some(user(true));
        assert!(!should_dispatch_telegram_message(&bot_message, None));
    }

    #[test]
    fn dispatches_when_there_is_only_an_attachment() {
        let mut msg = message(TelegramChatType::Private, "");
        msg.attachments.push(TelegramAttachment {
            file_id: "f1".to_string(),
            file_name: None,
            file_unique_id: None,
            height: None,
            kind: TelegramAttachmentKind::Document,
            media_type: None,
            size: None,
            width: None,
        });
        assert!(should_dispatch_telegram_message(&msg, None));
    }

    #[test]
    fn is_telegram_bot_mentioned_matches_commands_and_at_mentions() {
        assert!(is_telegram_bot_mentioned(
            &message(TelegramChatType::Group, "/ask@testbot hi"),
            Some("testbot")
        ));
        assert!(is_telegram_bot_mentioned(
            &message(TelegramChatType::Group, "hey @testbot"),
            Some("testbot")
        ));
        assert!(!is_telegram_bot_mentioned(
            &message(TelegramChatType::Group, "hey there"),
            Some("testbot")
        ));
        assert!(!is_telegram_bot_mentioned(
            &message(TelegramChatType::Group, "hey @testbot"),
            None
        ));
    }

    #[test]
    fn default_telegram_auth_scopes_group_principals_to_the_chat() {
        let group = default_telegram_auth(&message(TelegramChatType::Group, "hi")).unwrap();
        assert_eq!(group.principal_id, "telegram:-1001:42");
        assert_eq!(group.issuer.as_deref(), Some("telegram:-1001"));

        let private = default_telegram_auth(&message(TelegramChatType::Private, "hi")).unwrap();
        assert_eq!(private.principal_id, "telegram:42");
        assert_eq!(private.issuer.as_deref(), Some("telegram"));

        let mut no_actor = message(TelegramChatType::Private, "hi");
        no_actor.from = None;
        assert!(default_telegram_auth(&no_actor).is_none());
    }
}
