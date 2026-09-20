//! Telegram connection-authorization prompt rendering (eve `telegram/authorization.ts`).

use adam_protocol::{AuthorizationCompletedData, AuthorizationOutcome, AuthorizationRequiredData};
use serde_json::json;

/// Prefix used for the "requester-confirms authorization" callback in group chats.
pub const TELEGRAM_AUTHORIZATION_CALLBACK_PREFIX: &str = "eve_auth:";

/// Rendered Telegram message for one authorization prompt: text plus an optional inline
/// keyboard.
#[derive(Clone, Debug, PartialEq)]
pub struct TelegramAuthorizationPrompt {
    pub reply_markup: Option<serde_json::Value>,
    pub text: String,
}

/// Renders the private, per-requester authorization prompt for `authorization.required`.
pub fn render_telegram_authorization_prompt(
    authorization: &AuthorizationRequiredData,
) -> TelegramAuthorizationPrompt {
    let display_name = format_telegram_authorization_display_name(
        &authorization.name,
        authorization
            .authorization
            .as_ref()
            .and_then(|a| a.display_name.as_deref()),
    );
    let url = authorization
        .authorization
        .as_ref()
        .and_then(|a| a.url.as_deref());
    let instructions = authorization
        .authorization
        .as_ref()
        .and_then(|a| a.instructions.as_deref());
    let user_code = authorization
        .authorization
        .as_ref()
        .and_then(|a| a.user_code.as_deref());

    let mut parts = vec![format!("Authorization required for {display_name}.")];
    if let Some(instructions) = instructions
        && !instructions.is_empty()
    {
        parts.push(instructions.to_string());
    }
    if let Some(user_code) = user_code {
        parts.push(format!("Code: {user_code}"));
    }

    TelegramAuthorizationPrompt {
        reply_markup: url.map(|url| {
            json!({ "inline_keyboard": [[{ "text": format!("Sign in with {display_name}"), "url": url }]] })
        }),
        text: parts.join("\n\n"),
    }
}

/// Renders the shared "someone must authorize" status message posted to a group chat.
pub fn render_telegram_authorization_status(
    display_name: &str,
    requester_user_id: Option<&str>,
) -> TelegramAuthorizationPrompt {
    let callback_data =
        requester_user_id.map(|id| format!("{TELEGRAM_AUTHORIZATION_CALLBACK_PREFIX}{id}"));
    TelegramAuthorizationPrompt {
        reply_markup: callback_data.map(
            |data| json!({ "inline_keyboard": [[{ "callback_data": data, "text": "Authorize" }]] }),
        ),
        text: format!(
            "Authorization required for {display_name}. The requester must sign in to resume."
        ),
    }
}

/// Capitalizes the connection `name` unless an explicit `display_name` override is present.
pub fn format_telegram_authorization_display_name(
    name: &str,
    display_name: Option<&str>,
) -> String {
    if let Some(display_name) = display_name {
        return display_name.to_string();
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

/// Renders the terminal "authorization completed/declined/failed/timed-out" edit text.
pub fn render_telegram_authorization_completed(
    display_name: &str,
    outcome: AuthorizationOutcome,
    reason: Option<&str>,
) -> String {
    if outcome == AuthorizationOutcome::Authorized {
        return format!("{display_name} connected.");
    }
    let reason = reason
        .map(|reason| format!(" ({reason})"))
        .unwrap_or_default();
    let outcome_text = match outcome {
        AuthorizationOutcome::Authorized => unreachable!(),
        AuthorizationOutcome::Declined => "declined",
        AuthorizationOutcome::Failed => "failed",
        AuthorizationOutcome::TimedOut => "timed out",
    };
    format!("{display_name} authorization {outcome_text}{reason}.")
}

/// Helper for building a completed-outcome text directly from the event data, matching eve's
/// `renderTelegramAuthorizationCompleted(event)` call sites.
pub fn render_telegram_authorization_completed_from_event(
    event: &AuthorizationCompletedData,
    display_name: &str,
) -> String {
    render_telegram_authorization_completed(display_name, event.outcome, event.reason.as_deref())
}
