//! Slack rendering for `authorization.*` events (`public/channels/slack/connections.ts`).
//!
//! The framework emits these when a tool call needs the user to complete an OAuth-style
//! authorization flow (e.g. signing in to Linear). The challenge is a credential: anyone in a
//! shared thread could complete a posted sign-in link and bind their own identity to the
//! session. The default handler therefore posts a link-free public status while delivering the
//! actual challenge as an ephemeral "Sign in" message visible only to the event principal.
//!
//! When the event principal has no recorded Slack recipient, the public status reports that
//! private delivery is unavailable. Challenge delivery errors still leave the shared thread with
//! safe, link-free progress feedback. The matching `authorization.completed` handler edits that status post in place to
//! surface the outcome (`authorized` / `declined` / `failed` / `timed-out`).

use adam_protocol::{AuthorizationOutcome, JsonValue};
use serde_json::json;

/// Title-cases a connection name (`linear` -> `Linear`) for display (`formatConnectionDisplayName`).
///
/// Empty strings pass through unchanged so the renderer never emits an empty label inside a
/// sentence.
pub fn format_connection_display_name(connection_name: &str) -> String {
    if connection_name.is_empty() {
        return connection_name.to_string();
    }
    let mut chars = connection_name.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

/// Public status text for an authorization challenge (`buildAuthRequiredPublicText`).
///
/// Deliberately link-free: it must stay safe to post in a shared thread. When the channel
/// cannot resolve the event principal to a recorded Slack recipient, the text reports that
/// private delivery is unavailable.
pub fn build_auth_required_public_text(display_name: &str, has_user: bool) -> String {
    if !has_user {
        return format!(
            "Authorization required for {display_name} (couldn't send the sign-in link privately)"
        );
    }
    format!("Connect with {display_name} to continue")
}

/// Final-state markdown for the public status message (`buildAuthCompletedText`).
///
/// Edited in place by `authorization.completed` so the thread sees resolution without
/// scrolling.
pub fn build_auth_completed_text(
    display_name: &str,
    outcome: AuthorizationOutcome,
    reason: Option<&str>,
) -> String {
    if outcome == AuthorizationOutcome::Authorized {
        return format!(":white_check_mark: {display_name} connected");
    }
    let tail = reason
        .map(|reason| format!(" ({reason})"))
        .unwrap_or_default();
    format!(
        ":x: {display_name} authorization {}{tail}",
        authorization_outcome_label(outcome)
    )
}

/// The eve wire spelling of one [`AuthorizationOutcome`] (`ConnectionAuthorizationOutcome`'s
/// string union), used inside the completed-text sentence.
fn authorization_outcome_label(outcome: AuthorizationOutcome) -> &'static str {
    match outcome {
        AuthorizationOutcome::Authorized => "authorized",
        AuthorizationOutcome::Declined => "declined",
        AuthorizationOutcome::Failed => "failed",
        AuthorizationOutcome::TimedOut => "timed-out",
    }
}

/// Block Kit blocks for the ephemeral "Sign in" link button (`buildAuthEphemeralBlocks`).
///
/// Device-code flows carry a `userCode` the user must enter after following the link, so it is
/// rendered alongside the button. Slack ephemerals accept the same block list shape as regular
/// messages so the helper returns blocks directly.
pub fn build_auth_ephemeral_blocks(
    _display_name: &str,
    url: &str,
    user_code: Option<&str>,
) -> Vec<JsonValue> {
    let mut blocks: Vec<JsonValue> = Vec::new();
    if let Some(user_code) = user_code
        && !user_code.is_empty()
    {
        blocks.push(json!({
            "type": "section",
            "text": { "type": "mrkdwn", "text": format!("Use code `{user_code}` when prompted.") },
        }));
    }
    blocks.push(json!({
        "type": "actions",
        "elements": [
            {
                "type": "button",
                "text": { "type": "plain_text", "text": "Sign in" },
                "url": url,
                "style": "primary",
            }
        ],
    }));
    blocks
}

pub(crate) fn build_auth_ephemeral_blocks_for_turn(
    display_name: &str,
    url: &str,
    user_code: Option<&str>,
    target: crate::sign_in_cancel::Target,
) -> Vec<JsonValue> {
    let mut blocks = build_auth_ephemeral_blocks(display_name, url, user_code);
    if !target.turn_id.is_empty() && !target.channel_id.is_empty() && !target.thread_ts.is_empty() {
        blocks.last_mut().expect("sign-in actions")["elements"]
            .as_array_mut().expect("sign-in elements")
            .push(json!({
                "type": "button",
                "text": { "type": "plain_text", "text": "Cancel" },
                "action_id": crate::sign_in_cancel::ACTION_ID,
                "value": serde_json::to_string(&target).expect("typed sign-in target"),
            }));
    }
    blocks
}

#[cfg(test)]
mod tests {
    use super::*;

    mod format_connection_display_name {
        use super::*;

        #[test]
        fn title_cases_the_first_character() {
            assert_eq!(format_connection_display_name("linear"), "Linear");
        }

        #[test]
        fn returns_empty_strings_unchanged() {
            assert_eq!(format_connection_display_name(""), "");
        }

        #[test]
        fn leaves_already_capitalized_names_alone() {
            assert_eq!(format_connection_display_name("GitHub"), "GitHub");
        }
    }

    mod build_auth_required_public_text {
        use super::*;

        #[test]
        fn invites_the_triggering_user_to_connect_when_one_is_known() {
            assert_eq!(
                build_auth_required_public_text("Linear", true),
                "Connect with Linear to continue",
            );
        }

        #[test]
        fn notes_the_missing_actor_when_no_user_is_known() {
            assert_eq!(
                build_auth_required_public_text("Linear", false),
                "Authorization required for Linear (couldn't send the sign-in link privately)",
            );
        }
    }

    mod build_auth_completed_text {
        use super::*;

        #[test]
        fn renders_the_success_outcome_with_a_check_glyph() {
            assert_eq!(
                build_auth_completed_text("Linear", AuthorizationOutcome::Authorized, None),
                ":white_check_mark: Linear connected",
            );
        }

        #[test]
        fn renders_failure_outcomes_with_a_cross_glyph_and_the_outcome_label() {
            assert_eq!(
                build_auth_completed_text("Linear", AuthorizationOutcome::Failed, None),
                ":x: Linear authorization failed",
            );
        }

        #[test]
        fn appends_an_optional_reason_in_parentheses() {
            assert_eq!(
                build_auth_completed_text(
                    "Linear",
                    AuthorizationOutcome::Declined,
                    Some("user declined consent"),
                ),
                ":x: Linear authorization declined (user declined consent)",
            );
        }
    }

    mod build_auth_ephemeral_blocks {
        use super::*;

        #[test]
        fn produces_an_actions_block_with_a_link_button_to_the_challenge_url() {
            let blocks = build_auth_ephemeral_blocks(
                "Linear",
                "https://connect.example.com/authorize/sca_abc",
                None,
            );
            assert_eq!(blocks.len(), 1);
            let actions = &blocks[0];
            assert_eq!(actions["type"], "actions");
            let elements = actions["elements"].as_array().expect("elements array");
            assert_eq!(elements.len(), 1);
            let button = &elements[0];
            assert_eq!(button["type"], "button");
            assert_eq!(button["text"]["text"], "Sign in");
            assert_eq!(
                button["url"],
                "https://connect.example.com/authorize/sca_abc"
            );
            assert_eq!(button["style"], "primary");
        }

        #[test]
        fn keeps_the_button_label_within_slacks_limit_for_long_display_names() {
            let display_name = "x".repeat(63);
            let blocks = build_auth_ephemeral_blocks(
                &display_name,
                "https://connect.example.com/authorize/sca_abc",
                None,
            );
            let button = &blocks[0]["elements"][0];
            let text = button["text"]["text"].as_str().expect("text string");
            assert_eq!(text, "Sign in");
            assert!(text.len() <= 75);
        }

        #[test]
        fn prepends_a_section_with_the_device_user_code_when_one_is_provided() {
            let blocks = build_auth_ephemeral_blocks(
                "Notion",
                "https://connect.example.com/authorize/sca_abc",
                Some("OTB-DGO"),
            );
            assert_eq!(blocks.len(), 2);
            let section = &blocks[0];
            assert_eq!(section["type"], "section");
            assert_eq!(section["text"]["text"], "Use code `OTB-DGO` when prompted.");
            assert_eq!(blocks[1]["type"], "actions");
        }
    }
}
