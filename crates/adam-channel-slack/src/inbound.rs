//! Inbound Slack event → harness shaping (`public/channels/slack/inbound.ts`).
//!
//! The channel calls these helpers on inbound Slack message events before handing them to the
//! runtime:
//!
//! 1. [`slack_message_from_webhook_payload`] converts the shared chat-adapter webhook payload
//!    into a channel-owned [`SlackMessage`]. The legacy [`parse_app_mention_event`] and
//!    [`parse_direct_message_event`] helpers keep their raw-envelope behavior for direct unit
//!    coverage.
//! 2. The channel renders the actor, message, channel, and thread as one attributed model message
//!    so speaker identity cannot drift away from the content it describes.

use adam_protocol::{JsonObject, JsonValue};

use crate::chat_adapter_slack::webhook::{
    SlackFile, SlackFileKind, SlackMessagePayload, SlackWebhookPayload,
};
use crate::inbound_content::{resolve_slack_inbound_markdown, resolve_slack_inbound_mrkdwn};

/// Author metadata for an inbound Slack message (`SlackAuthor`). Channel-owned shape; does not
/// depend on any chat SDK `Author` interface.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackAuthor {
    pub user_id: String,
    pub user_name: Option<String>,
    pub full_name: Option<String>,
    pub is_bot: bool,
    pub is_me: bool,
}

/// Inbound Slack file attachment (`SlackAttachment`). The channel reads only `type` (here
/// [`Self::kind`]), `url`, `name`, `mimeType`, and `size`. The full Slack file object stays
/// available on [`SlackMessage::raw`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlackAttachment {
    pub id: String,
    pub kind: SlackFileKind,
    pub url: Option<String>,
    pub name: Option<String>,
    pub mime_type: Option<String>,
    pub size: Option<u64>,
}

/// Channel-owned representation of one inbound Slack message (`SlackMessage`).
///
/// Returned for the triggering Slack event. Replaces the chat SDK `Message` type in the public
/// callback surface (e.g. `onAppMention(ctx, message)`).
#[derive(Clone, PartialEq)]
pub struct SlackMessage {
    /// The message body (mrkdwn). Usually the top-level Slack `text`; when that is empty or a
    /// short fallback, derived from Block Kit blocks and legacy attachments on the raw event.
    pub text: String,
    /// [`Self::text`] re-rendered as GFM markdown for the agent.
    pub markdown: String,
    /// Slack message ts.
    pub ts: String,
    /// Thread parent ts (root). Equals [`Self::ts`] for non-thread events.
    pub thread_ts: String,
    /// Slack channel id.
    pub channel_id: String,
    /// Slack team id, when the envelope carried one.
    pub team_id: Option<String>,
    /// Workspace whose app installation received this message, when reported by Slack.
    pub installation_team_id: Option<String>,
    /// Author of the message. `None` for system events.
    pub author: Option<SlackAuthor>,
    /// File / image attachments on the inbound message.
    pub attachments: Vec<SlackAttachment>,
    /// Per-message Slack search capability. Copied to default auth, never to model text.
    pub action_token: Option<String>,
    /// Raw inbound event payload from Slack.
    pub raw: JsonObject,
}

impl std::fmt::Debug for SlackMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlackMessage")
            .field("text", &self.text)
            .field("markdown", &self.markdown)
            .field("ts", &self.ts)
            .field("thread_ts", &self.thread_ts)
            .field("channel_id", &self.channel_id)
            .field("team_id", &self.team_id)
            .field("installation_team_id", &self.installation_team_id)
            .field("author", &self.author)
            .field("attachments", &self.attachments)
            .field("action_token_present", &self.action_token.is_some())
            .field("raw", &"[redacted Slack event]")
            .finish()
    }
}

/// One authorization entry on a Slack Events API delivery envelope
/// (`SlackEventCallback["authorizations"]` element type).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackEventAuthorization {
    pub is_bot: Option<bool>,
    pub team_id: Option<String>,
    pub user_id: Option<String>,
}

fn read_authorization(value: &JsonValue) -> Option<SlackEventAuthorization> {
    let object = value.as_object()?;
    Some(SlackEventAuthorization {
        is_bot: object.get("is_bot").and_then(JsonValue::as_bool),
        team_id: object
            .get("team_id")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        user_id: object
            .get("user_id")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

/// Open-ended Slack Events API webhook envelope (`SlackEventCallback` / `SlackEventEnvelope`).
///
/// eve types both the permissive callback envelope handed to the legacy `parse*Event` helpers and
/// the validated envelope handed to `onEvent` as open-ended index-signature interfaces. adam wraps
/// the whole raw JSON object instead and exposes typed accessors for the handful of fields the
/// channel reads directly; the channel keeps [`Self::raw`] around because it also needs to hand
/// the untouched envelope to `onEvent`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SlackEventEnvelope {
    pub raw: JsonObject,
}

impl SlackEventEnvelope {
    /// The inner Slack event object (`envelope.event`). Empty when the envelope carries none.
    pub fn event(&self) -> &JsonObject {
        static EMPTY: std::sync::OnceLock<JsonObject> = std::sync::OnceLock::new();
        self.raw
            .get("event")
            .and_then(JsonValue::as_object)
            .unwrap_or_else(|| EMPTY.get_or_init(JsonObject::new))
    }

    /// The inner event's `type` discriminator (`envelope.event.type`); empty when absent.
    pub fn event_type(&self) -> &str {
        self.event()
            .get("type")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
    }

    /// `envelope.team_id`.
    pub fn team_id(&self) -> Option<&str> {
        self.raw.get("team_id").and_then(JsonValue::as_str)
    }

    /// `envelope.event_id`.
    pub fn event_id(&self) -> Option<&str> {
        self.raw.get("event_id").and_then(JsonValue::as_str)
    }

    /// `envelope.event_time`.
    pub fn event_time(&self) -> Option<i64> {
        self.raw.get("event_time").and_then(JsonValue::as_i64)
    }

    /// `envelope.api_app_id`.
    pub fn api_app_id(&self) -> Option<&str> {
        self.raw.get("api_app_id").and_then(JsonValue::as_str)
    }

    /// `envelope.authorizations`. Empty when the envelope carries none, mirroring eve's
    /// `envelope.authorizations?.find(...)` optional-chained lookups.
    pub fn authorizations(&self) -> Vec<SlackEventAuthorization> {
        self.raw
            .get("authorizations")
            .and_then(JsonValue::as_array)
            .map(|entries| entries.iter().filter_map(read_authorization).collect())
            .unwrap_or_default()
    }

    fn envelope_type_is_event_callback(&self) -> bool {
        self.raw.get("type").and_then(JsonValue::as_str) == Some("event_callback")
    }
}

/// Parses a raw JSON webhook body into an open-ended Slack Events API envelope
/// (`parseSlackEventEnvelope`).
///
/// Returns `Ok(None)` for URL verification, interactivity, and malformed callback payloads.
/// Invalid JSON is returned as an `Err` so the caller can log it once, mirroring eve's `throw`.
pub fn parse_slack_event_envelope(
    body: &str,
) -> Result<Option<SlackEventEnvelope>, serde_json::Error> {
    let envelope: JsonValue = serde_json::from_str(body)?;
    let Some(envelope_object) = envelope.as_object() else {
        return Ok(None);
    };
    if envelope_object.get("type").and_then(JsonValue::as_str) != Some("event_callback") {
        return Ok(None);
    }
    let Some(event) = envelope_object.get("event").and_then(JsonValue::as_object) else {
        return Ok(None);
    };
    let event_type = event.get("type").and_then(JsonValue::as_str).unwrap_or("");
    if event_type.is_empty() {
        return Ok(None);
    }
    Ok(Some(SlackEventEnvelope {
        raw: envelope_object.clone(),
    }))
}

/// Parses a Slack `app_mention` event into a [`SlackMessage`] (`parseAppMentionEvent`).
///
/// Returns `None` when the envelope is not an `app_mention` event or when required fields
/// (channel id, ts) are missing.
pub fn parse_app_mention_event(envelope: &SlackEventEnvelope) -> Option<SlackMessage> {
    if !envelope.envelope_type_is_event_callback() {
        return None;
    }
    let event = envelope.event();
    if event.get("type").and_then(JsonValue::as_str) != Some("app_mention") {
        return None;
    }
    build_slack_message(event, envelope)
}

/// Parses newly posted Slack messages, including other bots (`parseMessageEvent`).
pub fn parse_message_event(envelope: &SlackEventEnvelope) -> Option<SlackMessage> {
    if !envelope.envelope_type_is_event_callback() {
        return None;
    }
    let event = envelope.event();
    if event.get("type").and_then(JsonValue::as_str) != Some("message") {
        return None;
    }
    if event.get("subtype").is_some_and(|value| {
        !matches!(
            value.as_str(),
            Some("" | "bot_message" | "file_share" | "me_message" | "thread_broadcast")
        )
    }) {
        return None;
    }
    build_slack_message(event, envelope)
}

/// Parses a Slack `message` event with `channel_type: "im"` into a [`SlackMessage`]
/// (`parseDirectMessageEvent`).
///
/// Returns `None` when:
/// - the envelope is not an IM `message` event,
/// - required fields (channel id, ts) are missing,
/// - the message carries a system `subtype` (edits, deletes, joins, etc.) other than
///   `file_share` — file uploads are real user messages and must reach the handler with their
///   attachments intact, or
/// - the message was posted by a bot (`bot_id` set) — this prevents the bot's own DM replies from
///   re-triggering the handler.
pub fn parse_direct_message_event(envelope: &SlackEventEnvelope) -> Option<SlackMessage> {
    if !envelope.envelope_type_is_event_callback() {
        return None;
    }
    let event = envelope.event();
    if event.get("type").and_then(JsonValue::as_str) != Some("message") {
        return None;
    }
    if event.get("channel_type").and_then(JsonValue::as_str) != Some("im") {
        return None;
    }
    if !is_human_message(event) {
        return None;
    }
    build_slack_message(event, envelope)
}

/// Returns `true` when the event carries no disqualifying system `subtype` and was not posted by
/// a bot (`isHumanMessage`).
fn is_human_message(event: &JsonObject) -> bool {
    if let Some(subtype) = event.get("subtype").and_then(JsonValue::as_str)
        && !subtype.is_empty()
        && subtype != "file_share"
    {
        return false;
    }
    !event
        .get("bot_id")
        .and_then(JsonValue::as_str)
        .is_some_and(|bot_id| !bot_id.is_empty())
}

/// Returns the bot user id attached to a Slack event authorization (`slackEventBotUserId`).
pub fn slack_event_bot_user_id(envelope: &SlackEventEnvelope) -> Option<String> {
    envelope
        .authorizations()
        .into_iter()
        .find(|entry| entry.is_bot == Some(true) && entry.user_id.is_some())
        .and_then(|entry| entry.user_id)
}

/// Returns the receiving bot user id that is safe to expose in model context
/// (`slackEventReceivingBotUserId`).
///
/// Authorizations explicitly marked as non-bot identify an installer, not the receiving bot. When
/// Slack omits `is_bot`, an `app_mention` can still prove the identity by mentioning the same
/// authorization user id in its text.
pub fn slack_event_receiving_bot_user_id(envelope: &SlackEventEnvelope) -> Option<String> {
    if let Some(bot_user_id) = slack_event_bot_user_id(envelope) {
        return Some(bot_user_id);
    }

    let event = envelope.event();
    let text = event.get("text").and_then(JsonValue::as_str)?;
    if event.get("type").and_then(JsonValue::as_str) != Some("app_mention") {
        return None;
    }

    envelope
        .authorizations()
        .into_iter()
        .find(|entry| {
            entry.is_bot.is_none()
                && entry
                    .user_id
                    .as_deref()
                    .is_some_and(|user_id| text.contains(&format!("<@{user_id}>")))
        })
        .and_then(|entry| entry.user_id)
}

/// Returns the workspace whose app installation authorized this event
/// (`slackEventInstallationTeamId`).
pub fn slack_event_installation_team_id(envelope: &SlackEventEnvelope) -> Option<String> {
    let authorizations = envelope.authorizations();
    if let Some(bot_team_id) = authorizations
        .iter()
        .find(|entry| entry.is_bot == Some(true) && entry.team_id.is_some())
        .and_then(|entry| entry.team_id.clone())
    {
        return Some(bot_team_id);
    }
    // Slack documents `app_mention`, which requires a bot user, with `is_bot: false`. The flag
    // describes this authorization, not whether the app installation has a bot, so its team id
    // remains valid token context. See https://docs.slack.dev/reference/events/app_mention.
    authorizations
        .into_iter()
        .find(|entry| entry.team_id.is_some())
        .and_then(|entry| entry.team_id)
}

/// Converts the shared chat-adapter webhook payload into a channel-owned [`SlackMessage`]
/// (`slackMessageFromWebhookPayload`).
///
/// Accepts the [`SlackWebhookPayload::AppMention`] and [`SlackWebhookPayload::DirectMessage`]
/// variants; any other variant returns `None` (eve's signature restricts the input type to the
/// union of the two message payloads, which Rust's enum cannot express directly).
pub fn slack_message_from_webhook_payload(payload: &SlackWebhookPayload) -> Option<SlackMessage> {
    match payload {
        SlackWebhookPayload::AppMention(inner) => build_message_from_payload(inner, false),
        SlackWebhookPayload::DirectMessage(inner) => build_message_from_payload(inner, true),
        _ => None,
    }
}

fn build_message_from_payload(
    payload: &SlackMessagePayload,
    is_direct_message: bool,
) -> Option<SlackMessage> {
    if is_direct_message {
        if payload
            .raw
            .get("subtype")
            .is_some_and(|value| !value.is_string())
        {
            return None;
        }
        if let Some(subtype) = payload.subtype.as_deref()
            && !subtype.is_empty()
            && subtype != "file_share"
        {
            return None;
        }
        if payload
            .bot_id
            .as_deref()
            .is_some_and(|bot_id| !bot_id.is_empty())
        {
            return None;
        }
    }

    if payload.channel_id.is_empty() || payload.ts.is_empty() {
        return None;
    }
    let text = resolve_slack_inbound_mrkdwn(&payload.text, &payload.raw);
    // This shared payload contains only the event; the verified route supplies its envelope
    // installation metadata before passing the message to application/default handlers.
    Some(SlackMessage {
        markdown: resolve_slack_inbound_markdown(&payload.text, &payload.raw),
        text,
        ts: payload.ts.clone(),
        thread_ts: payload.thread_ts.clone(),
        channel_id: payload.channel_id.clone(),
        team_id: payload.team_id.clone(),
        installation_team_id: None,
        author: parse_payload_author(payload),
        attachments: parse_payload_attachments(&payload.files),
        action_token: read_action_token(&payload.raw),
        raw: payload.raw.clone(),
    })
}

fn build_slack_message(event: &JsonObject, envelope: &SlackEventEnvelope) -> Option<SlackMessage> {
    let channel_id = event
        .get("channel")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let ts = event
        .get("ts")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    if channel_id.is_empty() || ts.is_empty() {
        return None;
    }

    let top_level_text = event
        .get("text")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let text = resolve_slack_inbound_mrkdwn(top_level_text, event);
    let thread_ts = event
        .get("thread_ts")
        .and_then(JsonValue::as_str)
        .unwrap_or(ts);
    let team_id = envelope.team_id().map(str::to_string);

    Some(SlackMessage {
        markdown: resolve_slack_inbound_markdown(top_level_text, event),
        text,
        ts: ts.to_string(),
        thread_ts: thread_ts.to_string(),
        channel_id: channel_id.to_string(),
        team_id,
        installation_team_id: slack_event_installation_team_id(envelope),
        author: parse_author(event),
        attachments: parse_attachments(event.get("files")),
        action_token: read_action_token(event),
        raw: event.clone(),
    })
}

fn read_action_token(event: &JsonObject) -> Option<String> {
    let nested = event
        .get("assistant_thread")
        .and_then(JsonValue::as_object)
        .and_then(|thread| thread.get("action_token"));
    [event.get("action_token"), nested]
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_str)
        .map(str::trim)
        .find(|token| !token.is_empty())
        .map(str::to_string)
}

fn parse_author(event: &JsonObject) -> Option<SlackAuthor> {
    let user_id = event
        .get("user")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    if user_id.is_empty() {
        return None;
    }
    Some(SlackAuthor {
        user_id: user_id.to_string(),
        user_name: event
            .get("username")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        full_name: None,
        is_bot: event
            .get("bot_id")
            .and_then(JsonValue::as_str)
            .is_some_and(|bot_id| !bot_id.is_empty()),
        is_me: false,
    })
}

fn parse_attachments(files: Option<&JsonValue>) -> Vec<SlackAttachment> {
    files
        .and_then(JsonValue::as_array)
        .map(|files| {
            files
                .iter()
                .filter_map(JsonValue::as_object)
                .map(to_attachment)
                .collect()
        })
        .unwrap_or_default()
}

fn to_attachment(file: &JsonObject) -> SlackAttachment {
    let mime_type = file
        .get("mimetype")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let url = file
        .get("url_private")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    SlackAttachment {
        id: file
            .get("id")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string(),
        kind: SlackFileKind::from_mime_type(mime_type.as_deref()),
        url,
        name: file
            .get("name")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        mime_type,
        size: file.get("size").and_then(JsonValue::as_u64),
    }
}

fn to_payload_attachment(file: &SlackFile) -> SlackAttachment {
    SlackAttachment {
        id: file.id.clone(),
        kind: file.kind,
        url: file.url.clone(),
        name: file.name.clone(),
        mime_type: file.mime_type.clone(),
        size: file.size,
    }
}

fn parse_payload_author(payload: &SlackMessagePayload) -> Option<SlackAuthor> {
    let user_id = payload.user_id.as_deref()?;
    if user_id.is_empty() {
        return None;
    }
    let raw = &payload.raw;
    Some(SlackAuthor {
        user_id: user_id.to_string(),
        user_name: raw
            .get("username")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        full_name: None,
        is_bot: raw
            .get("bot_id")
            .and_then(JsonValue::as_str)
            .is_some_and(|bot_id| !bot_id.is_empty()),
        is_me: false,
    })
}

fn parse_payload_attachments(files: &[SlackFile]) -> Vec<SlackAttachment> {
    files.iter().map(to_payload_attachment).collect()
}

/// Verified inbound identity used to attribute a model-visible Slack message
/// (`SlackInboundContext`).
///
/// Channel-owned shape so the helper does not depend on the inbound [`SlackMessage`] and is
/// therefore trivially testable in isolation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SlackInboundContext {
    pub bot_user_id: Option<String>,
    pub user_id: String,
    pub user_name: Option<String>,
    pub full_name: Option<String>,
    pub channel_id: String,
    pub is_mentioned: Option<bool>,
    pub thread_ts: String,
    pub team_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chat_adapter_slack::webhook::{SlackWebhookParseOptions, parse_slack_webhook_body};
    use serde_json::json;

    fn envelope(value: serde_json::Value) -> SlackEventEnvelope {
        SlackEventEnvelope {
            raw: value.as_object().expect("object").clone(),
        }
    }

    mod parse_slack_event_envelope_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn preserves_an_arbitrary_events_api_payload_and_its_delivery_envelope() {
            let body = json!({
                "api_app_id": "A01",
                "event": {
                    "item": {"channel": "C01", "ts": "1700000000.000100", "type": "message"},
                    "reaction": "eyes",
                    "type": "reaction_added",
                    "user": "U01",
                },
                "event_id": "Ev01",
                "event_time": 1_700_000_000,
                "team_id": "T01",
                "type": "event_callback",
            })
            .to_string();

            let envelope = parse_slack_event_envelope(&body).unwrap().unwrap();
            assert_eq!(envelope.api_app_id(), Some("A01"));
            assert_eq!(envelope.event_id(), Some("Ev01"));
            assert_eq!(envelope.event_time(), Some(1_700_000_000));
            assert_eq!(envelope.team_id(), Some("T01"));
            assert_eq!(
                JsonValue::Object(envelope.event().clone()),
                json!({
                    "item": {"channel": "C01", "ts": "1700000000.000100", "type": "message"},
                    "reaction": "eyes",
                    "type": "reaction_added",
                    "user": "U01",
                })
            );
        }

        #[test]
        fn returns_none_for_non_event_callbacks_and_missing_event_types() {
            assert!(
                parse_slack_event_envelope(
                    &json!({"challenge": "abc", "type": "url_verification"}).to_string()
                )
                .unwrap()
                .is_none()
            );
            assert!(
                parse_slack_event_envelope(
                    &json!({"event": {"user": "U01"}, "type": "event_callback"}).to_string()
                )
                .unwrap()
                .is_none()
            );
        }

        #[test]
        fn errs_for_invalid_json() {
            assert!(parse_slack_event_envelope("not-json").is_err());
        }
    }

    mod slack_event_installation_team_id_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        fn authorizations_envelope(authorizations: serde_json::Value) -> SlackEventEnvelope {
            envelope(json!({"type": "event_callback", "authorizations": authorizations}))
        }

        #[test]
        fn full_envelope_message_parsers_retain_installation_separately_from_event_team() {
            for (kind, channel_type) in [
                ("app_mention", "channel"),
                ("message", "channel"),
                ("message", "im"),
            ] {
                let env = envelope(
                    json!({"type":"event_callback","team_id":"T_EVENT","authorizations":[{"is_bot":true,"team_id":"T_INSTALL"}],"event":{"type":kind,"channel_type":channel_type,"channel":"C01","ts":"1.0","text":"hello","user":"U01"}}),
                );
                let message = if kind == "app_mention" {
                    parse_app_mention_event(&env)
                } else if channel_type == "im" {
                    parse_direct_message_event(&env)
                } else {
                    parse_message_event(&env)
                }
                .unwrap();
                assert_eq!(message.team_id.as_deref(), Some("T_EVENT"));
                assert_eq!(message.installation_team_id.as_deref(), Some("T_INSTALL"));
            }
        }

        #[test]
        fn prefers_the_bot_installation_over_other_authorizations() {
            let env = authorizations_envelope(json!([
                {"is_bot": false, "team_id": "T_USER", "user_id": "U1"},
                {"is_bot": true, "team_id": "T_BOT", "user_id": "U_BOT"},
            ]));
            assert_eq!(
                slack_event_installation_team_id(&env),
                Some("T_BOT".to_string())
            );
        }

        #[test]
        fn falls_back_to_an_authorization_that_omits_is_bot() {
            let env = authorizations_envelope(json!([{"team_id": "T_UNKNOWN"}]));
            assert_eq!(
                slack_event_installation_team_id(&env),
                Some("T_UNKNOWN".to_string())
            );
        }

        #[test]
        fn accepts_an_is_bot_false_authorization_for_a_bot_app_mention() {
            let env =
                authorizations_envelope(json!([{"is_bot": false, "team_id": "T_INSTALLATION"}]));
            assert_eq!(
                slack_event_installation_team_id(&env),
                Some("T_INSTALLATION".to_string())
            );
        }
    }

    mod slack_event_receiving_bot_user_id_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn accepts_an_unflagged_authorization_only_when_the_app_mention_names_the_same_user() {
            let env = envelope(json!({
                "type": "event_callback",
                "authorizations": [{"user_id": "U_BOT"}],
                "event": {"text": "<@U_BOT> investigate", "type": "app_mention"},
            }));
            assert_eq!(
                slack_event_receiving_bot_user_id(&env),
                Some("U_BOT".to_string())
            );

            let env = envelope(json!({
                "type": "event_callback",
                "authorizations": [{"is_bot": false, "user_id": "U_INSTALLER"}],
                "event": {"text": "<@U_INSTALLER> and <@U_BOT>", "type": "app_mention"},
            }));
            assert_eq!(slack_event_receiving_bot_user_id(&env), None);
        }
    }

    mod parse_app_mention_event_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn extracts_only_the_first_nonblank_current_message_action_token() {
            for (fields, expected) in [
                (json!({"action_token":" top "}), Some("top")),
                (
                    json!({"assistant_thread":{"action_token":" nested "}}),
                    Some("nested"),
                ),
                (
                    json!({"action_token":"first","assistant_thread":{"action_token":"second"}}),
                    Some("first"),
                ),
                (
                    json!({"action_token":" \t","assistant_thread":{"action_token":"fallback"}}),
                    Some("fallback"),
                ),
                (
                    json!({"action_token":42,"assistant_thread":{"action_token":"typed"}}),
                    Some("typed"),
                ),
                (json!({}), None),
                (
                    json!({"action_token":" \t\n","assistant_thread":{"action_token":false}}),
                    None,
                ),
            ] {
                for kind in ["app_mention", "message"] {
                    let mut event = json!({"type":kind,"channel_type":"im","channel":"C01","ts":"1.0","user":"U01","text":"hello"});
                    event
                        .as_object_mut()
                        .unwrap()
                        .extend(fields.as_object().unwrap().clone());
                    let body = json!({"type":"event_callback","team_id":"T01","event":event});
                    let legacy = if kind == "app_mention" {
                        parse_app_mention_event(&envelope(body.clone()))
                    } else {
                        parse_direct_message_event(&envelope(body.clone()))
                    }
                    .unwrap();
                    let payload = parse_slack_webhook_body(
                        &body.to_string(),
                        &SlackWebhookParseOptions::default(),
                    )
                    .unwrap();
                    let shared = slack_message_from_webhook_payload(&payload).unwrap();
                    assert_eq!(legacy.action_token.as_deref(), expected);
                    assert_eq!(shared.action_token.as_deref(), expected);
                }
            }
        }

        #[test]
        fn message_debug_redacts_action_token_and_its_raw_carrier() {
            let token = "synthetic-private-action-token";
            let message = parse_app_mention_event(&envelope(json!({
                "type":"event_callback", "event":{"type":"app_mention","channel":"C01","ts":"1.0","user":"U01","text":"hello","action_token":token},
            }))).unwrap();
            let debug = format!("{message:?}");
            assert!(!debug.contains(token));
            assert!(debug.contains("action_token_present: true"));
        }

        #[test]
        fn returns_a_slack_message_with_mrkdwn_re_rendered_as_gfm() {
            let env = envelope(json!({
                "type": "event_callback",
                "team_id": "T01",
                "event": {
                    "type": "app_mention",
                    "user": "U01",
                    "text": "Hello <@U02> see <https://example.com|the docs>",
                    "channel": "C01",
                    "ts": "1700000000.000100",
                },
            }));
            let message = parse_app_mention_event(&env).unwrap();
            assert_eq!(message.channel_id, "C01");
            assert_eq!(message.thread_ts, "1700000000.000100");
            assert_eq!(message.team_id, Some("T01".to_string()));
            assert_eq!(
                message.author,
                Some(SlackAuthor {
                    user_id: "U01".to_string(),
                    user_name: None,
                    full_name: None,
                    is_bot: false,
                    is_me: false,
                })
            );
            assert_eq!(
                message.markdown,
                "Hello @U02 see [the docs](https://example.com)"
            );
        }

        #[test]
        fn returns_none_for_non_app_mention_events() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {"type": "message", "channel": "C01", "ts": "1.0"},
            }));
            assert!(parse_app_mention_event(&env).is_none());
        }

        #[test]
        fn returns_none_when_channel_or_ts_is_missing() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {"type": "app_mention", "user": "U01"},
            }));
            assert!(parse_app_mention_event(&env).is_none());
        }

        #[test]
        fn uses_thread_ts_when_present_falls_back_to_ts() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "app_mention",
                    "user": "U01",
                    "text": "hi",
                    "channel": "C01",
                    "ts": "1700000000.000200",
                    "thread_ts": "1700000000.000100",
                },
            }));
            let reply = parse_app_mention_event(&env).unwrap();
            assert_eq!(reply.thread_ts, "1700000000.000100");
            assert_eq!(reply.ts, "1700000000.000200");
        }

        #[test]
        fn flags_bot_authors_via_bot_id() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "app_mention",
                    "user": "U_BOT",
                    "bot_id": "B01",
                    "text": "hi",
                    "channel": "C01",
                    "ts": "1.0",
                },
            }));
            let message = parse_app_mention_event(&env).unwrap();
            assert!(message.author.unwrap().is_bot);
        }

        #[test]
        fn collects_file_attachments_with_inferred_type() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "app_mention",
                    "user": "U01",
                    "text": "see this",
                    "channel": "C01",
                    "ts": "1.0",
                    "files": [{
                        "id": "F1",
                        "name": "chart.png",
                        "mimetype": "image/png",
                        "url_private": "https://files.slack.com/a/chart.png",
                        "size": 1024,
                    }],
                },
            }));
            let message = parse_app_mention_event(&env).unwrap();
            assert_eq!(message.attachments.len(), 1);
            assert_eq!(
                message.attachments[0],
                SlackAttachment {
                    id: "F1".to_string(),
                    kind: SlackFileKind::Image,
                    url: Some("https://files.slack.com/a/chart.png".to_string()),
                    name: Some("chart.png".to_string()),
                    mime_type: Some("image/png".to_string()),
                    size: Some(1024),
                }
            );
        }
    }

    mod parse_message_event_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn accepts_only_posted_message_subtypes_for_on_message() {
            for subtype in [
                None,
                Some(""),
                Some("bot_message"),
                Some("file_share"),
                Some("me_message"),
                Some("thread_broadcast"),
            ] {
                let mut raw = json!({
                    "type":"event_callback", "event": {
                        "type":"message", "channel":"C01", "ts":"2.0",
                        "bot_id":"B_OTHER", "user":"U_BOT", "text":"posted",
                    },
                });
                if let Some(subtype) = subtype {
                    raw["event"]["subtype"] = json!(subtype);
                }
                let message = parse_message_event(&envelope(raw)).expect("posted message");
                assert!(message.author.unwrap().is_bot);
                assert_eq!(message.text, "posted");
            }
            for subtype in [
                "message_changed",
                "message_deleted",
                "channel_join",
                "channel_leave",
                "channel_topic",
                "channel_name",
                "pinned_item",
                "reply_broadcast",
                "future_system_event",
            ] {
                let raw = json!({
                    "type":"event_callback", "event": {
                        "type":"message", "subtype":subtype, "channel":"C01",
                        "ts":"2.0", "user":"U01", "text":"not a new post",
                    },
                });
                assert!(parse_message_event(&envelope(raw)).is_none(), "{subtype}");
            }
            for subtype in [json!(null), json!(42), json!(false), json!([]), json!({})] {
                let raw = json!({"type":"event_callback","event":{
                    "type":"message","subtype":subtype,"channel":"C01","ts":"2.0","text":"invalid",
                }});
                assert!(parse_message_event(&envelope(raw)).is_none());
            }
        }
    }

    mod parse_direct_message_event_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn returns_a_slack_message_for_a_plain_im_message_event() {
            let env = envelope(json!({
                "type": "event_callback",
                "team_id": "T01",
                "event": {
                    "type": "message",
                    "channel_type": "im",
                    "user": "U01",
                    "text": "hello bot",
                    "channel": "D01",
                    "ts": "1700000000.000100",
                },
            }));
            let message = parse_direct_message_event(&env).unwrap();
            assert_eq!(message.channel_id, "D01");
            assert_eq!(message.thread_ts, "1700000000.000100");
            assert_eq!(message.author.unwrap().user_id, "U01");
            assert_eq!(message.markdown, "hello bot");
        }

        #[test]
        fn returns_none_for_app_mention_events() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "app_mention",
                    "user": "U01",
                    "text": "hi",
                    "channel": "C01",
                    "ts": "1.0",
                },
            }));
            assert!(parse_direct_message_event(&env).is_none());
        }

        #[test]
        fn returns_none_for_non_im_message_events_channel_posts() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "channel_type": "channel",
                    "user": "U01",
                    "text": "hi",
                    "channel": "C01",
                    "ts": "1.0",
                },
            }));
            assert!(parse_direct_message_event(&env).is_none());
        }

        #[test]
        fn filters_out_messages_with_a_subtype_edits_deletes_joins() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "channel_type": "im",
                    "subtype": "message_changed",
                    "user": "U01",
                    "text": "edited",
                    "channel": "D01",
                    "ts": "1.0",
                },
            }));
            assert!(parse_direct_message_event(&env).is_none());
        }

        #[test]
        fn allows_file_share_messages_through_with_their_attachments() {
            let env = envelope(json!({
                "type": "event_callback",
                "team_id": "T01",
                "event": {
                    "type": "message",
                    "channel_type": "im",
                    "subtype": "file_share",
                    "user": "U01",
                    "text": "here is a file",
                    "channel": "D01",
                    "ts": "1700000000.000100",
                    "files": [{
                        "id": "F01",
                        "mimetype": "image/png",
                        "url_private": "https://files.slack.com/F01/diagram.png",
                        "name": "diagram.png",
                        "size": 2048,
                    }],
                },
            }));
            let result = parse_direct_message_event(&env).unwrap();
            assert_eq!(result.markdown, "here is a file");
            assert_eq!(result.attachments.len(), 1);
            assert_eq!(result.attachments[0].kind, SlackFileKind::Image);
            assert_eq!(
                result.attachments[0].url,
                Some("https://files.slack.com/F01/diagram.png".to_string())
            );
        }

        #[test]
        fn filters_out_bot_authored_file_share_messages_to_prevent_self_loops() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "channel_type": "im",
                    "subtype": "file_share",
                    "bot_id": "B01",
                    "user": "U_BOT",
                    "channel": "D01",
                    "ts": "1.0",
                    "files": [{"id": "F01", "mimetype": "image/png", "url_private": "https://x/y.png"}],
                },
            }));
            assert!(parse_direct_message_event(&env).is_none());
        }

        #[test]
        fn filters_out_bot_authored_messages_to_prevent_self_loops() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "channel_type": "im",
                    "bot_id": "B01",
                    "user": "U_BOT",
                    "text": "from the bot",
                    "channel": "D01",
                    "ts": "1.0",
                },
            }));
            assert!(parse_direct_message_event(&env).is_none());
        }

        #[test]
        fn uses_thread_ts_when_the_dm_was_posted_in_a_thread_reply() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "channel_type": "im",
                    "user": "U01",
                    "text": "follow up",
                    "channel": "D01",
                    "ts": "1700000000.000200",
                    "thread_ts": "1700000000.000100",
                },
            }));
            let result = parse_direct_message_event(&env).unwrap();
            assert_eq!(result.ts, "1700000000.000200");
            assert_eq!(result.thread_ts, "1700000000.000100");
        }

        #[test]
        fn returns_none_when_channel_or_ts_is_missing() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {"type": "message", "channel_type": "im", "user": "U01"},
            }));
            assert!(parse_direct_message_event(&env).is_none());
        }

        #[test]
        fn builds_the_eve_message_from_the_shared_slack_webhook_payload() {
            let body = json!({
                "type": "event_callback",
                "team_id": "T01",
                "event": {
                    "type": "message",
                    "channel_type": "im",
                    "subtype": "file_share",
                    "user": "U01",
                    "text": "here is a file",
                    "channel": "D01",
                    "ts": "1700000000.000100",
                    "files": [{
                        "id": "F01",
                        "mimetype": "image/png",
                        "url_private": "https://files.slack.com/F01/diagram.png",
                        "name": "diagram.png",
                        "size": 2048,
                    }],
                },
            })
            .to_string();
            let payload =
                parse_slack_webhook_body(&body, &SlackWebhookParseOptions::default()).unwrap();
            assert!(matches!(payload, SlackWebhookPayload::DirectMessage(_)));

            let message = slack_message_from_webhook_payload(&payload).unwrap();
            assert_eq!(message.channel_id, "D01");
            assert_eq!(
                message.attachments,
                vec![SlackAttachment {
                    id: "F01".to_string(),
                    kind: SlackFileKind::Image,
                    url: Some("https://files.slack.com/F01/diagram.png".to_string()),
                    name: Some("diagram.png".to_string()),
                    mime_type: Some("image/png".to_string()),
                    size: Some(2048),
                }]
            );
        }

        #[test]
        fn includes_an_app_mentions_shared_message_attachment() {
            for shared_message_flag in ["is_share", "is_msg_unfurl", "is_reply_unfurl"] {
                let body = json!({
                    "type": "event_callback",
                    "team_id": "T01",
                    "event": {
                        "type": "app_mention",
                        "user": "U01",
                        "text": "<@U123> :eyes:",
                        "channel": "C01",
                        "ts": "1700000000.000200",
                        "attachments": [{
                            shared_message_flag: true,
                            "text": "Ship it",
                            "from_url": "https://example.slack.com/archives/C02/p1700000000000100",
                        }],
                    },
                })
                .to_string();
                let payload =
                    parse_slack_webhook_body(&body, &SlackWebhookParseOptions::default()).unwrap();
                assert!(matches!(payload, SlackWebhookPayload::AppMention(_)));

                let message = slack_message_from_webhook_payload(&payload).unwrap();
                assert_eq!(message.text, "<@U123> :eyes:\nShip it");
                assert!(message.markdown.contains("Ship it"));
            }
        }
    }

    mod block_kit_inbound_markdown_tests {
        use super::*;
        use pretty_assertions::assert_eq;

        #[test]
        fn extracts_section_and_field_text_when_top_level_text_is_empty() {
            let env = envelope(json!({
                "type": "event_callback",
                "team_id": "T01",
                "event": {
                    "type": "message",
                    "user": "U01",
                    "text": "",
                    "channel": "C01",
                    "ts": "1234567890.123456",
                    "blocks": [
                        {"type": "section", "text": {"type": "mrkdwn", "text": "*Alert:* Service latency is high"}},
                        {"type": "section", "fields": [
                            {"type": "mrkdwn", "text": "Status: Firing"},
                            {"type": "mrkdwn", "text": "Region: us-east-1"},
                        ]},
                    ],
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert_ne!(message.text, "");
            assert!(message.markdown.contains("Alert"));
            assert!(message.markdown.contains("Service latency is high"));
            assert!(message.markdown.contains("Status: Firing"));
            assert!(message.markdown.contains("Region: us-east-1"));
        }

        #[test]
        fn extracts_legacy_attachment_title_text_and_fields_when_top_level_text_is_empty() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "user": "U01",
                    "text": "",
                    "channel": "C01",
                    "ts": "1234567890.123457",
                    "attachments": [{
                        "title": "Deploy failed",
                        "text": "The production deploy did not finish.",
                        "fields": [
                            {"title": "Service", "value": "api", "short": true},
                            {"title": "Commit", "value": "abc123", "short": true},
                        ],
                        "footer": "CI Bot",
                    }],
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert!(message.markdown.contains("Deploy failed"));
            assert!(
                message
                    .markdown
                    .contains("The production deploy did not finish.")
            );
            assert!(message.markdown.contains("Service"));
            assert!(message.markdown.contains("api"));
            assert!(message.markdown.contains("CI Bot"));
        }

        #[test]
        fn keeps_plain_top_level_text_when_there_are_no_blocks_or_attachments() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "user": "U01",
                    "text": "hello bot",
                    "channel": "C01",
                    "ts": "1234567890.123458",
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert_eq!(message.text, "hello bot");
            assert_eq!(message.markdown, "hello bot");
        }

        #[test]
        fn does_not_duplicate_markdown_when_rich_text_mirrors_top_level_text() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "user": "U01",
                    "text": "Status update",
                    "channel": "C01",
                    "ts": "1234567890.123459",
                    "blocks": [{
                        "type": "rich_text",
                        "elements": [{
                            "type": "rich_text_section",
                            "elements": [{"type": "text", "text": "Status update"}],
                        }],
                    }],
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert_eq!(message.markdown, "Status update");
        }

        #[test]
        fn converts_rich_text_mentions_to_gfm_in_the_extracted_markdown() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "bot_id": "B01",
                    "text": "",
                    "channel": "C01",
                    "ts": "1234567890.123462",
                    "blocks": [{
                        "type": "rich_text",
                        "elements": [{
                            "type": "rich_text_section",
                            "elements": [
                                {"type": "text", "text": "cc "},
                                {"type": "user", "user_id": "U123"},
                                {"type": "text", "text": " "},
                                {"type": "broadcast", "range": "here"},
                            ],
                        }],
                    }],
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert_eq!(message.markdown, "cc @U123 @here");
        }

        #[test]
        fn converts_rich_text_links_to_gfm_in_the_extracted_markdown() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "bot_id": "B01",
                    "text": "",
                    "channel": "C01",
                    "ts": "1234567890.123463",
                    "blocks": [{
                        "type": "rich_text",
                        "elements": [{
                            "type": "rich_text_section",
                            "elements": [{
                                "type": "link",
                                "text": "incident dashboard",
                                "url": "https://example.com/incident",
                            }],
                        }],
                    }],
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert_eq!(
                message.markdown,
                "[incident dashboard](https://example.com/incident)"
            );
        }

        #[test]
        fn prefers_block_content_over_a_short_fallback_text_field() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "user": "U01",
                    "text": "Alert",
                    "channel": "C01",
                    "ts": "1234567890.123460",
                    "blocks": [
                        {"type": "section", "text": {"type": "mrkdwn", "text": "*Alert:* Service latency is high in us-east-1"}},
                        {"type": "section", "fields": [{"type": "mrkdwn", "text": "Status: Firing"}]},
                    ],
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert!(
                message
                    .markdown
                    .contains("Service latency is high in us-east-1")
            );
            assert!(message.markdown.contains("Status: Firing"));
        }

        #[test]
        fn includes_action_block_button_labels_as_bracketed_controls() {
            let env = envelope(json!({
                "type": "event_callback",
                "event": {
                    "type": "message",
                    "user": "U01",
                    "text": "",
                    "channel": "C01",
                    "ts": "1234567890.123461",
                    "blocks": [
                        {"type": "section", "text": {"type": "mrkdwn", "text": "Approve this deploy?"}},
                        {"type": "actions", "elements": [
                            {"type": "button", "text": {"type": "plain_text", "text": "Approve"}, "action_id": "approve"},
                            {"type": "button", "text": {"type": "plain_text", "text": "Reject"}, "action_id": "reject"},
                        ]},
                    ],
                },
            }));
            let message = parse_message_event(&env).unwrap();
            assert!(message.markdown.contains("Approve this deploy?"));
            assert!(message.markdown.contains("[Approve] [Reject]"));
        }
    }
}
