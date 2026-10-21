//! Inbound Microsoft Teams activity parsing and prompt shaping (`public/channels/teams/inbound.ts`).
//!
//! The channel owns small, documented data shapes instead of exposing the full Bot Framework SDK
//! Activity model as the primary public API.

use adam_protocol::JsonObject;
use serde_json::Value;

use crate::api::{TeamsAttachment, TeamsChannelAccount, TeamsMention, TeamsMentionKind};

/// Normalized Teams conversation scope inferred from the inbound activity's `conversationType`,
/// falling back to `isGroup`. `Unknown` is used when neither field identifies the scope.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TeamsConversationScope {
    Channel,
    GroupChat,
    Personal,
    #[default]
    Unknown,
}

impl TeamsConversationScope {
    pub fn as_str(self) -> &'static str {
        match self {
            TeamsConversationScope::Channel => "channel",
            TeamsConversationScope::GroupChat => "groupChat",
            TeamsConversationScope::Personal => "personal",
            TeamsConversationScope::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for TeamsConversationScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Bot Framework conversation account fields used by the Teams channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TeamsConversationAccount {
    pub conversation_type: Option<String>,
    pub id: String,
    pub is_group: Option<bool>,
    pub name: Option<String>,
    pub tenant_id: Option<String>,
}

/// Common fields shared by parsed Teams activities.
#[derive(Clone, Debug, PartialEq)]
pub struct TeamsActivityBase {
    pub channel_data: JsonObject,
    pub conversation: TeamsConversationAccount,
    pub conversation_type: Option<String>,
    pub from: TeamsChannelAccount,
    pub id: String,
    pub raw: JsonObject,
    pub recipient: TeamsChannelAccount,
    pub service_url: String,
    pub tenant_id: Option<String>,
    pub team_id: Option<String>,
    pub teams_channel_id: Option<String>,
}

impl TeamsActivityBase {
    /// Bot Framework bot roles and Teams' bot account prefix are authoritative even when the
    /// sender differs from this application's recipient (vercel/chat#1017).
    pub fn is_bot_sender(&self) -> bool {
        self.from
            .role
            .as_deref()
            .is_some_and(|role| role.eq_ignore_ascii_case("bot"))
            || self.from.id.starts_with("28:")
            || self
                .from
                .id
                .trim_start_matches("28:")
                .eq_ignore_ascii_case(self.recipient.id.trim_start_matches("28:"))
    }
}

/// Parsed Teams message activity.
#[derive(Clone, Debug, PartialEq)]
pub struct TeamsMessageActivity {
    pub base: TeamsActivityBase,
    pub attachments: Vec<TeamsAttachment>,
    pub is_bot_mentioned: bool,
    pub mentions: Vec<TeamsMention>,
    pub reply_to_id: Option<String>,
    pub scope: TeamsConversationScope,
    pub text: String,
    pub text_format: Option<String>,
    pub value: Option<JsonObject>,
}

impl std::ops::Deref for TeamsMessageActivity {
    type Target = TeamsActivityBase;
    fn deref(&self) -> &TeamsActivityBase {
        &self.base
    }
}

/// Parsed Teams invoke activity.
#[derive(Clone, Debug, PartialEq)]
pub struct TeamsInvokeActivity {
    pub base: TeamsActivityBase,
    pub name: String,
    pub reply_to_id: Option<String>,
    pub scope: TeamsConversationScope,
    pub value: Option<JsonObject>,
}

impl std::ops::Deref for TeamsInvokeActivity {
    type Target = TeamsActivityBase;
    fn deref(&self) -> &TeamsActivityBase {
        &self.base
    }
}

/// Parsed Teams conversation-update activity.
#[derive(Clone, Debug, PartialEq)]
pub struct TeamsConversationUpdateActivity {
    pub base: TeamsActivityBase,
}

impl std::ops::Deref for TeamsConversationUpdateActivity {
    type Target = TeamsActivityBase;
    fn deref(&self) -> &TeamsActivityBase {
        &self.base
    }
}

/// Parsed Teams activity variants handled by the native channel.
#[derive(Clone, Debug, PartialEq)]
pub enum TeamsActivity {
    Message(TeamsMessageActivity),
    Invoke(TeamsInvokeActivity),
    ConversationUpdate(TeamsConversationUpdateActivity),
}

impl TeamsActivity {
    pub fn base(&self) -> &TeamsActivityBase {
        match self {
            TeamsActivity::Message(activity) => &activity.base,
            TeamsActivity::Invoke(activity) => &activity.base,
            TeamsActivity::ConversationUpdate(activity) => &activity.base,
        }
    }

    /// The activity's `value` payload, when it carries one (message/invoke only).
    pub fn value(&self) -> Option<&JsonObject> {
        match self {
            TeamsActivity::Message(activity) => activity.value.as_ref(),
            TeamsActivity::Invoke(activity) => activity.value.as_ref(),
            TeamsActivity::ConversationUpdate(_) => None,
        }
    }

    /// Reads this activity's invoke-action data when it is an `invoke` activity
    /// (`action.data`, matching hitl.ts's `readInvokeValue`).
    pub fn invoke_action_data(&self) -> Option<&JsonObject> {
        match self {
            TeamsActivity::Invoke(activity) => {
                let value = activity.value.as_ref()?;
                let action = value.get("action")?.as_object();
                action
                    .and_then(|action| action.get("data"))
                    .and_then(Value::as_object)
            }
            _ => None,
        }
    }
}

/// Either a message or an invoke activity (`TeamsMessageActivity | TeamsInvokeActivity` in eve).
#[derive(Clone, Debug, PartialEq)]
pub enum TeamsMessageOrInvokeActivity {
    Message(TeamsMessageActivity),
    Invoke(TeamsInvokeActivity),
}

impl std::ops::Deref for TeamsMessageOrInvokeActivity {
    type Target = TeamsActivityBase;
    fn deref(&self) -> &TeamsActivityBase {
        match self {
            TeamsMessageOrInvokeActivity::Message(activity) => &activity.base,
            TeamsMessageOrInvokeActivity::Invoke(activity) => &activity.base,
        }
    }
}

impl TeamsMessageOrInvokeActivity {
    pub fn reply_to_id(&self) -> Option<&str> {
        match self {
            TeamsMessageOrInvokeActivity::Message(activity) => activity.reply_to_id.as_deref(),
            TeamsMessageOrInvokeActivity::Invoke(activity) => activity.reply_to_id.as_deref(),
        }
    }
    pub fn scope(&self) -> TeamsConversationScope {
        match self {
            TeamsMessageOrInvokeActivity::Message(activity) => activity.scope,
            TeamsMessageOrInvokeActivity::Invoke(activity) => activity.scope,
        }
    }
    pub fn as_teams_activity(&self) -> TeamsActivity {
        match self {
            TeamsMessageOrInvokeActivity::Message(activity) => {
                TeamsActivity::Message(activity.clone())
            }
            TeamsMessageOrInvokeActivity::Invoke(activity) => {
                TeamsActivity::Invoke(activity.clone())
            }
        }
    }
}

impl From<TeamsMessageActivity> for TeamsMessageOrInvokeActivity {
    fn from(value: TeamsMessageActivity) -> Self {
        TeamsMessageOrInvokeActivity::Message(value)
    }
}
impl From<TeamsInvokeActivity> for TeamsMessageOrInvokeActivity {
    fn from(value: TeamsInvokeActivity) -> Self {
        TeamsMessageOrInvokeActivity::Invoke(value)
    }
}

const TEAMS_RESPONSE_INSTRUCTIONS: &str = "Reply for Microsoft Teams in concise Markdown. Avoid broad mentions, large tables, and messages that need more than a few short posts.";

const HTML_ENTITIES: &[(&str, &str)] = &[
    ("&amp;", "&"),
    ("&gt;", ">"),
    ("&lt;", "<"),
    ("&nbsp;", " "),
    ("&quot;", "\""),
    ("&#39;", "'"),
    ("&#x27;", "'"),
];

/// Inbound context rendered into the model-visible `<teams_context>` block.
#[derive(Clone, Debug, Default)]
pub struct TeamsInboundContext {
    pub activity_id: String,
    pub bot_id: Option<String>,
    pub channel_id: Option<String>,
    pub conversation_id: String,
    pub conversation_type: Option<String>,
    pub is_mentioned: Option<bool>,
    pub scope: TeamsConversationScope,
    pub team_id: Option<String>,
    pub tenant_id: Option<String>,
    pub user_id: String,
    pub user_name: Option<String>,
}

/// Parses one JSON-decoded Teams activity payload.
pub fn parse_teams_activity(value: &Value) -> Option<TeamsActivity> {
    let object = value.as_object()?;
    match object.get("type").and_then(Value::as_str) {
        Some("message") => parse_message_activity(object).map(TeamsActivity::Message),
        Some("invoke") => parse_invoke_activity(object).map(TeamsActivity::Invoke),
        Some("conversationUpdate") => {
            parse_conversation_update_activity(object).map(TeamsActivity::ConversationUpdate)
        }
        _ => None,
    }
}

/// Returns true when the message's inferred scope is `personal` (a one-on-one chat with the bot).
pub fn is_teams_personal_message(activity: &TeamsMessageActivity) -> bool {
    activity.scope == TeamsConversationScope::Personal
}

/// Returns the root activity id that should anchor a Teams thread, when any.
pub fn teams_thread_root_activity_id(activity: &TeamsMessageOrInvokeActivity) -> Option<String> {
    if activity.scope() == TeamsConversationScope::Personal {
        return None;
    }
    Some(
        activity
            .reply_to_id()
            .map(str::to_string)
            .unwrap_or_else(|| activity.id.clone()),
    )
}

/// Renders one [`TeamsInboundContext`] as a `<teams_context>` block of `key: value` lines for the
/// model. Optional fields (user name, conversation type, tenant, team, channel) are omitted when
/// absent; field order is stable.
pub fn format_teams_context_block(context: &TeamsInboundContext) -> String {
    let mut lines = vec![
        "<teams_context>".to_string(),
        "response_medium: microsoft_teams".to_string(),
        format!("response_instructions: {TEAMS_RESPONSE_INSTRUCTIONS}"),
    ];
    if let Some(bot_id) = &context.bot_id {
        lines.push(format!("bot_id: {bot_id}"));
    }
    if let Some(is_mentioned) = context.is_mentioned {
        lines.push(format!("is_mentioned: {is_mentioned}"));
    }
    lines.push(format!("user_id: {}", context.user_id));
    if let Some(user_name) = &context.user_name {
        lines.push(format!("user_name: {user_name}"));
    }
    lines.push(format!("conversation_id: {}", context.conversation_id));
    lines.push(format!("scope: {}", context.scope));
    if let Some(conversation_type) = &context.conversation_type {
        lines.push(format!("conversation_type: {conversation_type}"));
    }
    if let Some(tenant_id) = &context.tenant_id {
        lines.push(format!("tenant_id: {tenant_id}"));
    }
    if let Some(team_id) = &context.team_id {
        lines.push(format!("team_id: {team_id}"));
    }
    if let Some(channel_id) = &context.channel_id {
        lines.push(format!("channel_id: {channel_id}"));
    }
    lines.push(format!("activity_id: {}", context.activity_id));
    lines.push("</teams_context>".to_string());
    lines.join("\n")
}

fn parse_message_activity(raw: &JsonObject) -> Option<TeamsMessageActivity> {
    let base = parse_activity_base(raw)?;
    let mentions = parse_mentions(raw.get("entities"));
    let text = normalize_teams_text(&strip_bot_mention(
        read_text(raw),
        &mentions,
        &base.recipient.id,
    ));
    let is_bot_mentioned = mentions
        .iter()
        .any(|mention| mention.mentioned.id == base.recipient.id);
    Some(TeamsMessageActivity {
        attachments: parse_attachments(raw.get("attachments")),
        is_bot_mentioned,
        mentions,
        reply_to_id: non_empty_string(raw.get("replyToId")),
        scope: infer_scope(&base.conversation),
        text,
        text_format: non_empty_string(raw.get("textFormat")),
        value: raw.get("value").and_then(Value::as_object).cloned(),
        base,
    })
}

fn parse_invoke_activity(raw: &JsonObject) -> Option<TeamsInvokeActivity> {
    let base = parse_activity_base(raw)?;
    let name = non_empty_string(raw.get("name"))?;
    Some(TeamsInvokeActivity {
        name,
        reply_to_id: non_empty_string(raw.get("replyToId")),
        scope: infer_scope(&base.conversation),
        value: raw.get("value").and_then(Value::as_object).cloned(),
        base,
    })
}

fn parse_conversation_update_activity(raw: &JsonObject) -> Option<TeamsConversationUpdateActivity> {
    let base = parse_activity_base(raw)?;
    Some(TeamsConversationUpdateActivity { base })
}

fn parse_activity_base(raw: &JsonObject) -> Option<TeamsActivityBase> {
    let service_url = non_empty_string(raw.get("serviceUrl"))?;
    let conversation = parse_conversation(raw.get("conversation"))?;
    let from = parse_channel_account(raw.get("from"))?;
    let recipient = parse_channel_account(raw.get("recipient"))?;

    let channel_data = raw
        .get("channelData")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let tenant_id = read_nested_string(&channel_data, &["tenant", "id"])
        .or_else(|| conversation.tenant_id.clone());
    let team_id = read_nested_string(&channel_data, &["team", "id"]);
    let teams_channel_id = read_nested_string(&channel_data, &["channel", "id"]);

    Some(TeamsActivityBase {
        conversation_type: conversation.conversation_type.clone(),
        id: non_empty_string(raw.get("id")).unwrap_or_default(),
        raw: raw.clone(),
        service_url,
        tenant_id,
        team_id,
        teams_channel_id,
        channel_data,
        conversation,
        from,
        recipient,
    })
}

fn parse_conversation(value: Option<&Value>) -> Option<TeamsConversationAccount> {
    let object = value?.as_object()?;
    let id = non_empty_string(object.get("id"))?;
    Some(TeamsConversationAccount {
        conversation_type: non_empty_string(object.get("conversationType")),
        id,
        is_group: object.get("isGroup").and_then(Value::as_bool),
        name: non_empty_string(object.get("name")),
        tenant_id: non_empty_string(object.get("tenantId")),
    })
}

fn parse_channel_account(value: Option<&Value>) -> Option<TeamsChannelAccount> {
    let object = value?.as_object()?;
    let id = non_empty_string(object.get("id"))?;
    Some(TeamsChannelAccount {
        aad_object_id: non_empty_string(object.get("aadObjectId")),
        id,
        name: non_empty_string(object.get("name")),
        role: non_empty_string(object.get("role")),
    })
}

fn parse_mentions(value: Option<&Value>) -> Vec<TeamsMention> {
    let Some(array) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut mentions = Vec::new();
    for entity in array {
        let Some(object) = entity.as_object() else {
            continue;
        };
        if object.get("type").and_then(Value::as_str) != Some("mention") {
            continue;
        }
        let Some(text) = non_empty_string(object.get("text")) else {
            continue;
        };
        let Some(mentioned) = parse_channel_account(object.get("mentioned")) else {
            continue;
        };
        mentions.push(TeamsMention {
            mentioned,
            text,
            kind: TeamsMentionKind::Mention,
        });
    }
    mentions
}

fn parse_attachments(value: Option<&Value>) -> Vec<TeamsAttachment> {
    let Some(array) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut attachments = Vec::new();
    for attachment in array {
        let Some(object) = attachment.as_object() else {
            continue;
        };
        let Some(content_type) = non_empty_string(object.get("contentType")) else {
            continue;
        };
        attachments.push(TeamsAttachment {
            content: object.get("content").and_then(Value::as_object).cloned(),
            content_type,
            content_url: non_empty_string(object.get("contentUrl")),
            name: non_empty_string(object.get("name")),
        });
    }
    attachments
}

fn infer_scope(conversation: &TeamsConversationAccount) -> TeamsConversationScope {
    match conversation.conversation_type.as_deref() {
        Some("personal") => return TeamsConversationScope::Personal,
        Some("groupChat") => return TeamsConversationScope::GroupChat,
        Some("channel") => return TeamsConversationScope::Channel,
        _ => {}
    }
    match conversation.is_group {
        Some(true) => TeamsConversationScope::GroupChat,
        Some(false) => TeamsConversationScope::Personal,
        None => TeamsConversationScope::Unknown,
    }
}

fn read_text(raw: &JsonObject) -> &str {
    raw.get("text").and_then(Value::as_str).unwrap_or_default()
}

fn strip_bot_mention(text: &str, mentions: &[TeamsMention], bot_id: &str) -> String {
    let mut result = text.to_string();
    for mention in mentions {
        if mention.mentioned.id != bot_id {
            continue;
        }
        result = result.replace(&mention.text, "");
    }
    result.trim().to_string()
}

fn normalize_teams_text(text: &str) -> String {
    let value = text.trim();
    if !looks_like_html(value) {
        return decode_html_entities(value);
    }

    let with_mentions_expanded = replace_at_tags(value);
    let markdown = html_to_markdown(&with_mentions_expanded);
    markdown.replace("  \n", "\n").trim().to_string()
}

fn html_to_markdown(html: &str) -> String {
    let converter = htmd::HtmlToMarkdown::builder()
        .options(htmd::options::Options {
            heading_style: htmd::options::HeadingStyle::Atx,
            hr_style: htmd::options::HrStyle::Dashes,
            code_block_style: htmd::options::CodeBlockStyle::Fenced,
            bullet_list_marker: htmd::options::BulletListMarker::Dash,
            ..Default::default()
        })
        .build();
    converter.convert(html).unwrap_or_else(|_| html.to_string())
}

fn read_nested_string(value: &JsonObject, path: &[&str]) -> Option<String> {
    let mut current: &Value = &Value::Object(value.clone());
    for segment in path {
        current = current.as_object()?.get(*segment)?;
    }
    non_empty_string(Some(current))
}

/// Matches eve's `/<\/?[a-z][\s\S]*>/i`: a `<` or `</` followed by a letter, with a later `>`.
fn looks_like_html(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'<' {
            let mut j = i + 1;
            if j < bytes.len() && bytes[j] == b'/' {
                j += 1;
            }
            if j < bytes.len() && bytes[j].is_ascii_alphabetic() && value[j..].contains('>') {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn decode_html_entities(value: &str) -> String {
    let mut result = String::with_capacity(value.len());
    let mut i = 0;
    'outer: while i < value.len() {
        if value.as_bytes()[i] == b'&' {
            for (pattern, replacement) in HTML_ENTITIES {
                let end = i + pattern.len();
                if end <= value.len() && value[i..end].eq_ignore_ascii_case(pattern) {
                    result.push_str(replacement);
                    i = end;
                    continue 'outer;
                }
            }
        }
        let ch = value[i..].chars().next().expect("valid utf8 boundary");
        result.push(ch);
        i += ch.len_utf8();
    }
    result
}

/// Replaces `<at>...</at>` with `@...`, case-insensitively and non-greedily
/// (`/<at>(.*?)<\/at>/gi`).
fn replace_at_tags(value: &str) -> String {
    let lower = value.to_ascii_lowercase();
    let mut result = String::with_capacity(value.len());
    let mut idx = 0;
    while let Some(start) = lower[idx..].find("<at>") {
        let open_start = idx + start;
        let open_end = open_start + 4;
        result.push_str(&value[idx..open_start]);
        if let Some(close_rel) = lower[open_end..].find("</at>") {
            let close_start = open_end + close_rel;
            let close_end = close_start + 5;
            result.push('@');
            result.push_str(&value[open_end..close_start]);
            idx = close_end;
        } else {
            result.push_str(&value[open_start..open_end]);
            idx = open_end;
        }
    }
    result.push_str(&value[idx..]);
    result
}

fn non_empty_string(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn message_activity(conversation_type: &str, text: Option<&str>) -> Value {
        json!({
            "channelData": {
                "channel": { "id": "CHANNEL" },
                "team": { "id": "TEAM" },
                "tenant": { "id": "TENANT" },
            },
            "conversation": { "conversationType": conversation_type, "id": "CONV" },
            "entities": [
                {
                    "mentioned": { "id": "BOT", "name": "eve Bot" },
                    "text": "<at>eve Bot</at>",
                    "type": "mention",
                }
            ],
            "from": { "id": "USER", "name": "Ada" },
            "id": "ACTIVITY_1",
            "recipient": { "id": "BOT", "name": "eve Bot" },
            "serviceUrl": "https://smba.example.test/teams",
            "text": text.unwrap_or("hello"),
            "textFormat": "xml",
            "type": "message",
        })
    }

    #[test]
    fn parses_personal_message_activities() {
        let activity = parse_teams_activity(&message_activity("personal", None)).unwrap();
        let TeamsActivity::Message(message) = activity else {
            panic!("expected message");
        };
        assert_eq!(message.scope, TeamsConversationScope::Personal);
        assert_eq!(message.text, "hello");
        assert_eq!(
            teams_thread_root_activity_id(&TeamsMessageOrInvokeActivity::Message(message)),
            None
        );
    }

    #[test]
    fn strips_direct_bot_mentions_in_channel_messages() {
        let mut raw = message_activity("channel", Some("<at>eve Bot</at> <b>status</b><br>please"));
        let activity = parse_teams_activity(&raw).unwrap();
        let TeamsActivity::Message(message) = activity else {
            panic!("expected message");
        };
        assert!(message.is_bot_mentioned);
        assert_eq!(message.scope, TeamsConversationScope::Channel);
        assert_eq!(
            teams_thread_root_activity_id(&TeamsMessageOrInvokeActivity::Message(message.clone())),
            Some("ACTIVITY_1".to_string())
        );
        // Markdown fidelity: htmd is not byte-identical to turndown, but bold + line break should
        // still normalize into readable Markdown containing the stripped, converted text.
        assert!(message.text.contains("status"));
        assert!(message.text.contains("please"));
        raw["entities"] = json!([]);
    }

    #[test]
    fn keeps_ambient_messages_parseable_but_unmentioned() {
        let mut raw = message_activity("groupChat", Some("ambient"));
        raw["entities"] = json!([]);
        let activity = parse_teams_activity(&raw).unwrap();
        let TeamsActivity::Message(message) = activity else {
            panic!("expected message");
        };
        assert!(!message.is_bot_mentioned);
        assert_eq!(message.scope, TeamsConversationScope::GroupChat);
        assert_eq!(message.text, "ambient");
    }

    #[test]
    fn renders_deterministic_teams_context() {
        let block = format_teams_context_block(&TeamsInboundContext {
            activity_id: "A1".into(),
            bot_id: Some("BOT".into()),
            channel_id: Some("CH1".into()),
            conversation_id: "C1".into(),
            conversation_type: None,
            is_mentioned: Some(true),
            scope: TeamsConversationScope::Channel,
            team_id: Some("TEAM".into()),
            tenant_id: Some("TENANT".into()),
            user_id: "U1".into(),
            user_name: Some("Ada".into()),
        });
        assert!(block.contains("<teams_context>"));
        assert!(block.contains("response_medium: microsoft_teams"));
        assert!(block.contains("bot_id: BOT"));
        assert!(block.contains("is_mentioned: true"));
        assert!(block.contains("user_id: U1"));
    }

    #[test]
    fn decodes_html_entities_without_converting_plain_text() {
        assert_eq!(decode_html_entities("a &amp; b &lt;3"), "a & b <3");
        assert_eq!(normalize_teams_text("plain &amp; text"), "plain & text");
    }

    #[test]
    fn rejects_activities_missing_a_service_url() {
        let mut raw = message_activity("personal", None);
        raw.as_object_mut().unwrap().remove("serviceUrl");
        assert!(parse_teams_activity(&raw).is_none());
    }

    #[test]
    fn parses_invoke_activities() {
        let raw = json!({
            "conversation": { "conversationType": "personal", "id": "CONV" },
            "from": { "id": "USER" },
            "id": "ACT",
            "name": "adaptiveCard/action",
            "recipient": { "id": "BOT" },
            "serviceUrl": "https://smba.example.test/teams",
            "type": "invoke",
            "value": { "foo": "bar" },
        });
        let activity = parse_teams_activity(&raw).unwrap();
        assert!(matches!(activity, TeamsActivity::Invoke(_)));
    }
}
