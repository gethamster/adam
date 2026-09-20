//! Inbound Discord interaction parsing and prompt shaping (`inbound.ts`).
//!
//! The channel owns small, documented data shapes instead of exposing Discord's raw interaction
//! payloads as the primary public API.

use adam_protocol::{JsonObject, JsonValue};

/// Maps the Discord interaction kinds the channel handles to their wire `type` integers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscordInteractionTypes {
    pub application_command: i64,
    pub message_component: i64,
    pub modal_submit: i64,
    pub ping: i64,
}

pub const DISCORD_INTERACTION_TYPE: DiscordInteractionTypes = DiscordInteractionTypes {
    application_command: 2,
    message_component: 3,
    modal_submit: 5,
    ping: 1,
};

/// Maps Discord interaction callback kinds to the wire `type` integers used in interaction
/// responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscordInteractionResponseTypes {
    pub channel_message_with_source: i64,
    pub deferred_channel_message_with_source: i64,
    pub deferred_update_message: i64,
    pub modal: i64,
    pub pong: i64,
}

pub const DISCORD_INTERACTION_RESPONSE_TYPE: DiscordInteractionResponseTypes =
    DiscordInteractionResponseTypes {
        channel_message_with_source: 4,
        deferred_channel_message_with_source: 5,
        deferred_update_message: 6,
        modal: 9,
        pong: 1,
    };

/// Discord message `flags` bit (1 << 6 = 64) marking a response ephemeral (visible only to the
/// invoking user).
pub const DISCORD_EPHEMERAL_MESSAGE_FLAG: u64 = 1 << 6;

/// Discord user metadata surfaced by inbound interactions.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordUser {
    pub avatar: Option<String>,
    pub discriminator: Option<String>,
    pub global_name: Option<String>,
    pub id: String,
    pub is_bot: bool,
    pub username: String,
}

/// Discord guild member metadata surfaced by inbound interactions.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordMember {
    pub nick: Option<String>,
    pub roles: Vec<String>,
    pub user: DiscordUser,
}

/// One slash-command option from Discord's interaction payload. `value` holds the primitive
/// argument for leaf options and is `None` for subcommands and subcommand groups, which carry
/// their child options in `options`.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordCommandOption {
    pub name: String,
    pub value: Option<DiscordOptionValue>,
    pub options: Vec<DiscordCommandOption>,
}

/// One primitive slash-command option value.
#[derive(Clone, Debug, PartialEq)]
pub enum DiscordOptionValue {
    Str(String),
    Num(f64),
    Bool(bool),
}

impl std::fmt::Display for DiscordOptionValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DiscordOptionValue::Str(value) => write!(f, "{value}"),
            DiscordOptionValue::Num(value) => write!(f, "{value}"),
            DiscordOptionValue::Bool(value) => write!(f, "{value}"),
        }
    }
}

/// Parsed Discord slash/application command interaction. Field set mirrors eve's
/// `DiscordCommandInteraction extends DiscordInteractionBase`.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordCommandInteraction {
    pub application_id: String,
    pub channel_id: String,
    pub channel_type: Option<i64>,
    pub guild_id: Option<String>,
    pub id: String,
    pub member: Option<DiscordMember>,
    pub token: String,
    pub user: DiscordUser,
    pub raw: JsonObject,
    pub command_id: Option<String>,
    pub command_name: String,
    pub options: Vec<DiscordCommandOption>,
}

/// Parsed Discord message-component interaction. `component_type` is Discord's raw
/// component-type integer (0 when absent). `values` holds the selected option ids for
/// string-select components and is empty for buttons.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordComponentInteraction {
    pub application_id: String,
    pub channel_id: String,
    pub channel_type: Option<i64>,
    pub guild_id: Option<String>,
    pub id: String,
    pub member: Option<DiscordMember>,
    pub token: String,
    pub user: DiscordUser,
    pub raw: JsonObject,
    pub component_type: i64,
    pub custom_id: String,
    pub message_id: String,
    pub values: Vec<String>,
}

/// Parsed Discord modal-submit interaction.
#[derive(Clone, Debug, PartialEq)]
pub struct DiscordModalSubmitInteraction {
    pub application_id: String,
    pub channel_id: String,
    pub channel_type: Option<i64>,
    pub guild_id: Option<String>,
    pub id: String,
    pub member: Option<DiscordMember>,
    pub token: String,
    pub user: DiscordUser,
    pub raw: JsonObject,
    pub custom_id: String,
    pub message_id: Option<String>,
    pub text_inputs: std::collections::BTreeMap<String, String>,
}

/// Parsed Discord interaction variants handled by the native channel.
#[derive(Clone, Debug, PartialEq)]
pub enum DiscordInteraction {
    Command(DiscordCommandInteraction),
    Component(DiscordComponentInteraction),
    ModalSubmit(DiscordModalSubmitInteraction),
}

impl DiscordInteraction {
    pub fn channel_id(&self) -> &str {
        match self {
            DiscordInteraction::Command(interaction) => &interaction.channel_id,
            DiscordInteraction::Component(interaction) => &interaction.channel_id,
            DiscordInteraction::ModalSubmit(interaction) => &interaction.channel_id,
        }
    }
}

const DISCORD_RESPONSE_INSTRUCTIONS: &str = "Reply for Discord in concise Markdown. Avoid mass \
mentions, long tables, and messages that need more than a few short posts.";

/// Fields rendered into the model-visible `<discord_context>` block by
/// [`format_discord_context_block`]. The optional fields (username, guild_id, command_name) are
/// omitted from the block when not provided.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DiscordInboundContext {
    pub application_id: Option<String>,
    pub channel_id: String,
    pub command_name: Option<String>,
    pub guild_id: Option<String>,
    pub interaction_id: String,
    pub user_id: String,
    pub username: Option<String>,
}

/// Parses one JSON-decoded Discord interaction payload.
pub fn parse_discord_interaction(value: &JsonValue) -> Option<DiscordInteraction> {
    let object = value.as_object()?;
    let interaction_type = object.get("type")?.as_i64()?;
    if interaction_type == DISCORD_INTERACTION_TYPE.application_command {
        parse_command_interaction(object).map(DiscordInteraction::Command)
    } else if interaction_type == DISCORD_INTERACTION_TYPE.message_component {
        parse_component_interaction(object).map(DiscordInteraction::Component)
    } else if interaction_type == DISCORD_INTERACTION_TYPE.modal_submit {
        parse_modal_submit_interaction(object).map(DiscordInteraction::ModalSubmit)
    } else {
        None
    }
}

/// Returns the model-facing prompt for a command: the value of a `message` option when present
/// and non-blank, otherwise a reconstructed `/command opt:value ...` string.
pub fn command_interaction_message(interaction: &DiscordCommandInteraction) -> String {
    if let Some(DiscordOptionValue::Str(message)) =
        find_option_value(&interaction.options, "message")
        && !message.trim().is_empty()
    {
        return message;
    }

    let option_text = format_command_options(&interaction.options);
    if option_text.is_empty() {
        format!("/{}", interaction.command_name)
    } else {
        format!("/{} {option_text}", interaction.command_name)
    }
}

/// Renders one [`DiscordInboundContext`] as a deterministic context block.
pub fn format_discord_context_block(context: &DiscordInboundContext) -> String {
    let mut lines = vec![
        "<discord_context>".to_string(),
        "response_medium: discord".to_string(),
    ];
    lines.push(format!(
        "response_instructions: {DISCORD_RESPONSE_INSTRUCTIONS}"
    ));
    if let Some(application_id) = &context.application_id {
        lines.push(format!("application_id: {application_id}"));
    }
    lines.push(format!("user_id: {}", context.user_id));
    if let Some(username) = &context.username {
        lines.push(format!("username: {username}"));
    }
    lines.push(format!("channel_id: {}", context.channel_id));
    if let Some(guild_id) = &context.guild_id {
        lines.push(format!("guild_id: {guild_id}"));
    }
    lines.push(format!("interaction_id: {}", context.interaction_id));
    if let Some(command_name) = &context.command_name {
        lines.push(format!("command_name: {command_name}"));
    }
    lines.push("</discord_context>".to_string());
    lines.join("\n")
}

struct ParsedInteractionBase {
    application_id: String,
    channel_id: String,
    channel_type: Option<i64>,
    guild_id: Option<String>,
    id: String,
    member: Option<DiscordMember>,
    token: String,
    user: DiscordUser,
}

pub(crate) fn non_empty_string(value: Option<&JsonValue>) -> Option<String> {
    value
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn parse_command_interaction(raw: &JsonObject) -> Option<DiscordCommandInteraction> {
    let base = parse_interaction_base(raw)?;
    let data = raw.get("data").and_then(JsonValue::as_object)?;
    let command_name = non_empty_string(data.get("name"))?;
    Some(DiscordCommandInteraction {
        application_id: base.application_id,
        channel_id: base.channel_id,
        channel_type: base.channel_type,
        guild_id: base.guild_id,
        id: base.id,
        member: base.member,
        token: base.token,
        user: base.user,
        raw: raw.clone(),
        command_id: non_empty_string(data.get("id")),
        command_name,
        options: parse_options(data.get("options")),
    })
}

fn parse_component_interaction(raw: &JsonObject) -> Option<DiscordComponentInteraction> {
    let base = parse_interaction_base(raw)?;
    let data = raw.get("data").and_then(JsonValue::as_object)?;
    let custom_id = non_empty_string(data.get("custom_id"))?;
    let message = raw.get("message").and_then(JsonValue::as_object);
    let message_id = non_empty_string(message.and_then(|message| message.get("id")))?;
    Some(DiscordComponentInteraction {
        application_id: base.application_id,
        channel_id: base.channel_id,
        channel_type: base.channel_type,
        guild_id: base.guild_id,
        id: base.id,
        member: base.member,
        token: base.token,
        user: base.user,
        raw: raw.clone(),
        component_type: data
            .get("component_type")
            .and_then(JsonValue::as_i64)
            .unwrap_or(0),
        custom_id,
        message_id,
        values: data
            .get("values")
            .and_then(JsonValue::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
    })
}

fn parse_modal_submit_interaction(raw: &JsonObject) -> Option<DiscordModalSubmitInteraction> {
    let base = parse_interaction_base(raw)?;
    let data = raw.get("data").and_then(JsonValue::as_object)?;
    let custom_id = non_empty_string(data.get("custom_id"))?;
    let message = raw.get("message").and_then(JsonValue::as_object);
    Some(DiscordModalSubmitInteraction {
        application_id: base.application_id,
        channel_id: base.channel_id,
        channel_type: base.channel_type,
        guild_id: base.guild_id,
        id: base.id,
        member: base.member,
        token: base.token,
        user: base.user,
        raw: raw.clone(),
        custom_id,
        message_id: non_empty_string(message.and_then(|message| message.get("id"))),
        text_inputs: parse_text_inputs(data.get("components")),
    })
}

fn parse_interaction_base(raw: &JsonObject) -> Option<ParsedInteractionBase> {
    let id = non_empty_string(raw.get("id"))?;
    let application_id = non_empty_string(raw.get("application_id"))?;
    let channel_id = non_empty_string(raw.get("channel_id"))?;
    let token = non_empty_string(raw.get("token"))?;
    let user = parse_interaction_user(raw)?;
    let channel_type = raw
        .get("channel")
        .and_then(JsonValue::as_object)
        .and_then(|channel| channel.get("type"))
        .and_then(JsonValue::as_i64);
    Some(ParsedInteractionBase {
        application_id,
        channel_id,
        channel_type,
        guild_id: non_empty_string(raw.get("guild_id")),
        id,
        member: parse_member(raw.get("member")),
        token,
        user,
    })
}

fn parse_interaction_user(raw: &JsonObject) -> Option<DiscordUser> {
    if let Some(user) = parse_user(raw.get("user")) {
        return Some(user);
    }
    parse_member(raw.get("member")).map(|member| member.user)
}

fn parse_member(value: Option<&JsonValue>) -> Option<DiscordMember> {
    let object = value?.as_object()?;
    let user = parse_user(object.get("user"))?;
    Some(DiscordMember {
        nick: non_empty_string(object.get("nick")),
        roles: object
            .get("roles")
            .and_then(JsonValue::as_array)
            .map(|roles| {
                roles
                    .iter()
                    .filter_map(|role| role.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        user,
    })
}

fn parse_user(value: Option<&JsonValue>) -> Option<DiscordUser> {
    let object = value?.as_object()?;
    let id = non_empty_string(object.get("id"))?;
    let username = non_empty_string(object.get("username"))?;
    Some(DiscordUser {
        avatar: non_empty_string(object.get("avatar")),
        discriminator: non_empty_string(object.get("discriminator")),
        global_name: non_empty_string(object.get("global_name")),
        id,
        is_bot: object
            .get("bot")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false),
        username,
    })
}

fn parse_options(value: Option<&JsonValue>) -> Vec<DiscordCommandOption> {
    let Some(array) = value.and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    array
        .iter()
        .filter_map(|item| {
            let object = item.as_object()?;
            let name = non_empty_string(object.get("name"))?;
            Some(DiscordCommandOption {
                name,
                options: parse_options(object.get("options")),
                value: parse_option_value(object.get("value")),
            })
        })
        .collect()
}

fn parse_option_value(value: Option<&JsonValue>) -> Option<DiscordOptionValue> {
    match value? {
        JsonValue::String(value) => Some(DiscordOptionValue::Str(value.clone())),
        JsonValue::Number(value) => value.as_f64().map(DiscordOptionValue::Num),
        JsonValue::Bool(value) => Some(DiscordOptionValue::Bool(*value)),
        _ => None,
    }
}

fn parse_text_inputs(value: Option<&JsonValue>) -> std::collections::BTreeMap<String, String> {
    let mut inputs = std::collections::BTreeMap::new();
    let Some(rows) = value.and_then(JsonValue::as_array) else {
        return inputs;
    };
    for row in rows {
        let Some(components) = row
            .as_object()
            .and_then(|row| row.get("components"))
            .and_then(JsonValue::as_array)
        else {
            continue;
        };
        for component in components {
            let Some(component) = component.as_object() else {
                continue;
            };
            if let (Some(custom_id), Some(JsonValue::String(text))) = (
                non_empty_string(component.get("custom_id")),
                component.get("value"),
            ) {
                inputs.insert(custom_id, text.clone());
            }
        }
    }
    inputs
}

fn find_option_value(options: &[DiscordCommandOption], name: &str) -> Option<DiscordOptionValue> {
    for option in options {
        if option.name == name && option.value.is_some() {
            return option.value.clone();
        }
        if let Some(found) = find_option_value(&option.options, name) {
            return Some(found);
        }
    }
    None
}

fn format_command_options(options: &[DiscordCommandOption]) -> String {
    options
        .iter()
        .map(format_option)
        .filter(|entry| !entry.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn format_option(option: &DiscordCommandOption) -> String {
    if let Some(value) = &option.value {
        return format!("{}:{value}", option.name);
    }
    let nested = format_command_options(&option.options);
    if nested.is_empty() {
        option.name.clone()
    } else {
        format!("{} {nested}", option.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(json: serde_json::Value) -> JsonValue {
        json
    }

    #[test]
    fn parses_an_application_command_interaction() {
        let interaction = parse_discord_interaction(&value(serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "channel": { "type": 1 },
            "data": {
                "id": "CMD1",
                "name": "ask",
                "options": [{ "name": "message", "type": 3, "value": "hello from discord" }],
            },
            "guild_id": "G01",
            "id": "I01",
            "member": {
                "nick": "Ada",
                "roles": ["R01"],
                "user": { "id": "U01", "username": "ada", "global_name": "Ada Lovelace" },
            },
            "token": "tok",
            "type": 2,
            "version": 1,
        })))
        .unwrap();

        let DiscordInteraction::Command(interaction) = interaction else {
            panic!("Expected a command interaction.");
        };
        assert_eq!(interaction.command_name, "ask");
        assert_eq!(interaction.channel_type, Some(1));
        assert_eq!(
            interaction.options,
            vec![DiscordCommandOption {
                name: "message".to_string(),
                options: Vec::new(),
                value: Some(DiscordOptionValue::Str("hello from discord".to_string())),
            }]
        );
        assert_eq!(interaction.user.id, "U01");
        assert_eq!(interaction.user.username, "ada");
        assert_eq!(
            interaction.user.global_name.as_deref(),
            Some("Ada Lovelace")
        );
        assert_eq!(interaction.member.unwrap().nick.as_deref(), Some("Ada"));
    }

    #[test]
    fn parses_a_message_component_interaction() {
        let interaction = parse_discord_interaction(&value(serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": { "component_type": 2, "custom_id": "custom", "values": ["approve"] },
            "id": "I02",
            "message": { "id": "M01" },
            "token": "tok",
            "type": 3,
            "user": { "id": "U01", "username": "ada" },
            "version": 1,
        })))
        .unwrap();

        let DiscordInteraction::Component(interaction) = interaction else {
            panic!("Expected a component interaction.");
        };
        assert_eq!(interaction.message_id, "M01");
        assert_eq!(interaction.values, vec!["approve".to_string()]);
    }

    #[test]
    fn parses_text_inputs_from_a_modal_submission() {
        let interaction = parse_discord_interaction(&value(serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": {
                "custom_id": "modal",
                "components": [
                    { "components": [{ "custom_id": "answer", "value": "freeform text" }], "type": 1 },
                ],
            },
            "id": "I03",
            "message": { "id": "M01" },
            "token": "tok",
            "type": 5,
            "user": { "id": "U01", "username": "ada" },
            "version": 1,
        })))
        .unwrap();

        let DiscordInteraction::ModalSubmit(interaction) = interaction else {
            panic!("Expected a modal interaction.");
        };
        let mut expected = std::collections::BTreeMap::new();
        expected.insert("answer".to_string(), "freeform text".to_string());
        assert_eq!(interaction.text_inputs, expected);
    }

    #[test]
    fn returns_none_for_unsupported_or_incomplete_interactions() {
        assert!(parse_discord_interaction(&value(serde_json::json!({ "type": 1 }))).is_none());
        assert!(
            parse_discord_interaction(&value(
                serde_json::json!({ "type": 2, "data": { "name": "ask" } })
            ))
            .is_none()
        );
    }

    #[test]
    fn command_interaction_message_prefers_a_string_option_named_message() {
        let interaction = parse_discord_interaction(&value(serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": { "name": "ask", "options": [{ "name": "message", "value": "exact prompt" }] },
            "id": "I01",
            "token": "tok",
            "type": 2,
            "user": { "id": "U01", "username": "ada" },
        })))
        .unwrap();
        let DiscordInteraction::Command(interaction) = interaction else {
            panic!("Expected a command interaction.");
        };
        assert_eq!(command_interaction_message(&interaction), "exact prompt");
    }

    #[test]
    fn command_interaction_message_falls_back_to_a_deterministic_command_summary() {
        let interaction = parse_discord_interaction(&value(serde_json::json!({
            "application_id": "APP1",
            "channel_id": "C01",
            "data": {
                "name": "lookup",
                "options": [{ "name": "city", "value": "Brooklyn" }, { "name": "units", "value": "metric" }],
            },
            "id": "I01",
            "token": "tok",
            "type": 2,
            "user": { "id": "U01", "username": "ada" },
        })))
        .unwrap();
        let DiscordInteraction::Command(interaction) = interaction else {
            panic!("Expected a command interaction.");
        };
        assert_eq!(
            command_interaction_message(&interaction),
            "/lookup city:Brooklyn units:metric"
        );
    }

    #[test]
    fn renders_a_deterministic_context_block() {
        let block = format_discord_context_block(&DiscordInboundContext {
            application_id: Some("APP1".to_string()),
            channel_id: "C01".to_string(),
            command_name: Some("ask".to_string()),
            guild_id: Some("G01".to_string()),
            interaction_id: "I01".to_string(),
            user_id: "U01".to_string(),
            username: Some("ada".to_string()),
        });
        assert!(block.contains("<discord_context>"));
        assert!(block.contains("application_id: APP1"));
        assert!(block.contains("user_id: U01"));
        assert!(block.contains("username: ada"));
    }
}
