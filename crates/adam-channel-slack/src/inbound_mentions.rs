//! Render-aware Slack mention evidence (`vercel/chat#1059`). A token displayed as code or
//! literal rich text must not start an agent turn merely because Slack labels it app_mention.
use regex::Regex;
use serde_json::Value;
use std::{collections::HashSet, sync::LazyLock};

#[path = "inbound_attachment_mentions.rs"]
mod attachment_mentions;

#[cfg(test)]
#[path = "inbound_mentions_upstream_tests.rs"]
pub(crate) mod upstream_tests;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Evidence {
    None,
    Literal,
    Mention,
}

fn token_ids(text: &str) -> HashSet<String> {
    static TOKEN: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)<@!?([A-Z0-9_]+)(?:\|[^<>]*)?>").unwrap());
    TOKEN
        .captures_iter(text)
        .map(|capture| capture[1].to_ascii_uppercase())
        .collect()
}

fn matches(text: &str, id: Option<&str>) -> bool {
    let ids = token_ids(text);
    id.map_or_else(
        || !ids.is_empty(),
        |id| ids.contains(&id.to_ascii_uppercase()),
    )
}

fn without_code(text: &str) -> String {
    static CODE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?s)```.*?```|`[^`\r\n]*`").unwrap());
    CODE.replace_all(text, " ").into_owned()
}

fn mrkdwn(text: &str, id: Option<&str>) -> Evidence {
    if !matches(text, id) {
        Evidence::None
    } else if matches(&without_code(text), id) {
        Evidence::Mention
    } else {
        Evidence::Literal
    }
}

fn blocks(value: &Value, id: Option<&str>, in_code: bool) -> Evidence {
    if let Some(values) = value.as_array() {
        return values
            .iter()
            .map(|v| blocks(v, id, in_code))
            .max()
            .unwrap_or(Evidence::None);
    }
    let Some(value) = value.as_object() else {
        return Evidence::None;
    };
    let kind = value.get("type").and_then(Value::as_str);
    let code = in_code
        || kind == Some("rich_text_preformatted")
        || value.get("style").and_then(|s| s.get("code")) == Some(&Value::Bool(true));
    let own = if kind == Some("user")
        && value
            .get("user_id")
            .and_then(Value::as_str)
            .is_some_and(|user| id.is_none_or(|id| id.eq_ignore_ascii_case(user)))
    {
        if code {
            Evidence::Literal
        } else {
            Evidence::Mention
        }
    } else if let Some(text) = value
        .get("text")
        .and_then(Value::as_str)
        .filter(|text| matches(text, id))
    {
        if !code && kind == Some("mrkdwn") {
            mrkdwn(text, id)
        } else {
            Evidence::Literal
        }
    } else {
        Evidence::None
    };
    ["elements", "rows", "fields", "text"]
        .iter()
        .filter_map(|key| value.get(*key))
        .map(|child| blocks(child, id, code))
        .chain(std::iter::once(own))
        .max()
        .unwrap_or(Evidence::None)
}

fn body(event: &Value, id: Option<&str>) -> Evidence {
    let text = event["text"].as_str().unwrap_or_default();
    let Some(values) = event["blocks"]
        .as_array()
        .filter(|blocks| !blocks.is_empty())
    else {
        return mrkdwn(text, id);
    };
    let evidence = blocks(&event["blocks"], id, false);
    if evidence != Evidence::None {
        return evidence;
    }
    if values.iter().any(|block| block["type"] == "rich_text") {
        if matches(text, id) {
            Evidence::Literal
        } else {
            Evidence::None
        }
    } else {
        mrkdwn(text, id)
    }
}

fn block_ids(value: &Value, ids: &mut HashSet<String>) {
    if let Some(values) = value.as_array() {
        for value in values {
            block_ids(value, ids);
        }
    } else if let Some(value) = value.as_object() {
        if value.get("type").and_then(Value::as_str) == Some("user")
            && let Some(id) = value.get("user_id").and_then(Value::as_str)
        {
            ids.insert(id.to_ascii_uppercase());
        }
        if let Some(text) = value.get("text").and_then(Value::as_str) {
            ids.extend(token_ids(text));
        }
        for key in ["elements", "rows", "fields", "text"] {
            if let Some(child) = value.get(key) {
                block_ids(child, ids);
            }
        }
    }
}

fn renders_any_user_mention(event: &Value) -> bool {
    if blocks(&event["blocks"], None, false) == Evidence::Mention {
        return true;
    }
    if !event["blocks"]
        .as_array()
        .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "rich_text"))
    {
        let mut literal_ids = HashSet::new();
        block_ids(&event["blocks"], &mut literal_ids);
        if token_ids(&without_code(event["text"].as_str().unwrap_or_default()))
            .iter()
            .any(|id| !literal_ids.contains(id))
        {
            return true;
        }
    }
    attachment_mentions::classify(event, None) == Evidence::Mention
}

fn legacy_app_mention(event: &Value) -> bool {
    token_ids(event["text"].as_str().unwrap_or_default()).is_empty()
        && event.get("blocks").is_none()
        && event.get("attachments").is_none()
}

/// Whether the event's rendered content invokes the bot. The native Eve channel retains its
/// explicit app_mention signal for legacy payloads omitting tokens, blocks and attachments;
/// rendered content is definitive evidence and overrides that signal.
pub fn slack_event_mentions_bot(event: &Value, bot_user_id: Option<&str>) -> bool {
    if bot_user_id.is_none() {
        return event["type"] == "app_mention"
            && (renders_any_user_mention(event) || legacy_app_mention(event));
    }
    let evidence = body(event, bot_user_id).max(attachment_mentions::classify(event, bot_user_id));
    match evidence {
        Evidence::Mention => true,
        Evidence::Literal => false,
        Evidence::None if event["type"] == "app_mention" => {
            renders_any_user_mention(event) || legacy_app_mention(event)
        }
        Evidence::None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn dense_inline_code_keeps_mentions_literal_without_cross_line_masking() {
        // Chat #1060's adversarial shape: many short inline spans followed by the
        // token that forces code masking. No timing assertion is needed; the native
        // bounded code-token regex has no repeated suffix-wide newline search.
        let dense = "`a`a".repeat(50_000);
        let literal = format!("{dense}`<@U_BOT>`");
        assert!(!slack_event_mentions_bot(
            &json!({"type":"app_mention","text":literal}),
            Some("U_BOT")
        ));
        assert!(slack_event_mentions_bot(
            &json!({"type":"app_mention","text":format!("{dense}`code\n<@U_BOT>`")}),
            Some("U_BOT")
        ));
        assert!(slack_event_mentions_bot(
            &json!({"type":"app_mention","text":format!("{dense}`<@U_BOT>` <@U_BOT>")}),
            Some("U_BOT")
        ));
    }

    #[test]
    fn literal_bot_references_do_not_invoke_even_when_slack_sends_app_mention() {
        for text in ["`<@U_BOT>`", "```\n<@U_BOT>\n```", "<@U_BOT>"] {
            let event = json!({"type":"app_mention","text":text,"blocks":[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"text","text":"@helper","style":{"code":true}}]}]}]});
            assert!(!slack_event_mentions_bot(&event, Some("U_BOT")));
        }
    }

    #[test]
    fn real_rich_text_and_layout_mentions_invoke_but_code_styled_users_do_not() {
        let mut event = json!({"type":"app_mention","text":"<@U_BOT>","blocks":[{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"user","user_id":"U_BOT"}]}]}]});
        assert!(slack_event_mentions_bot(&event, Some("U_BOT")));
        event["blocks"][0]["elements"][0]["elements"][0]["style"] = json!({"code":true});
        assert!(!slack_event_mentions_bot(&event, Some("U_BOT")));
        event["blocks"] =
            json!([{"type":"section","text":{"type":"mrkdwn","text":"<@U_BOT> investigate"}}]);
        assert!(slack_event_mentions_bot(&event, Some("U_BOT")));
    }

    #[test]
    fn enterprise_grid_unknown_ids_require_a_rendered_mention() {
        for bot in [Some("U_BOT"), None] {
            assert!(slack_event_mentions_bot(
                &json!({"type":"app_mention","text":"<@W_OTHER>"}),
                bot
            ));
            assert!(!slack_event_mentions_bot(
                &json!({"type":"app_mention","text":"`<@W_OTHER>`"}),
                bot
            ));
        }
    }
}
