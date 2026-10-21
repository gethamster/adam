//! Rendered author-attachment evidence; fallback and unfurls never override visible content.
use super::{Evidence, blocks, matches, mrkdwn};
use serde_json::Value;

pub(super) fn classify(event: &Value, id: Option<&str>) -> Evidence {
    event["attachments"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|attachment| {
            attachment["is_msg_unfurl"] != true
                && attachment["is_app_unfurl"] != true
                && !["from_url", "original_url"].iter().any(|key| {
                    attachment[*key]
                        .as_str()
                        .is_some_and(|value| !value.is_empty())
                })
        })
        .map(|attachment| classify_one(attachment, id))
        .max()
        .unwrap_or(Evidence::None)
}

fn classify_one(attachment: &Value, id: Option<&str>) -> Evidence {
    if attachment["blocks"]
        .as_array()
        .is_some_and(|blocks| !blocks.is_empty())
    {
        return blocks(&attachment["blocks"], id, false);
    }
    legacy_parts(attachment)
        .iter()
        .map(|(text, marked)| {
            if *marked {
                mrkdwn(text, id)
            } else if matches(text, id) {
                Evidence::Mention
            } else {
                Evidence::None
            }
        })
        .max()
        .unwrap_or(Evidence::None)
}

fn legacy_parts(attachment: &Value) -> Vec<(String, bool)> {
    let marked = |key: &str| {
        attachment["mrkdwn_in"]
            .as_array()
            .is_some_and(|fields| fields.iter().any(|field| field == key))
    };
    let mut parts = Vec::new();
    push(
        &mut parts,
        trimmed(&attachment["pretext"]),
        marked("pretext"),
    );
    if let Some(title) = title_part(attachment) {
        parts.push((title, false));
    }
    push(&mut parts, trimmed(&attachment["text"]), marked("text"));
    for field in attachment["fields"].as_array().into_iter().flatten() {
        let text = match (trimmed(&field["title"]), trimmed(&field["value"])) {
            (Some(title), Some(value)) => Some(format!("{title}: {value}")),
            (title, value) => title.or(value).map(str::to_string),
        };
        if let Some(text) = text {
            parts.push((text, marked("fields")));
        }
    }
    if parts.is_empty() {
        push(&mut parts, trimmed(&attachment["fallback"]), false);
    }
    parts
}

fn title_part(attachment: &Value) -> Option<String> {
    let title = trimmed(&attachment["title"]);
    let Some(link) = trimmed(&attachment["title_link"]) else {
        return title.map(str::to_string);
    };
    let title = title.map(|text| {
        text.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    });
    Some(title.map_or_else(|| format!("<{link}>"), |title| format!("<{link}|{title}>")))
}

fn trimmed(value: &Value) -> Option<&str> {
    value
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn push(parts: &mut Vec<(String, bool)>, text: Option<&str>, marked: bool) {
    if let Some(text) = text {
        parts.push((text.to_string(), marked));
    }
}
