use super::{SlackLayoutItem, SlackLayoutText, render_text_with};
use serde_json::Value;

pub(super) fn parse(block: &Value) -> Option<SlackLayoutItem> {
    let rows: Vec<_> = block["rows"]
        .as_array()?
        .iter()
        .filter_map(Value::as_array)
        .filter(|row| !row.is_empty())
        .collect();
    let first = rows.first()?;
    let headerless = block["type"] == "table" && !first.iter().any(has_bold);
    Some(SlackLayoutItem::Table {
        rows: rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|cell| {
                        if cell["type"] == "raw_text" {
                            SlackLayoutText::PlainText(
                                cell["text"].as_str().unwrap_or_default().to_string(),
                            )
                        } else {
                            SlackLayoutText::Mrkdwn(blocktext(cell))
                        }
                    })
                    .collect()
            })
            .collect(),
        headerless,
    })
}

fn has_bold(value: &Value) -> bool {
    value["style"]["bold"] == true
        || value["elements"]
            .as_array()
            .is_some_and(|elements| elements.iter().any(has_bold))
}

fn blocktext(value: &Value) -> String {
    let Some(kind) = value["type"].as_str() else {
        return String::new();
    };
    let string = |key: &str| value[key].as_str().unwrap_or_default();
    match kind {
        "link" if !string("url").is_empty() => {
            return if string("text").is_empty() {
                format!("<{}>", string("url"))
            } else {
                format!("<{}|{}>", string("url"), string("text"))
            };
        }
        "emoji" => {
            return if string("name").is_empty() {
                String::new()
            } else {
                format!(":{}:", string("name"))
            };
        }
        "user" => return token(string("user_id"), "<@", ">"),
        "channel" => return token(string("channel_id"), "<#", ">"),
        "usergroup" => return token(string("usergroup_id"), "<!subteam^", ">"),
        "broadcast" => return token(string("range"), "@", ""),
        "color" => return string("value").to_string(),
        "team" => return string("team_id").to_string(),
        "date" => return date(value),
        _ => {}
    }
    for key in ["text", "label", "url", "file_id"] {
        if let Some(text) = value[key].as_str() {
            return text.to_string();
        }
    }
    if matches!(
        value.get("value"),
        Some(Value::String(_) | Value::Number(_) | Value::Bool(_))
    ) {
        return value["value"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| value["value"].to_string());
    }
    value["elements"]
        .as_array()
        .map(|elements| {
            elements.iter().map(blocktext).collect::<Vec<_>>().join(
                if matches!(kind, "rich_text" | "rich_text_list") {
                    "\n"
                } else {
                    ""
                },
            )
        })
        .unwrap_or_default()
}

fn token(id: &str, prefix: &str, suffix: &str) -> String {
    if id.is_empty() {
        String::new()
    } else {
        format!("{prefix}{id}{suffix}")
    }
}

fn date(value: &Value) -> String {
    if let Some(fallback) = value["fallback"].as_str().filter(|text| !text.is_empty()) {
        return fallback.to_string();
    }
    value["timestamp"]
        .as_i64()
        .and_then(|timestamp| chrono::DateTime::from_timestamp(timestamp, 0))
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

pub(super) fn markdown(
    rows: &[Vec<SlackLayoutText>],
    headerless: bool,
    convert: &dyn Fn(&str) -> String,
) -> String {
    let width = rows.iter().map(Vec::len).max().unwrap_or(0);
    let line = |row: &[SlackLayoutText]| {
        format!(
            "| {} |",
            (0..width)
                .map(|index| row
                    .get(index)
                    .map(|text| render_text_with(text, convert))
                    .map(table_cell)
                    .unwrap_or_default())
                .collect::<Vec<_>>()
                .join(" | ")
        )
    };
    let mut lines = Vec::new();
    let remaining = if headerless {
        lines.push(line(&[]));
        rows
    } else if let Some((first, remaining)) = rows.split_first() {
        lines.push(line(first));
        remaining
    } else {
        return String::new();
    };
    lines.push(format!("| {} |", vec!["---"; width].join(" | ")));
    lines.extend(remaining.iter().map(|row| line(row)));
    lines.join("\n")
}

fn table_cell(text: String) -> String {
    let mut result = String::with_capacity(text.len());
    let mut backslashes = 0;
    for character in text.chars() {
        if character == '|' && backslashes % 2 == 0 {
            result.push('\\');
        }
        if character == '\n' {
            result.push_str("<br>");
        } else {
            result.push(character);
        }
        backslashes = if character == '\\' {
            backslashes + 1
        } else {
            0
        };
    }
    result
}
