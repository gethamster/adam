//! Bounded backward pagination over Slack's oldest-first reply pages (vercel/chat#1020).
use super::*;
use std::collections::{HashSet, VecDeque};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SlackThreadRepliesPage {
    pub messages: Vec<JsonObject>,
    /// Timestamp of the oldest returned message, used as the next call's exclusive `before` bound.
    pub next_cursor: Option<String>,
}

fn retained_limit(limit: u32, before: Option<&str>) -> Result<usize, crate::BoxError> {
    let limit = usize::try_from(limit)
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or("Slack history limit must be positive.")?;
    if before.is_some_and(|value| {
        value.len() > 64
            || value
                .bytes()
                .any(|byte| !byte.is_ascii_digit() && byte != b'.')
    }) {
        return Err("Invalid Slack history timestamp cursor.".into());
    }
    limit
        .checked_add(1)
        .ok_or_else(|| "Slack history limit is too large.".into())
}

struct HistoryTail {
    messages: VecDeque<JsonObject>,
    parent_seen: bool,
    retained_limit: usize,
}
impl HistoryTail {
    fn append(
        &mut self,
        response: &SlackApiResponse,
        options: &SlackThreadRepliesOptions,
        before: Option<&str>,
    ) -> Result<(), crate::BoxError> {
        for message in response
            .get("messages")
            .and_then(JsonValue::as_array)
            .into_iter()
            .flatten()
            .filter_map(JsonValue::as_object)
        {
            let timestamp = message.get("ts").and_then(JsonValue::as_str);
            if timestamp == Some(options.ts.as_str()) {
                if self.parent_seen {
                    continue;
                }
                self.parent_seen = true;
            }
            if before.is_some_and(|before| timestamp.is_none_or(|timestamp| timestamp >= before)) {
                continue;
            }
            if message
                .get("channel")
                .and_then(JsonValue::as_str)
                .is_some_and(|channel| channel != options.channel)
            {
                return Err("Slack history returned a foreign channel.".into());
            }
            self.messages.push_back(message.clone());
            if self.messages.len() > self.retained_limit {
                self.messages.pop_front();
            }
        }
        Ok(())
    }
    fn finish(mut self) -> SlackThreadRepliesPage {
        let older_remain = self.messages.len() == self.retained_limit;
        if older_remain {
            self.messages.pop_front();
        }
        let next_cursor = if older_remain {
            self.messages
                .front()
                .and_then(|message| message.get("ts"))
                .and_then(JsonValue::as_str)
                .map(str::to_owned)
        } else {
            None
        };
        SlackThreadRepliesPage {
            messages: self.messages.into_iter().collect(),
            next_cursor,
        }
    }
}

fn next_cursor(
    response: &SlackApiResponse,
    seen: &mut HashSet<String>,
) -> Result<Option<String>, crate::BoxError> {
    let next = response
        .get("response_metadata")
        .and_then(|metadata| metadata.get("next_cursor"))
        .and_then(JsonValue::as_str)
        .filter(|cursor| !cursor.is_empty());
    let Some(next) = next else {
        return Ok(None);
    };
    if next.len() > 2048 || next.chars().any(char::is_control) || !seen.insert(next.to_owned()) {
        return Err("Slack history returned an invalid or repeated pagination cursor.".into());
    }
    Ok(Some(next.to_owned()))
}

/// Reads the newest `limit` replies before an optional exclusive message timestamp.
/// All provider pages are traversed; only `limit + 1` raw messages are retained between calls.
/// Later-page failures and cursor cycles fail the entire read rather than returning partial history.
pub async fn fetch_slack_thread_replies_before(
    options: &SlackThreadRepliesOptions,
    before: Option<&str>,
) -> Result<SlackThreadRepliesPage, crate::BoxError> {
    let before = before.filter(|value| !value.is_empty());
    let mut tail = HistoryTail {
        messages: VecDeque::new(),
        parent_seen: false,
        retained_limit: retained_limit(options.limit, before)?,
    };
    let mut cursor = None;
    let mut seen = HashSet::new();
    loop {
        let body = json!({
            "channel": options.channel, "ts": options.ts, "limit": 1000,
            "latest": before, "cursor": cursor, "inclusive": false,
        });
        let response = call_slack_api("conversations.replies", &body, &options.api).await?;
        assert_slack_ok("conversations.replies", &response)?;
        tail.append(&response, options, before)?;
        cursor = next_cursor(&response, &mut seen)?;
        if cursor.is_none() {
            break;
        }
    }
    Ok(tail.finish())
}

/// Reads one oldest-first provider page using Slack's opaque native cursor.
/// Unlike backward reads, this does not scan the rest of the thread.
pub async fn fetch_slack_thread_replies_forward(
    options: &SlackThreadRepliesOptions,
    cursor: Option<&str>,
) -> Result<SlackThreadRepliesPage, crate::BoxError> {
    retained_limit(options.limit, None)?;
    let cursor = cursor.filter(|value| !value.is_empty());
    if cursor.is_some_and(|value| value.len() > 2048 || value.chars().any(char::is_control)) {
        return Err("Invalid Slack history pagination cursor.".into());
    }
    let response = call_slack_api(
        "conversations.replies",
        &json!({"channel":options.channel,"ts":options.ts,"limit":options.limit,"cursor":cursor}),
        &options.api,
    )
    .await?;
    assert_slack_ok("conversations.replies", &response)?;
    let messages = response
        .get("messages")
        .and_then(JsonValue::as_array)
        .into_iter()
        .flatten()
        .filter_map(JsonValue::as_object)
        .cloned()
        .collect::<Vec<_>>();
    if messages.iter().any(|message| {
        message
            .get("channel")
            .and_then(JsonValue::as_str)
            .is_some_and(|channel| channel != options.channel)
    }) {
        return Err("Slack history returned a foreign channel.".into());
    }
    let mut seen = cursor.into_iter().map(str::to_owned).collect();
    Ok(SlackThreadRepliesPage {
        messages,
        next_cursor: next_cursor(&response, &mut seen)?,
    })
}
