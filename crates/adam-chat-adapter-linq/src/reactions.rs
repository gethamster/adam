//! Normalization of the pinned Linq adapter's reaction.added/reaction.removed envelopes.
use adam_chat_adapter::{Author, ChatAdapterError, ChatResult, IsBot, ReactionInput};
use serde_json::Value;
fn invalid() -> ChatAdapterError {
    ChatAdapterError::Other("Invalid Linq reaction payload.".into())
}
fn id(value: &Value) -> ChatResult<&str> {
    value
        .as_str()
        .filter(|value| {
            !value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
        })
        .ok_or_else(invalid)
}
pub(crate) fn parse(body: &Value) -> ChatResult<Option<ReactionInput>> {
    let data = &body["data"];
    let kind = data["reaction_type"].as_str().ok_or_else(invalid)?;
    let (emoji, raw) = match kind {
        "love" => ("heart", "love"),
        "like" => ("thumbs_up", "like"),
        "dislike" => ("thumbs_down", "dislike"),
        "laugh" => ("laugh", "laugh"),
        "emphasize" => ("exclamation", "emphasize"),
        "question" => ("question", "question"),
        "custom" => {
            let glyph = id(&data["custom_emoji"])?;
            if !adam_chat_adapter::is_single_emoji(glyph) {
                return Err(invalid());
            }
            (glyph, glyph)
        }
        _ => return Ok(None),
    };
    let chat = id(&data["chat_id"])?;
    if chat.contains(':') {
        return Err(invalid());
    }
    let sender = &data["from_handle"];
    let sender_id = sender["id"]
        .as_str()
        .or(sender["handle"].as_str())
        .or(data["from"].as_str())
        .filter(|value| {
            !value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
        })
        .ok_or_else(invalid)?;
    let name = sender["handle"]
        .as_str()
        .or(data["from"].as_str())
        .unwrap_or(sender_id);
    let is_me = data["is_from_me"] == true || sender["is_me"] == true;
    Ok(Some(ReactionInput {
        adapter_name: "linq".into(),
        added: body["event_type"] == "reaction.added",
        emoji: emoji.into(),
        raw_emoji: raw.into(),
        message_id: id(&data["message_id"])?.into(),
        thread_id: format!("linq:{chat}"),
        user: Author {
            user_id: sender_id.into(),
            user_name: name.into(),
            full_name: name.into(),
            is_bot: IsBot::Known(is_me),
            is_me,
            ..Default::default()
        },
        raw: body.clone(),
        message: None,
    }))
}
