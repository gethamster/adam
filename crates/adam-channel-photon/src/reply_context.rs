use adam_channel_chat::QuotedMessage;
use adam_chat_adapter::Message;
use serde_json::Value;

/// Extracts the quoted target from either a webhook preview or a Spectrum gateway message.
pub fn photon_quoted_message(message: &Message) -> Option<QuotedMessage> {
    let content = &message.raw["content"];
    if content["type"] != "reply" {
        return None;
    }
    let target = &content["target"];
    let id = target["id"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 512 && !id.chars().any(char::is_control))?;
    let text = target["contentPreview"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| spectrum_text(&target["content"], 0));
    Some(QuotedMessage {
        id: id.into(),
        text,
        from_agent: match target["direction"].as_str() {
            Some("outbound") => Some(true),
            Some("inbound") => Some(false),
            _ => None,
        },
    })
}

fn spectrum_text(content: &Value, depth: usize) -> Option<String> {
    if depth >= 32 {
        return None;
    }
    match content["type"].as_str() {
        Some("text") => content["text"].as_str().map(str::to_owned),
        Some("reply") => spectrum_text(&content["content"], depth + 1),
        Some("group") => {
            let values = content["items"]
                .as_array()?
                .iter()
                .filter_map(|item| spectrum_text(&item["content"], depth + 1))
                .filter(|text| !text.is_empty())
                .collect::<Vec<_>>();
            (!values.is_empty()).then(|| values.join("\n"))
        }
        _ => None,
    }
}
