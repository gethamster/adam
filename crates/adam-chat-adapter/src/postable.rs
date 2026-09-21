//! What a channel hands `ChatAdapter::post_message`/`edit_message`: markdown text or a `Card`
//! (`chat`'s `AdapterPostableMessage`, `Card`, `CardChild`, `Button`, `Actions`, `CardText`),
//! used by `chatSdkChannel.ts`'s HITL rendering (`renderInputRequests`) and completed-message
//! posting (`{ markdown }`).

use serde::{Deserialize, Serialize};

/// Visual treatment hint for a [`Button`] (`chatSdkChannel.test.ts`'s `style: "primary"`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ButtonStyle {
    Default,
    Primary,
    Danger,
}

/// One clickable button, normally inside a [`CardChild::Actions`] group.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Button {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<ButtonStyle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

/// `Button({ id, label, style, value })`.
pub struct ButtonInput {
    pub id: String,
    pub label: String,
    pub style: Option<ButtonStyle>,
    pub value: Option<String>,
}

pub fn button(input: ButtonInput) -> CardChild {
    CardChild::Button {
        button: Button {
            id: input.id,
            label: input.label,
            style: input.style,
            value: input.value,
        },
    }
}

/// One node inside a [`Card`] (`chat`'s `CardChild` union).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum CardChild {
    Text {
        content: String,
    },
    Actions {
        children: Vec<CardChild>,
    },
    Button {
        #[serde(flatten)]
        button: Button,
    },
}

/// `CardText(text)`.
pub fn card_text(content: impl Into<String>) -> CardChild {
    CardChild::Text {
        content: content.into(),
    }
}

/// `Actions(children)`.
pub fn actions(children: Vec<CardChild>) -> CardChild {
    CardChild::Actions { children }
}

/// A structured, provider-rendered message (`chat`'s `Card`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Card {
    pub children: Vec<CardChild>,
}

/// `Card({ children })`.
pub fn card(children: Vec<CardChild>) -> Card {
    Card { children }
}

/// What a channel posts through an adapter: plain/markdown text, or a structured [`Card`]
/// (`chat`'s `AdapterPostableMessage`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AdapterPostableMessage {
    Markdown { markdown: String },
    Card(Card),
}

impl AdapterPostableMessage {
    pub fn markdown(text: impl Into<String>) -> Self {
        AdapterPostableMessage::Markdown {
            markdown: text.into(),
        }
    }
}

impl From<Card> for AdapterPostableMessage {
    fn from(value: Card) -> Self {
        AdapterPostableMessage::Card(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_a_confirmation_card_the_way_render_input_requests_does() {
        let rendered = card(vec![
            card_text("Deploy?"),
            actions(vec![
                button(ButtonInput {
                    id: "eve_input:request-1:approve".into(),
                    label: "Approve".into(),
                    style: Some(ButtonStyle::Primary),
                    value: Some("approve".into()),
                }),
                button(ButtonInput {
                    id: "eve_input:request-1:cancel".into(),
                    label: "Cancel".into(),
                    style: Some(ButtonStyle::Danger),
                    value: Some("cancel".into()),
                }),
            ]),
        ]);
        let value = serde_json::to_value(AdapterPostableMessage::Card(rendered)).unwrap();
        assert_eq!(value["children"][0]["type"], "text");
        assert_eq!(value["children"][0]["content"], "Deploy?");
        assert_eq!(value["children"][1]["type"], "actions");
        assert_eq!(
            value["children"][1]["children"][0]["id"],
            "eve_input:request-1:approve"
        );
        assert_eq!(value["children"][1]["children"][0]["style"], "primary");
    }

    #[test]
    fn markdown_message_serializes_flat() {
        let value = serde_json::to_value(AdapterPostableMessage::markdown("done")).unwrap();
        assert_eq!(value, serde_json::json!({ "markdown": "done" }));
    }
}
