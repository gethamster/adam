//! The `chat` card element model re-exported by eve's Slack entry point
//! (`#compiled/chat/index.js`: `Card`, `Section`, `Actions`, `Button`, `LinkButton`, `Select`,
//! `RadioSelect`, `ExternalSelect`, `TextInput`, `Fields`, `Field`, `Image`, `Divider`,
//! `CardText`, `CardLink`, `Table`, `SelectOption`, `Modal`, `isCardElement`,
//! `cardChildToFallbackText`).
//!
//! eve vendors the compiled `chat` package at build time, so the element factories are
//! reconstructed here from their eve call sites and from what `blocks.test.ts` asserts about the
//! Block Kit they produce. They are pure data factories: authors build a [`CardElement`] and the
//! channel converts it at post time through [`crate::blocks::card_to_blocks`].

use serde::{Deserialize, Serialize};

/// Visual treatment hint for a [`ButtonElement`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ButtonStyle {
    /// Slack's default button.
    Default,
    /// Slack's green `primary` button.
    Primary,
    /// Slack's red `danger` button.
    Danger,
}

impl ButtonStyle {
    /// The Slack wire spelling, or `None` for the default treatment (Slack omits `style`).
    pub fn as_slack_style(self) -> Option<&'static str> {
        match self {
            ButtonStyle::Default => None,
            ButtonStyle::Primary => Some("primary"),
            ButtonStyle::Danger => Some("danger"),
        }
    }
}

/// Inline treatment of a [`CardChild::Text`] run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TextStyle {
    /// Rendered as a `section` with plain mrkdwn.
    #[default]
    Plain,
    /// Rendered as a `section` wrapped in Slack's single-star bold.
    Bold,
    /// Rendered as a `context` block.
    Muted,
}

/// Column alignment carried by a [`TableElement`]. Slack's `data_table` block has no alignment
/// field, so it only affects the fixed-width mrkdwn fallback.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TableAlignment {
    /// Left-aligned (the default).
    #[default]
    Left,
    /// Centered.
    Center,
    /// Right-aligned.
    Right,
}

/// One option of a [`SelectElement`] / [`RadioSelectElement`] (`SelectOption`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectOptionElement {
    /// User-facing label.
    pub label: String,
    /// Stable value submitted back to the app.
    pub value: String,
    /// Optional secondary line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// `SelectOption({ label, value })`.
pub fn select_option(label: impl Into<String>, value: impl Into<String>) -> SelectOptionElement {
    SelectOptionElement {
        label: label.into(),
        value: value.into(),
        description: None,
    }
}

/// One clickable button (`Button`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ButtonElement {
    /// `action_id` submitted back to the app.
    pub id: String,
    /// Button label.
    pub label: String,
    /// Visual treatment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<ButtonStyle>,
    /// Optional `value` carried alongside the click.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// Slack-only display restriction. Handlers must independently authorize the actor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visible_to: Option<Vec<String>>,
}

/// One link button (`LinkButton`). `id` is optional; [`crate::blocks::card_to_blocks`] mints
/// `link:<url>` when absent so the action id stays stable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkButtonElement {
    /// Explicit `action_id`, when the author supplied one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Destination URL.
    pub url: String,
    /// Button label.
    pub label: String,
    /// Visual treatment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<ButtonStyle>,
    /// Slack-only display restriction; this does not authorize an action.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visible_to: Option<Vec<String>>,
}

/// A static single-select menu (`Select`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectElement {
    /// `action_id`.
    pub id: String,
    /// Placeholder / accessibility label.
    pub label: String,
    /// Selectable options.
    pub options: Vec<SelectOptionElement>,
    /// Value of the option pre-selected on render.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_option: Option<String>,
}

/// A radio-button group (`RadioSelect`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RadioSelectElement {
    /// `action_id`.
    pub id: String,
    /// Accessibility label.
    pub label: String,
    /// Selectable options.
    pub options: Vec<SelectOptionElement>,
    /// Value of the option pre-selected on render.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_option: Option<String>,
}

/// An externally-populated select menu (`ExternalSelect`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalSelectElement {
    /// `action_id`.
    pub id: String,
    /// Placeholder / accessibility label.
    pub label: String,
    /// Characters typed before Slack queries the app.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_query_length: Option<u32>,
}

/// A plain-text input (`TextInput`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextInputElement {
    /// `action_id`.
    pub id: String,
    /// Field label.
    pub label: String,
    /// Placeholder shown while empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placeholder: Option<String>,
    /// Whether the control accepts multiple lines.
    #[serde(default)]
    pub multiline: bool,
    /// Value pre-filled on render.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_value: Option<String>,
}

/// One labelled field inside a [`CardChild::Fields`] group (`Field`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldElement {
    /// Field label, rendered bold above the value.
    pub label: String,
    /// Field value.
    pub value: String,
}

/// `Field({ label, value })`.
pub fn field(label: impl Into<String>, value: impl Into<String>) -> FieldElement {
    FieldElement {
        label: label.into(),
        value: value.into(),
    }
}

/// One interactive element inside a [`CardChild::Actions`] group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ActionsChild {
    /// `Button(...)`.
    Button(ButtonElement),
    /// `LinkButton(...)`.
    LinkButton(LinkButtonElement),
    /// `Select(...)`.
    Select(SelectElement),
    /// `RadioSelect(...)`.
    RadioSelect(RadioSelectElement),
    /// `ExternalSelect(...)`.
    ExternalSelect(ExternalSelectElement),
    /// `TextInput(...)`.
    TextInput(TextInputElement),
}

/// A table (`Table`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableElement {
    /// Header row.
    pub headers: Vec<String>,
    /// Body rows.
    pub rows: Vec<Vec<String>>,
    /// Caption; eve's factory defaults it to `"Table"`.
    pub caption: String,
    /// Per-column alignment for the mrkdwn fallback.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alignment: Vec<TableAlignment>,
}

/// `Table({ headers, rows })` with eve's default `"Table"` caption.
pub fn table(headers: Vec<String>, rows: Vec<Vec<String>>) -> CardChild {
    CardChild::Table(TableElement {
        headers,
        rows,
        caption: "Table".to_string(),
        alignment: Vec::new(),
    })
}

/// One node inside a [`CardElement`] (`CardChild`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum CardChild {
    /// `CardText(content, { style })`.
    Text {
        /// Text content, interpreted as mrkdwn.
        content: String,
        /// Inline treatment.
        #[serde(default)]
        style: TextStyle,
    },
    /// `CardLink({ url, label })`, rendered as a mrkdwn section containing a Slack link.
    Link {
        /// Destination URL.
        url: String,
        /// Link label.
        label: String,
    },
    /// `Actions([...])`.
    Actions {
        /// The interactive elements.
        children: Vec<ActionsChild>,
    },
    /// `Divider()`.
    Divider,
    /// `Image({ url, alt })`.
    Image {
        /// Image URL.
        url: String,
        /// Alt text.
        alt: String,
    },
    /// `Fields([...])`.
    Fields {
        /// The labelled fields.
        children: Vec<FieldElement>,
    },
    /// `Section([...])`: a grouping node whose children are flattened into the block sequence.
    Section {
        /// Grouped children.
        children: Vec<CardChild>,
    },
    /// `Table({...})`.
    Table(TableElement),
}

/// A structured, provider-rendered message (`Card`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CardElement {
    /// Rendered as a Slack `header` block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Rendered as a Slack `context` block below the header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtitle: Option<String>,
    /// Card body.
    pub children: Vec<CardChild>,
}

/// A modal (`Modal`). The Slack channel builds its own freeform-answer modal JSON, so this type
/// exists for parity with the re-exported factory rather than for the framework's own use.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModalElement {
    /// Modal title.
    pub title: String,
    /// `callback_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Submit button label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit_label: Option<String>,
    /// Close button label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_label: Option<String>,
    /// Round-tripped metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_metadata: Option<String>,
    /// Modal body.
    pub children: Vec<CardChild>,
}

/// `Card({ title, subtitle, children })`.
pub fn card(children: Vec<CardChild>) -> CardElement {
    CardElement {
        title: None,
        subtitle: None,
        children,
    }
}

/// `CardText(content)`.
pub fn card_text(content: impl Into<String>) -> CardChild {
    CardChild::Text {
        content: content.into(),
        style: TextStyle::Plain,
    }
}

/// `CardText(content, { style })`.
pub fn card_text_styled(content: impl Into<String>, style: TextStyle) -> CardChild {
    CardChild::Text {
        content: content.into(),
        style,
    }
}

/// `CardLink({ url, label })`.
pub fn card_link(url: impl Into<String>, label: impl Into<String>) -> CardChild {
    CardChild::Link {
        url: url.into(),
        label: label.into(),
    }
}

/// `Actions([...])`.
pub fn actions(children: Vec<ActionsChild>) -> CardChild {
    CardChild::Actions { children }
}

/// `Divider()`.
pub fn divider() -> CardChild {
    CardChild::Divider
}

/// `Image({ url, alt })`.
pub fn image(url: impl Into<String>, alt: impl Into<String>) -> CardChild {
    CardChild::Image {
        url: url.into(),
        alt: alt.into(),
    }
}

/// `Fields([...])`.
pub fn fields(children: Vec<FieldElement>) -> CardChild {
    CardChild::Fields { children }
}

/// `Section([...])`.
pub fn section(children: Vec<CardChild>) -> CardChild {
    CardChild::Section { children }
}

/// `Button({ id, label, style, value })`.
pub fn button(id: impl Into<String>, label: impl Into<String>) -> ActionsChild {
    ActionsChild::Button(ButtonElement {
        visible_to: None,
        id: id.into(),
        label: label.into(),
        style: None,
        value: None,
    })
}

/// `LinkButton({ url, label })`.
pub fn link_button(url: impl Into<String>, label: impl Into<String>) -> ActionsChild {
    ActionsChild::LinkButton(LinkButtonElement {
        visible_to: None,
        id: None,
        url: url.into(),
        label: label.into(),
        style: None,
    })
}

/// `isCardElement(value)`: adam models the union in the type system, so a value that is already a
/// [`CardElement`] always satisfies it. Kept as a named helper so the port maps 1:1 onto eve's
/// `normalizePostInput`.
pub fn is_card_element(_value: &CardElement) -> bool {
    true
}

/// `cardChildToFallbackText(child)`: the plain-text projection used for Slack's notification
/// `text` field. Returns an empty string for children that carry no readable text.
pub fn card_child_to_fallback_text(child: &CardChild) -> String {
    match child {
        CardChild::Text { content, .. } => content.clone(),
        CardChild::Link { url, label } => {
            if label.is_empty() {
                url.clone()
            } else {
                format!("{label} ({url})")
            }
        }
        CardChild::Divider => String::new(),
        CardChild::Image { alt, .. } => alt.clone(),
        CardChild::Fields { children } => children
            .iter()
            .map(|field| format!("{}: {}", field.label, field.value))
            .collect::<Vec<_>>()
            .join("\n"),
        CardChild::Actions { children } => children
            .iter()
            .map(|child| match child {
                ActionsChild::Button(button) => button.label.clone(),
                ActionsChild::LinkButton(button) => button.label.clone(),
                ActionsChild::Select(select) => select.label.clone(),
                ActionsChild::RadioSelect(select) => select.label.clone(),
                ActionsChild::ExternalSelect(select) => select.label.clone(),
                ActionsChild::TextInput(input) => input.label.clone(),
            })
            .filter(|label| !label.is_empty())
            .map(|label| format!("[{label}]"))
            .collect::<Vec<_>>()
            .join(" "),
        CardChild::Section { children } => children
            .iter()
            .map(card_child_to_fallback_text)
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        CardChild::Table(table) => {
            let mut lines = Vec::new();
            if !table.headers.is_empty() {
                lines.push(table.headers.join(" | "));
            }
            for row in &table.rows {
                lines.push(row.join(" | "));
            }
            lines.join("\n")
        }
    }
}

/// One file handed to Slack's upload flow (`chat`'s `FileUpload`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileUpload {
    /// Raw file bytes.
    pub data: Vec<u8>,
    /// File name shown in Slack.
    pub filename: String,
    /// MIME type, when the caller knows it.
    pub mime_type: Option<String>,
}

impl FileUpload {
    /// `{ data, filename }` without a declared MIME type.
    pub fn new(filename: impl Into<String>, data: impl Into<Vec<u8>>) -> Self {
        Self {
            data: data.into(),
            filename: filename.into(),
            mime_type: None,
        }
    }

    /// `{ data, filename, mimeType }`.
    pub fn with_mime_type(mut self, mime_type: impl Into<String>) -> Self {
        self.mime_type = Some(mime_type.into());
        self
    }
}
