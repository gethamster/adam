//! GitLab's complete markdown card surface, without changing historical shared Card payloads.
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GitLabTextStyle {
    #[default]
    Normal,
    Bold,
    Muted,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum GitLabCardChild {
    Text {
        content: String,
        #[serde(default)]
        style: GitLabTextStyle,
    },
    Fields {
        fields: Vec<(String, String)>,
    },
    Actions {
        children: Vec<GitLabCardChild>,
    },
    Section {
        children: Vec<GitLabCardChild>,
    },
    Image {
        url: String,
        alt: String,
    },
    Link {
        label: String,
        url: String,
    },
    Button {
        label: String,
    },
    Divider,
    Chart {
        title: String,
        chart: crate::GitLabChart,
    },
    TextInput {
        label: String,
    },
    Table {
        headers: Vec<String>,
        rows: Vec<Vec<String>>,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitLabCard {
    pub title: Option<String>,
    pub subtitle: Option<String>,
    pub image_url: Option<String>,
    #[serde(default)]
    pub children: Vec<GitLabCardChild>,
}

fn escape(text: &str) -> String {
    text.chars()
        .flat_map(|c| {
            if matches!(c, '\\' | '*' | '_' | '[' | ']') {
                vec!['\\', c]
            } else {
                vec![c]
            }
        })
        .collect()
}
fn destination(url: &str) -> String {
    url.chars()
        .map(|c| {
            if c.is_whitespace() || matches!(c, '(' | ')' | '<' | '>') {
                c.to_string().bytes().map(|b| format!("%{b:02X}")).collect()
            } else {
                c.to_string()
            }
        })
        .collect()
}
fn table_cell(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace("\r\n", "\n")
        .replace(['\r', '\n'], " ")
}
fn table(headers: &[String], rows: &[Vec<String>]) -> String {
    let row = |cells: Vec<String>| format!("| {} |", cells.join(" | "));
    let mut lines = vec![
        row(headers.iter().map(|s| table_cell(s)).collect()),
        row(vec!["---".into(); headers.len()]),
    ];
    lines.extend(
        rows.iter()
            .map(|cells| row(cells.iter().map(|s| table_cell(s)).collect())),
    );
    lines.join("\n")
}

fn child(child: &GitLabCardChild) -> String {
    match child {
        GitLabCardChild::Text { content, style } => match style {
            GitLabTextStyle::Normal => content.clone(),
            GitLabTextStyle::Bold => format!("**{content}**"),
            GitLabTextStyle::Muted => format!("_{content}_"),
        },
        GitLabCardChild::Fields { fields } => fields
            .iter()
            .map(|(label, value)| format!("**{}:** {}", escape(label), escape(value)))
            .collect::<Vec<_>>()
            .join("\n"),
        GitLabCardChild::Actions { children } => children
            .iter()
            .map(self::child)
            .collect::<Vec<_>>()
            .join(" • "),
        GitLabCardChild::Section { children } => children
            .iter()
            .map(self::child)
            .collect::<Vec<_>>()
            .join("\n"),
        GitLabCardChild::Image { url, alt } => format!("![{}]({})", escape(alt), destination(url)),
        GitLabCardChild::Link { label, url } => {
            format!("[{}]({})", escape(label), destination(url))
        }
        GitLabCardChild::Button { label } => format!("**[{}]**", escape(label)),
        GitLabCardChild::Divider => "---".into(),
        GitLabCardChild::Chart { title, chart } => chart.render(title),
        GitLabCardChild::TextInput { label } => label.clone(),
        GitLabCardChild::Table { headers, rows } => table(headers, rows),
    }
}
impl GitLabCard {
    /// Pass this lossless GLFM body to the ordinary Chat post/edit methods or post_with_files.
    pub fn render(&self) -> String {
        let mut lines = Vec::new();
        if let Some(title) = self.title.as_ref().filter(|s| !s.is_empty()) {
            lines.push(format!("**{}**", escape(title)));
        }
        if let Some(subtitle) = self.subtitle.as_ref().filter(|s| !s.is_empty()) {
            lines.push(escape(subtitle));
        }
        if !lines.is_empty() && !self.children.is_empty() {
            lines.push(String::new());
        }
        if let Some(image) = self.image_url.as_ref().filter(|s| !s.is_empty()) {
            lines.push(format!("![]({})", destination(image)));
            lines.push(String::new());
        }
        lines.push(
            self.children
                .iter()
                .map(child)
                .collect::<Vec<_>>()
                .join("\n\n"),
        );
        // No trailing spacer for cards containing only a title/subtitle.
        if self.children.is_empty() && self.image_url.is_none() {
            lines.pop();
        }
        crate::emoji::placeholders(&lines.join("\n"))
    }
}

fn shared_child(node: &adam_chat_adapter::CardChild) -> GitLabCardChild {
    match node {
        adam_chat_adapter::CardChild::Text { content } => GitLabCardChild::Text {
            content: content.clone(),
            style: GitLabTextStyle::Normal,
        },
        adam_chat_adapter::CardChild::Button { button } => GitLabCardChild::Button {
            label: button.label.clone(),
        },
        adam_chat_adapter::CardChild::Actions { children } => GitLabCardChild::Actions {
            children: children.iter().map(shared_child).collect(),
        },
    }
}
pub(crate) fn render_shared(children: &[adam_chat_adapter::CardChild]) -> String {
    GitLabCard {
        children: children.iter().map(shared_child).collect(),
        ..Default::default()
    }
    .render()
}
