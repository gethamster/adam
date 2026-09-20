//! `subagents/handles/prompt.ts`.

use adam_protocol::{ModelMessage, UserMessageContent};
use serde::{Deserialize, Serialize};

use crate::handles::store::{AgentHandle, AgentHandleStore};

/// Label prefixing every framework-injected agents announcement.
pub const AGENTS_SNIPPET_LABEL: &str = "[Agents]";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentAvailability {
    Available,
    Busy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentTaskStatus {
    Working,
    InputRequired,
}

/// Model-safe projection of one persistent task-mode agent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentView {
    pub availability: AgentAvailability,
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_line: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_status: Option<AgentTaskStatus>,
}

/// The resumable handles: the only phases the model may continue.
pub fn project_parked_agent_handles(store: &AgentHandleStore) -> Vec<AgentHandle> {
    store
        .handles
        .iter()
        .filter(|handle| {
            matches!(
                handle,
                AgentHandle::Available { .. } | AgentHandle::Parked { .. }
            )
        })
        .cloned()
        .collect()
}

/// Renders the model-visible agent listing. Only idle handles appear.
pub fn render_agents_snippet(store: &AgentHandleStore) -> String {
    let agents = project_parked_agent_handles(store)
        .into_iter()
        .map(|handle| {
            let status = match &handle {
                AgentHandle::Parked { last_status, .. } => last_status.clone(),
                _ => "(available)".to_string(),
            };
            let identity = handle.identity();
            format!(
                "<agent id=\"{}\" name=\"{}\">{}</agent>",
                escape_xml(&identity.id),
                escape_xml(&identity.name),
                escape_xml(if status.is_empty() {
                    "(no status)"
                } else {
                    &status
                })
            )
        });
    std::iter::once(AGENTS_SNIPPET_LABEL.to_string())
        .chain(std::iter::once("<agents>".to_string()))
        .chain(agents)
        .chain(std::iter::once("</agents>".to_string()))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Renders task-derived availability without exposing private addresses.
pub fn render_agent_views_snippet(views: &[AgentView]) -> String {
    let agents = views.iter().map(|view| {
        let task = match (&view.task_id, &view.task_status) {
            (Some(task_id), Some(status)) => format!(
                " taskId=\"{}\" taskStatus=\"{}\"",
                escape_xml(task_id),
                match status {
                    AgentTaskStatus::Working => "working",
                    AgentTaskStatus::InputRequired => "input_required",
                }
            ),
            _ => String::new(),
        };
        let availability = match view.availability {
            AgentAvailability::Available => "available",
            AgentAvailability::Busy => "busy",
        };
        let status = view.status_line.clone().unwrap_or_else(|| {
            if view.availability == AgentAvailability::Busy {
                "(busy)"
            } else {
                "(available)"
            }
            .to_string()
        });
        format!(
            "<agent id=\"{}\" name=\"{}\" availability=\"{availability}\"{task}>{}</agent>",
            escape_xml(&view.id),
            escape_xml(&view.name),
            escape_xml(&status)
        )
    });
    std::iter::once(AGENTS_SNIPPET_LABEL.to_string())
        .chain(std::iter::once("<agents>".to_string()))
        .chain(agents)
        .chain(std::iter::once("</agents>".to_string()))
        .collect::<Vec<_>>()
        .join("\n")
}

/// An append-only announcement when the visible handle listing changed since the last one in
/// history, or `None` when it is unchanged.
pub fn resolve_agents_announcement(
    agent_views: Option<&[AgentView]>,
    messages: &[ModelMessage],
    store: Option<&AgentHandleStore>,
) -> Option<String> {
    let latest = messages.iter().rev().find_map(|message| match message {
        ModelMessage::User {
            content: UserMessageContent::Text(text),
            ..
        } if text.starts_with(AGENTS_SNIPPET_LABEL) => Some(text.as_str()),
        _ => None,
    });
    let empty = AgentHandleStore::default();
    let store = store.unwrap_or(&empty);
    let visible_count = agent_views
        .map(|views| views.len())
        .unwrap_or_else(|| project_parked_agent_handles(store).len());
    if latest.is_none() && visible_count == 0 {
        return None;
    }
    let rendered = match agent_views {
        None => render_agents_snippet(store),
        Some(views) => render_agent_views_snippet(views),
    };
    (latest != Some(rendered.as_str())).then_some(rendered)
}

fn escape_xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}
