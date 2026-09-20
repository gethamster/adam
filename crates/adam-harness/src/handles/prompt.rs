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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handles::store::{
        AgentAddress, AgentIdentity, AgentOperation, CredentialResolverRef,
    };

    fn identity() -> AgentIdentity {
        AgentIdentity {
            id: "ag_research:abcdef123456".into(),
            name: "research".into(),
            node_id: "node_research".into(),
        }
    }

    fn local_address() -> AgentAddress {
        AgentAddress::Local {
            continuation_token: "CONTINUATION_TOKEN_SENTINEL".into(),
            session_id: "SESSION_ID_SENTINEL_123456789".into(),
        }
    }

    fn remote_address() -> AgentAddress {
        AgentAddress::Remote {
            callback_base_url: "https://CALLBACK_SENTINEL.invalid".into(),
            credential_resolver: None::<CredentialResolverRef>,
            session_id: "SESSION_ID_SENTINEL_123456789".into(),
            url: "https://URL_SENTINEL.invalid".into(),
        }
    }

    fn running_handle() -> AgentHandle {
        AgentHandle::Running {
            address: local_address(),
            identity: identity(),
            operation: AgentOperation::Start {
                call_id: "call_1".into(),
                id: "op_1".into(),
                parent_turn_id: "turn_1".into(),
            },
        }
    }

    fn parked_remote_handle(last_status: &str) -> AgentHandle {
        AgentHandle::Parked {
            address: remote_address(),
            identity: identity(),
            last_status: last_status.into(),
        }
    }

    fn store(handles: Vec<AgentHandle>) -> AgentHandleStore {
        AgentHandleStore {
            handles,
            extra: Default::default(),
        }
    }

    mod project_parked_agent_handles_and_render_agents_snippet {
        use super::*;

        #[test]
        fn projects_and_renders_only_idle_handles() {
            let running_store = store(vec![running_handle()]);
            assert_eq!(project_parked_agent_handles(&running_store), Vec::new());
            assert_eq!(
                render_agents_snippet(&running_store),
                "[Agents]\n<agents>\n</agents>"
            );

            let parked = parked_remote_handle("initial findings");
            let parked_store = store(vec![parked.clone()]);
            assert_eq!(project_parked_agent_handles(&parked_store), vec![parked]);
            let snippet = render_agents_snippet(&parked_store);
            assert!(snippet.starts_with("[Agents]\n<agents>"));
            assert!(
                snippet.contains(&format!(
                    "<agent id=\"{}\" name=\"research\">initial findings</agent>",
                    identity().id
                )),
                "{snippet}"
            );

            let available = AgentHandle::Available {
                address: local_address(),
                identity: identity(),
            };
            assert!(
                render_agents_snippet(&store(vec![available])).contains(&format!(
                    "<agent id=\"{}\" name=\"research\">(available)</agent>",
                    identity().id
                ))
            );
        }

        #[test]
        fn omits_private_delivery_coordinates_and_renders_a_placeholder_for_empty_statuses() {
            let snippet = render_agents_snippet(&store(vec![parked_remote_handle("")]));

            assert!(snippet.contains("(no status)"), "{snippet}");
            assert!(!snippet.contains("SESSION_ID_SENTINEL_123456789"));
            assert!(!snippet.contains("URL_SENTINEL"));
            assert!(!snippet.contains("CALLBACK_SENTINEL"));
        }
    }

    mod render_agent_views_snippet {
        use super::*;

        #[test]
        fn keeps_task_owned_agents_visible_with_derived_busy_state() {
            let snippet = super::super::render_agent_views_snippet(&[AgentView {
                availability: AgentAvailability::Busy,
                id: identity().id,
                name: identity().name,
                status_line: None,
                task_id: Some("task_123".into()),
                task_status: Some(AgentTaskStatus::InputRequired),
            }]);

            assert!(
                snippet.contains(&format!(
                    "<agent id=\"{}\" name=\"research\" availability=\"busy\" taskId=\"task_123\" taskStatus=\"input_required\">(busy)</agent>",
                    identity().id
                )),
                "{snippet}"
            );
            assert!(!snippet.contains("SESSION_ID_SENTINEL"));
            assert!(!snippet.contains("CONTINUATION_TOKEN_SENTINEL"));
        }
    }

    mod resolve_agents_announcement {
        use super::*;

        #[test]
        fn announces_a_changed_listing_without_replacing_earlier_conversation_content() {
            let messages = vec![ModelMessage::assistant_text("Earlier response")];
            let content = super::super::resolve_agents_announcement(
                None,
                &messages,
                Some(&store(vec![parked_remote_handle("initial findings")])),
            )
            .expect("an announcement");

            assert!(content.contains(&format!("<agent id=\"{}\"", identity().id)));
            assert_eq!(
                messages,
                vec![ModelMessage::assistant_text("Earlier response")]
            );
        }

        #[test]
        fn does_not_repeat_an_unchanged_listing_already_announced_as_user_content() {
            let parked_store = store(vec![parked_remote_handle("initial findings")]);
            let content = render_agents_snippet(&parked_store);

            assert_eq!(
                super::super::resolve_agents_announcement(
                    None,
                    &[ModelMessage::user_text(content)],
                    Some(&parked_store),
                ),
                None
            );
        }

        #[test]
        fn announces_an_empty_listing_after_the_last_parked_handle_disappears() {
            let previous =
                render_agents_snippet(&store(vec![parked_remote_handle("initial findings")]));

            assert_eq!(
                super::super::resolve_agents_announcement(
                    None,
                    &[ModelMessage::user_text(previous)],
                    Some(&store(vec![running_handle()])),
                ),
                Some("[Agents]\n<agents>\n</agents>".to_string())
            );
        }

        #[test]
        fn skips_empty_scaffolding_when_no_listing_was_previously_announced() {
            assert_eq!(
                super::super::resolve_agents_announcement(None, &[], None),
                None
            );
        }

        #[test]
        fn ignores_an_assistant_message_that_happens_to_start_with_the_label() {
            let parked_store = store(vec![parked_remote_handle("initial findings")]);
            let content = render_agents_snippet(&parked_store);

            // Only framework-injected user-role announcements gate re-announcement; model output
            // echoing the label must not suppress a fresh listing.
            assert_eq!(
                super::super::resolve_agents_announcement(
                    None,
                    &[ModelMessage::assistant_text(content.clone())],
                    Some(&parked_store),
                ),
                Some(content)
            );
        }
    }
}
