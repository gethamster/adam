//! Model view and durable history for one step (`harness/current-messages.ts`).

use crate::session_history::SessionHistory;
use adam_context::keys::HistoryState;
use adam_model::SystemMessage;
use adam_protocol::{ModelMessage, ToolContentPart, UserMessageKind};

use crate::messages::create_framework_user_message;

/// The current messages of one step: system instructions, the non-system model view, and the
/// durable history with framework announcements inserted.
pub struct CurrentMessages {
    durable_messages: SessionHistory,
    history_state: HistoryState,
    system_messages: Vec<SystemMessage>,
    non_system_messages: Vec<ModelMessage>,
    user_insertion_index: usize,
    history_insertion_index: usize,
    can_append_user_messages: bool,
    history_insertions: Vec<usize>,
}

impl CurrentMessages {
    /// Builds the model view and durable history for one step.
    pub fn new(
        history: impl Into<SessionHistory>,
        history_state: Option<&HistoryState>,
        current_turn_messages: &[ModelMessage],
        projected_messages: Option<&[ModelMessage]>,
    ) -> Self {
        let history = history.into();
        let durable_messages = history.clone();
        let history_state = history_state.cloned().unwrap_or_default();
        let mut system_messages = Vec::new();
        let mut non_system_messages = Vec::new();
        let mut current_turn_insertion_index: Option<usize> = None;
        for message in projected_messages.unwrap_or(&history) {
            if current_turn_insertion_index.is_none() && current_turn_messages.contains(message) {
                current_turn_insertion_index = Some(non_system_messages.len());
            }
            match message {
                ModelMessage::System {
                    content,
                    provider_options,
                } => system_messages.push(SystemMessage {
                    content: content.clone(),
                    provider_options: provider_options.clone(),
                }),
                other => non_system_messages.push(other.clone()),
            }
        }
        let user_insertion_index =
            current_turn_insertion_index.unwrap_or(non_system_messages.len());
        let history_insertion_index = history
            .iter()
            .position(|message| current_turn_messages.contains(message))
            .unwrap_or(history.len());
        // Preserve the approval tail while accepted work is incomplete. Once its result is
        // recorded, ordinary model preparation may append context to both prompt and history.
        let can_append_user_messages =
            !crate::provider_tool_history::awaits_provider_tool_result(&non_system_messages)
                && (current_turn_insertion_index.is_some()
                    || crate::model_call::find_approval_resumes(&non_system_messages).is_empty());
        Self {
            durable_messages,
            history_state,
            system_messages,
            non_system_messages,
            user_insertion_index,
            history_insertion_index,
            can_append_user_messages,
            history_insertions: Vec::new(),
        }
    }

    /// Adds a framework message; cache-friendly adds go to user-role history, others to system.
    pub fn add(&mut self, message: &str, kind: UserMessageKind, cache_friendly: bool) -> bool {
        if cache_friendly && self.can_append_user_messages {
            let entry = create_framework_user_message(kind, message);
            self.non_system_messages
                .insert(self.user_insertion_index, entry.clone());
            self.durable_messages
                .insert(self.history_insertion_index, entry);
            self.history_insertions.push(self.history_insertion_index);
            self.user_insertion_index += 1;
            self.history_insertion_index += 1;
            return true;
        }
        self.system_messages.push(SystemMessage::new(message));
        false
    }

    pub fn add_announcements(&mut self, announcements: &HistoryState) {
        if !self.can_append_user_messages {
            return;
        }
        let entries = [
            (
                announcements.available_skills.clone(),
                UserMessageKind::ContextState,
                0usize,
            ),
            (
                announcements.task_state.clone(),
                UserMessageKind::ContextState,
                1usize,
            ),
            (
                announcements.delivery_instruction.clone(),
                UserMessageKind::ContextInstruction,
                2usize,
            ),
        ];
        for (message, kind, slot) in entries {
            let Some(message) = message else { continue };
            if message.is_empty() {
                continue;
            }
            let current = match slot {
                0 => &self.history_state.available_skills,
                1 => &self.history_state.task_state,
                _ => &self.history_state.delivery_instruction,
            };
            if current.as_deref() == Some(message.as_str()) {
                continue;
            }
            if self.add(&message, kind, true) {
                match slot {
                    0 => self.history_state.available_skills = Some(message),
                    1 => self.history_state.task_state = Some(message),
                    _ => self.history_state.delivery_instruction = Some(message),
                }
            }
        }
    }

    pub fn add_keyed_announcements(
        &mut self,
        announcements: &std::collections::BTreeMap<String, crate::announcements::Announcement>,
    ) {
        if !self.can_append_user_messages {
            return;
        }
        for (key, announcement) in announcements {
            let previous = self.history_state.announcements.get(key);
            if previous == Some(&announcement.value) {
                continue;
            }
            let message = (announcement.render)(previous.map(String::as_str));
            if let Some(message) = message {
                self.add(&message, UserMessageKind::ContextState, true);
            }
            self.history_state
                .announcements
                .insert(key.clone(), announcement.value.clone());
        }
    }

    pub fn add_system(&mut self, messages: impl IntoIterator<Item = SystemMessage>) {
        self.system_messages.extend(messages);
    }

    pub fn non_system_messages(&self) -> Vec<ModelMessage> {
        self.non_system_messages.clone()
    }
    pub fn history(&self) -> SessionHistory {
        self.durable_messages.clone()
    }

    pub(crate) fn history_insertions(&self) -> &[usize] {
        &self.history_insertions
    }
    pub fn history_state(&self) -> HistoryState {
        self.history_state.clone()
    }
    pub fn system_messages(&self) -> Vec<SystemMessage> {
        self.system_messages.clone()
    }
}

/// True when the history ends with a tool message carrying a tool-approval-response.
pub fn has_tail_approval_response(messages: &[ModelMessage]) -> bool {
    matches!(
        messages.last(),
        Some(ModelMessage::Tool { content, .. })
            if content.iter().any(|part| matches!(part, ToolContentPart::ToolApprovalResponse { .. }))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{AssistantContentPart, AssistantMessageContent, UserMessageContent};
    use serde_json::json;

    fn user(content: &str) -> ModelMessage {
        ModelMessage::user_text(content)
    }

    fn framework_user(content: &str, kind: UserMessageKind) -> ModelMessage {
        create_framework_user_message(kind, content)
    }

    fn current(history: &[ModelMessage]) -> CurrentMessages {
        CurrentMessages::new(history, None, &[], None)
    }

    #[test]
    fn defers_announcements_without_recording_the_new_catalog_baseline() {
        let history:Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"server","toolName":"web_search","input":{},"providerExecuted":true},
                {"type":"tool-call","toolCallId":"local","toolName":"read_file","input":{}}
            ]},
            {"role":"tool","content":[{"type":"tool-result","toolCallId":"local","toolName":"read_file","output":{"type":"text","value":"read"}}]}
        ])).unwrap();
        let baseline = HistoryState {
            announcements: std::collections::BTreeMap::from([("catalog".into(), "v1".into())]),
            ..Default::default()
        };
        let announcements = std::collections::BTreeMap::from([(
            "catalog".into(),
            crate::announcements::Announcement::new("v2", |_| Some("Catalog v2".into())),
        )]);
        let mut waiting = CurrentMessages::new(&history, Some(&baseline), &[], None);
        waiting.add_keyed_announcements(&announcements);
        assert_eq!(waiting.history(), history);
        assert_eq!(waiting.non_system_messages(), history);
        assert_eq!(waiting.history_state(), baseline);
        let mut after = history;
        after.push(ModelMessage::assistant_text(
            "A response without the deferred result",
        ));
        let mut next = CurrentMessages::new(&after, Some(&baseline), &[], None);
        next.add_keyed_announcements(&announcements);
        assert_eq!(next.history_state().announcements["catalog"], "v2");
        assert!(
            serde_json::to_string(next.history().last().unwrap())
                .unwrap()
                .contains("Catalog v2")
        );
    }

    #[test]
    fn partitions_existing_history_by_role() {
        let current = current(&[ModelMessage::system("system"), user("user")]);

        assert_eq!(
            current.system_messages(),
            vec![SystemMessage::new("system")]
        );
        assert_eq!(current.non_system_messages(), vec![user("user")]);
    }

    #[test]
    fn returns_snapshots_instead_of_exposing_its_backing_arrays() {
        let current = current(&[ModelMessage::system("system")]);
        let mut exposed = current.system_messages();

        exposed.push(SystemMessage::new("bypass"));

        assert_eq!(
            current.system_messages(),
            vec![SystemMessage::new("system")]
        );
    }

    #[test]
    fn persists_framework_context_as_user_messages_from_the_first_turn() {
        let mut current = current(&[]);

        current.add("first", UserMessageKind::ContextInstruction, true);
        current.add("later", UserMessageKind::ContextInstruction, true);

        assert_eq!(current.system_messages(), Vec::new());
        assert_eq!(
            current.non_system_messages(),
            vec![
                framework_user("first", UserMessageKind::ContextInstruction),
                framework_user("later", UserMessageKind::ContextInstruction),
            ]
        );
        assert_eq!(current.history(), current.non_system_messages());
    }

    #[test]
    fn inserts_later_context_before_the_current_turn_input() {
        let current_turn_messages = vec![user("channel context"), user("current request")];
        let mut history = vec![user("history")];
        history.extend(current_turn_messages.iter().cloned());
        let mut current = CurrentMessages::new(&history, None, &current_turn_messages, None);

        current.add("task state", UserMessageKind::ContextState, true);
        current.add(
            "delivery guidance",
            UserMessageKind::ContextInstruction,
            true,
        );

        assert_eq!(
            current.non_system_messages(),
            vec![
                user("history"),
                framework_user("task state", UserMessageKind::ContextState),
                framework_user("delivery guidance", UserMessageKind::ContextInstruction),
                user("channel context"),
                user("current request"),
            ]
        );
    }

    #[test]
    fn appends_messages_without_interpreting_their_text() {
        let mut current = current(&[user("[Task state]\nuser-authored text")]);

        current.add("[Task state]\nworking", UserMessageKind::ContextState, true);
        current.add("[Task state]\nworking", UserMessageKind::ContextState, true);

        assert_eq!(
            current
                .history()
                .iter()
                .map(|message| match message {
                    ModelMessage::User {
                        content: UserMessageContent::Text(text),
                        ..
                    } => text.clone(),
                    other => panic!("expected a text user message, got {other:?}"),
                })
                .collect::<Vec<_>>(),
            vec![
                "[Task state]\nuser-authored text",
                "[Task state]\nworking",
                "[Task state]\nworking",
            ]
        );
    }

    #[test]
    fn prepares_tracked_announcements_without_advancing_the_recorded_baseline() {
        let recorded = HistoryState {
            task_state: Some("working".into()),
            ..Default::default()
        };
        let mut current = CurrentMessages::new(&[user("working")], Some(&recorded), &[], None);

        current.add_announcements(&HistoryState {
            task_state: Some("working".into()),
            ..Default::default()
        });
        current.add_announcements(&HistoryState {
            task_state: Some("completed".into()),
            ..Default::default()
        });
        current.add_announcements(&HistoryState {
            task_state: Some("completed".into()),
            available_skills: Some("completed".into()),
            ..Default::default()
        });

        assert_eq!(
            recorded,
            HistoryState {
                task_state: Some("working".into()),
                ..Default::default()
            }
        );
        assert_eq!(
            current.history_state(),
            HistoryState {
                task_state: Some("completed".into()),
                available_skills: Some("completed".into()),
                delivery_instruction: None,
                ..Default::default()
            }
        );
        assert_eq!(
            current.history(),
            vec![
                user("working"),
                framework_user("completed", UserMessageKind::ContextState),
                framework_user("completed", UserMessageKind::ContextState),
            ]
        );
    }

    #[test]
    fn keeps_announcement_order_stable_and_ignores_empty_or_absent_values() {
        let mut current = current(&[]);
        current.add_announcements(&HistoryState {
            delivery_instruction: Some("report".into()),
            task_state: Some("working".into()),
            available_skills: Some("skills".into()),
            ..Default::default()
        });
        current.add_announcements(&HistoryState {
            available_skills: Some(String::new()),
            task_state: None,
            delivery_instruction: None,
            ..Default::default()
        });

        assert_eq!(
            current.history(),
            vec![
                framework_user("skills", UserMessageKind::ContextState),
                framework_user("working", UserMessageKind::ContextState),
                framework_user("report", UserMessageKind::ContextInstruction),
            ]
        );
        assert_eq!(
            current.history_state(),
            HistoryState {
                available_skills: Some("skills".into()),
                task_state: Some("working".into()),
                delivery_instruction: Some("report".into()),
                ..Default::default()
            }
        );
    }

    #[test]
    fn persists_additions_without_storing_client_context_or_replacing_projected_history() {
        let hidden = user("hidden by projection");
        let input = user("request");
        let projected = vec![user("ephemeral client context"), input.clone()];
        let mut current = CurrentMessages::new(
            &[hidden.clone(), input.clone()],
            None,
            std::slice::from_ref(&input),
            Some(&projected),
        );

        current.add("[Task state]\nworking", UserMessageKind::ContextState, true);
        current.add_system([SystemMessage::new("turn-scoped instructions")]);

        assert_eq!(
            current.history(),
            vec![
                hidden,
                framework_user("[Task state]\nworking", UserMessageKind::ContextState),
                input.clone(),
            ]
        );
        assert_eq!(
            current.non_system_messages(),
            vec![
                user("ephemeral client context"),
                framework_user("[Task state]\nworking", UserMessageKind::ContextState),
                input,
            ]
        );
    }

    #[test]
    fn keeps_later_context_out_of_the_tail_when_history_ends_with_an_approval_response() {
        let approval_tail = ModelMessage::Tool {
            content: vec![ToolContentPart::ToolApprovalResponse {
                approval_id: "approval-1".into(),
                approved: true,
                reason: None,
            }],
            provider_options: None,
        };
        let mut current = current(&[
            user("history"),
            ModelMessage::Assistant {
                content: AssistantMessageContent::Parts(vec![
                    AssistantContentPart::ToolCall {
                        tool_call_id: "call-1".into(),
                        tool_name: "bash".into(),
                        input: json!({}),
                        provider_executed: None,
                        provider_options: None,
                    },
                    AssistantContentPart::ToolApprovalRequest {
                        approval_id: "approval-1".into(),
                        tool_call_id: "call-1".into(),
                        is_automatic: None,
                    },
                ]),
                provider_options: None,
            },
            approval_tail.clone(),
        ]);

        current.add_announcements(&HistoryState {
            task_state: Some("task state".into()),
            ..Default::default()
        });

        assert_eq!(current.system_messages(), Vec::<SystemMessage>::new());
        assert_eq!(current.non_system_messages().last(), Some(&approval_tail));
        assert_eq!(current.history_state(), HistoryState::default());
    }

    #[test]
    fn keeps_hierarchy_sensitive_context_in_instructions_when_requested() {
        let mut current = current(&[]);

        current.add("authoritative", UserMessageKind::ContextInstruction, false);

        assert_eq!(
            current.system_messages(),
            vec![SystemMessage::new("authoritative")]
        );
        assert_eq!(current.non_system_messages(), Vec::new());
    }

    #[test]
    fn adds_prebuilt_system_messages_only_through_the_system_api() {
        let mut current = current(&[]);

        current.add_system([SystemMessage::new("one"), SystemMessage::new("two")]);

        assert_eq!(
            current.system_messages(),
            vec![SystemMessage::new("one"), SystemMessage::new("two")]
        );
        assert_eq!(current.non_system_messages(), Vec::new());
    }
    #[test]
    fn keyed_announcements_append_in_key_order_only_when_the_canonical_value_changes() {
        use crate::announcements::Announcement;
        let pending = std::collections::BTreeMap::from([
            ("z".into(), Announcement::new("v1", |_| Some("last".into()))),
            (
                "a".into(),
                Announcement::new("v1", |_| Some("first".into())),
            ),
            ("silent".into(), Announcement::new("recorded", |_| None)),
        ]);
        let history = vec![user("old")];
        let mut view = CurrentMessages::new(&history, None, &[], None);
        view.add_keyed_announcements(&pending);
        assert_eq!(
            view.history(),
            vec![
                user("old"),
                framework_user("first", UserMessageKind::ContextState),
                framework_user("last", UserMessageKind::ContextState)
            ]
        );
        assert!(view.system_messages().is_empty());
        assert_eq!(view.history_state().announcements["silent"], "recorded");
        let recorded = view.history_state();
        let mut next = CurrentMessages::new(&view.history(), Some(&recorded), &[], None);
        next.add_keyed_announcements(&pending);
        assert_eq!(next.history(), view.history());
        next.add_keyed_announcements(&std::collections::BTreeMap::from([(
            "a".into(),
            Announcement::new("v2", |previous| {
                Some(format!("changed from {}", previous.unwrap()))
            }),
        )]));
        assert_eq!(
            next.history().last(),
            Some(&framework_user(
                "changed from v1",
                UserMessageKind::ContextState
            ))
        );
    }
    #[test]
    fn approval_tails_defer_keyed_announcements_without_recording_them_or_changing_system_prefix() {
        use crate::announcements::Announcement;
        let tail = ModelMessage::Tool {
            content: vec![ToolContentPart::ToolApprovalResponse {
                approval_id: "a".into(),
                approved: true,
                reason: None,
            }],
            provider_options: None,
        };
        let request: ModelMessage = serde_json::from_value(json!({
            "role":"assistant","content":[
                {"type":"tool-call","toolCallId":"call-a","toolName":"work","input":{}},
                {"type":"tool-approval-request","approvalId":"a","toolCallId":"call-a"}
            ]
        }))
        .unwrap();
        let history = vec![request, tail];
        let mut view = current(&history);
        let announcements = std::collections::BTreeMap::from([(
            "connections".into(),
            Announcement::new("v1", |_| Some("connections".into())),
        )]);
        view.add_keyed_announcements(&announcements);
        assert!(view.system_messages().is_empty());
        assert_eq!(view.history(), history);
        assert!(view.history_state().announcements.is_empty());
        let mut next = current(&[user("next")]);
        next.add_keyed_announcements(&announcements);
        assert_eq!(next.history_state().announcements["connections"], "v1");
    }
}

#[cfg(test)]
mod persistence_tests {
    use super::*;
    use crate::session_history::{HistoryAnchor, SessionHistory};

    #[test]
    fn model_preparation_keeps_unchanged_durable_history_identity() {
        let history = SessionHistory::from(vec![
            ModelMessage::user_text("original"),
            ModelMessage::assistant_text("saved answer"),
        ]);
        history
            .mark_persisted(HistoryAnchor {
                run_id: "run".into(),
                digest: "0123456789abcdef0123456789abcdef".into(),
                messages: history.len(),
                segment_start: 0,
            })
            .unwrap();
        let mut current = CurrentMessages::new(&history, None, &[], None);
        assert_eq!(
            current.history().as_ptr(),
            history.as_ptr(),
            "creating a model view does not copy durable history"
        );
        assert_eq!(
            current.history().persisted_prefix("run"),
            history.persisted_prefix("run")
        );
        current.add("new instruction", UserMessageKind::ContextInstruction, true);
        let next = current.history();
        assert_eq!(next.persisted_prefix("run").unwrap().messages, 2);
        assert_eq!(&next[..2], &history[..]);
        assert_eq!(next.len(), 3);
        assert_eq!(history.len(), 2, "prior immutable history is still exact");
    }
}
