//! Model view and durable history for one step (`harness/current-messages.ts`).

use adam_context::keys::HistoryState;
use adam_model::SystemMessage;
use adam_protocol::{ModelMessage, ToolContentPart, UserMessageKind};

use crate::messages::create_framework_user_message;

/// The current messages of one step: system instructions, the non-system model view, and the
/// durable history with framework announcements inserted.
pub struct CurrentMessages {
    durable_messages: Vec<ModelMessage>,
    history_state: HistoryState,
    system_messages: Vec<SystemMessage>,
    non_system_messages: Vec<ModelMessage>,
    user_insertion_index: usize,
    history_insertion_index: usize,
    can_append_user_messages: bool,
}

impl CurrentMessages {
    /// Builds the model view and durable history for one step.
    pub fn new(
        history: &[ModelMessage],
        history_state: Option<&HistoryState>,
        current_turn_messages: &[ModelMessage],
        projected_messages: Option<&[ModelMessage]>,
    ) -> Self {
        let durable_messages = history.to_vec();
        let history_state = history_state.cloned().unwrap_or_default();
        let mut system_messages = Vec::new();
        let mut non_system_messages = Vec::new();
        let mut current_turn_insertion_index: Option<usize> = None;
        for message in projected_messages.unwrap_or(history) {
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
        // Approval responses are collected only from the tail tool message; appending
        // user-role context there would skip the approved tool's execution.
        let can_append_user_messages = current_turn_insertion_index.is_some()
            || !has_tail_approval_response(&non_system_messages);
        Self {
            durable_messages,
            history_state,
            system_messages,
            non_system_messages,
            user_insertion_index,
            history_insertion_index,
            can_append_user_messages,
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
            self.user_insertion_index += 1;
            self.history_insertion_index += 1;
            return true;
        }
        self.system_messages.push(SystemMessage::new(message));
        false
    }

    pub fn add_announcements(&mut self, announcements: &HistoryState) {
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

    pub fn add_system(&mut self, messages: impl IntoIterator<Item = SystemMessage>) {
        self.system_messages.extend(messages);
    }

    pub fn non_system_messages(&self) -> Vec<ModelMessage> {
        self.non_system_messages.clone()
    }
    pub fn history(&self) -> Vec<ModelMessage> {
        self.durable_messages.clone()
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
