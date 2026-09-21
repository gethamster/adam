//! Snippets for `docs/memory/custom-provider.md`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use adam::{
    BoxError, BoxFuture, MemoryCompactionCompletedContext, MemoryOperationContext, MemoryProvider,
    MemoryRecallMessage, MemoryRecallResult, MemoryToolDefinition, MemoryToolSet,
    MemoryToolsContext, MemoryTurnCompletedContext, MemoryTurnStartedContext, ToolError,
    ToolExecuteFn, ToolOutcome,
};
use adam_memory::definitions::{
    MemoryDefinition, MemoryScopeDefinition, MemoryScopeValue, by_principal,
};
use adam_protocol::{JsonValue, ModelMessage, UserMessageContent};

/// Extracts plain text from a history message, when it has any (messages projected into a
/// recall/capture handler are not always simple text).
fn message_text(message: &ModelMessage) -> Option<String> {
    match message {
        ModelMessage::User {
            content: UserMessageContent::Text(text),
            ..
        } => Some(text.clone()),
        ModelMessage::Assistant {
            content: adam_protocol::AssistantMessageContent::Text(text),
            ..
        } => Some(text.clone()),
        _ => None,
    }
}

/// A minimal application-owned note store (`./notes-db` in eve's example), scoped by the locked
/// `memory.scope.key`.
#[derive(Default)]
pub struct NotesDb {
    rows: Mutex<BTreeMap<String, Vec<(String, String)>>>,
}

impl NotesDb {
    pub fn search(&self, partition: &str, query: &str, limit: usize) -> Vec<(String, String)> {
        self.rows
            .lock()
            .expect("lock")
            .get(partition)
            .into_iter()
            .flatten()
            .filter(|(_, text)| text.contains(query) || query.is_empty())
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn ingest(&self, partition: &str, idempotency_key: &str, text: String) {
        let mut rows = self.rows.lock().expect("lock");
        let entries = rows.entry(partition.to_string()).or_default();
        if !entries.iter().any(|(id, _)| id == idempotency_key) {
            entries.push((idempotency_key.to_string(), text));
        }
    }

    pub fn delete(&self, partition: &str, id: &str) {
        if let Some(entries) = self.rows.lock().expect("lock").get_mut(partition) {
            entries.retain(|(row_id, _)| row_id != id);
        }
    }
}

/// A provider is anything that implements `recall` and, optionally, `capture` and `tools`
/// (`defineMemoryProvider()` in eve). This one recalls the five most relevant notes, ingests
/// every completed turn, and exposes one `forget` tool — mirroring `agent/lib/notes-memory.ts`.
pub struct NotesMemoryProvider {
    notes: Arc<NotesDb>,
}

pub fn notes_memory(notes: Arc<NotesDb>) -> NotesMemoryProvider {
    NotesMemoryProvider { notes }
}

impl MemoryProvider for NotesMemoryProvider {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        let notes = Arc::clone(&self.notes);
        Box::pin(async move {
            let query = context
                .turn
                .input
                .iter()
                .filter_map(|message| message_text(message))
                .collect::<Vec<_>>()
                .join(" ");
            let rows = notes.search(&context.operation.scope.key, &query, 5);
            Ok(Some(
                rows.into_iter()
                    .map(|(id, text)| MemoryRecallMessage {
                        id: Some(id),
                        content: text,
                    })
                    .collect(),
            ))
        })
    }

    fn capture_turn_completed(
        &self,
        context: MemoryTurnCompletedContext,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let notes = Arc::clone(&self.notes);
        Box::pin(async move {
            for message in &context.operation.messages {
                if let Some(text) = message_text(message) {
                    notes.ingest(
                        &context.operation.scope.key,
                        &context.operation.operation_id,
                        text,
                    );
                }
            }
            Ok(())
        })
    }

    fn tools(
        &self,
        context: MemoryToolsContext,
    ) -> BoxFuture<'_, Result<Option<MemoryToolSet>, BoxError>> {
        let notes = Arc::clone(&self.notes);
        let key = context.scope.key;
        Box::pin(async move {
            let mut tools = MemoryToolSet::new();
            let execute_notes = Arc::clone(&notes);
            let execute_key = key.clone();
            let execute: ToolExecuteFn = Arc::new(move |input, _ctx| {
                let notes = Arc::clone(&execute_notes);
                let key = execute_key.clone();
                Box::pin(async move {
                    let id = input.get("id").and_then(JsonValue::as_str).ok_or_else(|| {
                        ToolError::InvalidInput("expected a string \"id\"".into())
                    })?;
                    notes.delete(&key, id);
                    Ok(ToolOutcome::Value(serde_json::json!({ "deleted": true })))
                })
            });
            tools.insert(
                "forget".to_string(),
                MemoryToolDefinition {
                    approval: None,
                    description: "Delete a remembered note by its ID.".to_string(),
                    execute,
                    input_schema: forget_input_schema(),
                    output_schema: None,
                    to_model_output: None,
                },
            );
            Ok(Some(tools))
        })
    }

    fn has_capture(&self) -> bool {
        true
    }

    fn has_tools(&self) -> bool {
        true
    }
}

fn forget_input_schema() -> serde_json::Map<String, JsonValue> {
    serde_json::json!({
        "type": "object",
        "properties": { "id": { "type": "string" } },
        "required": ["id"],
        "additionalProperties": false
    })
    .as_object()
    .expect("object literal")
    .clone()
}

/// `agent/memory/notes.rs`: binds the provider to a slot like any other (the model sees the tool
/// as `notes__forget`, qualified by the slot name).
pub mod notes_memory_slot {
    use super::*;

    adam::memory!(MemoryDefinition {
        description: Some("Notes the caller has asked the agent to remember.".into()),
        namespace: None,
        provider: Arc::new(notes_memory(Arc::new(NotesDb::default()))),
        scope: MemoryScopeDefinition::Resolver(Arc::new(|ctx| {
            let value = by_principal(&ctx).map(MemoryScopeValue::One);
            Box::pin(async move { Ok(value) })
        })),
        visibility: None,
    });
}

/// Silences unused-import warnings for context types the doc prose walks through field by field
/// (`MemoryOperationContext`, `MemoryCompactionCompletedContext`) without a dedicated snippet.
#[allow(dead_code)]
fn _documents_operation_context_shape(
    _operation: &MemoryOperationContext,
    _compaction: &MemoryCompactionCompletedContext,
) {
}

#[cfg(test)]
mod tests {
    use adam::Export;

    use super::*;

    #[test]
    fn notes_slot_builds_a_memory_export() {
        assert!(matches!(
            super::notes_memory_slot::__adam_default(),
            Export::Memory(_)
        ));
    }

    #[test]
    fn notes_db_ingests_once_per_idempotency_key() {
        let db = NotesDb::default();
        db.ingest("scope-1", "op-1", "remember this".into());
        db.ingest("scope-1", "op-1", "remember this".into());
        assert_eq!(db.search("scope-1", "", 10).len(), 1);
    }
}
