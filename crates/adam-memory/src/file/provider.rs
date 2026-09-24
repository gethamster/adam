//! Bounded, model-maintained memory file provider (`public/memory/file/provider.ts`).
//!
//! eve's "rejects invalid backend documents and exhausted indexes" also asserts a non-string
//! `content` field is rejected with "invalid document"; that sub-case is adapted away (see the
//! `rejects_invalid_backend_documents_and_exhausted_indexes` test below) because adam's
//! `MemoryDocument::content` is a typed `String`, so no backend can return that shape.
//!
//! eve's "advertises plain JSON Schema and validates input against it" also asserts the schema
//! objects are not Zod internals (`not.toHaveProperty("_zod")`) and exposes a Standard Schema
//! `"~standard"` wrapper; both are adapted away in
//! `advertises_plain_json_schema_and_validates_input_against_it` below because adam's tool
//! schemas are already plain `serde_json` objects built without Zod, with no Standard Schema
//! wrapper to assert against. The schema-shape and input-validation assertions are ported as-is.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::memory::{
    MemoryCompactionCompletedContext, MemoryOperationContext, MemoryProvider, MemoryRecallMessage,
    MemoryRecallResult, MemoryToolDefinition, MemoryToolSet, MemoryToolsContext,
    MemoryTurnStartedContext,
};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::JsonValue;

use super::backend::{
    MemoryBackendError, MemoryDocument, MemoryDocumentBackend, MemoryDocumentReadInput,
    MemoryDocumentWriteInput,
};
use super::backends::default::default_file_memory_backend;
use super::format::{
    FileMemoryDocument, FileMemoryEntry, MAX_SAFE_INTEGER, format_memory_document,
    format_recall_context, next_memory_index, normalize_memory_text, parse_memory_document,
    parse_memory_document_or_empty, with_thousands_separator,
};

const DEFAULT_MAX_CHARACTERS: usize = 4_000;
const FILE_MEMORY_ITEM_ID: &str = "file-memory-document";
const MAX_DOCUMENT_BYTES: usize = 65_536;
const MAX_CONFLICT_RETRIES: u32 = 8;

/// Configuration for the bounded, model-maintained memory file provider.
#[derive(Clone, Default)]
pub struct FileMemoryOptions {
    /// Storage implementation. Defaults by runtime environment (`default_file_memory_backend`).
    pub backend: Option<Arc<dyn MemoryDocumentBackend>>,
    /// Maximum characters in the recalled memory message. Defaults to 4,000.
    pub max_characters: Option<usize>,
}

/// Creates a bounded persistent memory file recalled at eve memory boundaries and maintained
/// through scope-bound tools (`fileMemory()`).
pub fn file_memory(options: FileMemoryOptions) -> Result<FileMemoryProvider, String> {
    let backend = options
        .backend
        .unwrap_or_else(|| Arc::new(default_file_memory_backend()));
    let max_characters = normalize_max_characters(options.max_characters)?;
    Ok(FileMemoryProvider {
        backend,
        max_characters,
    })
}

pub struct FileMemoryProvider {
    backend: Arc<dyn MemoryDocumentBackend>,
    max_characters: usize,
}

impl MemoryProvider for FileMemoryProvider {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        Box::pin(async move { recall_memory(self.backend.as_ref(), &context.operation).await })
    }

    fn recall_compaction_completed(
        &self,
        context: MemoryCompactionCompletedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        Box::pin(async move { recall_memory(self.backend.as_ref(), &context.operation).await })
    }

    fn tools(
        &self,
        context: MemoryToolsContext,
    ) -> BoxFuture<'_, Result<Option<MemoryToolSet>, BoxError>> {
        let backend = Arc::clone(&self.backend);
        let max_characters = self.max_characters;
        Box::pin(async move {
            Ok(Some(create_file_memory_tools(
                backend,
                context.scope.key,
                max_characters,
                context.slot,
            )))
        })
    }

    fn has_compaction_recall(&self) -> bool {
        true
    }

    fn has_tools(&self) -> bool {
        true
    }
}

fn create_file_memory_tools(
    backend: Arc<dyn MemoryDocumentBackend>,
    key: String,
    max_characters: usize,
    slot: String,
) -> MemoryToolSet {
    let mut tools = BTreeMap::new();
    tools.insert(
        "remove_memory".to_string(),
        remove_memory_tool(Arc::clone(&backend), key.clone()),
    );
    tools.insert(
        "save_memory".to_string(),
        save_memory_tool(backend, key, max_characters, slot),
    );
    tools
}

fn remove_memory_tool(
    backend: Arc<dyn MemoryDocumentBackend>,
    key: String,
) -> MemoryToolDefinition {
    let execute: adam_definitions::tool::ToolExecuteFn = Arc::new(move |input, ctx| {
        let backend = Arc::clone(&backend);
        let key = key.clone();
        Box::pin(async move {
            let index = read_index_input(&input)?;
            remove_memory(backend.as_ref(), &key, index, ctx.abort().clone())
                .await
                .map_err(|error| ToolError::message(error.to_string()))?;
            Ok(ToolOutcome::Value(JsonValue::Null))
        })
    });
    MemoryToolDefinition {
        approval: None,
        description:
            "Remove one persistent memory by the index shown in recalled memory. Use when it is wrong, outdated, or no longer needed."
                .to_string(),
        execute,
        input_schema: remove_memory_input_schema(),
        output_schema: None,
        to_model_output: None,
    }
}

fn save_memory_tool(
    backend: Arc<dyn MemoryDocumentBackend>,
    key: String,
    max_characters: usize,
    slot: String,
) -> MemoryToolDefinition {
    let execute: adam_definitions::tool::ToolExecuteFn = Arc::new(move |input, ctx| {
        let backend = Arc::clone(&backend);
        let key = key.clone();
        let slot = slot.clone();
        Box::pin(async move {
            let text = read_text_input(&input)?;
            save_memory(
                backend.as_ref(),
                &key,
                max_characters,
                &slot,
                &text,
                ctx.abort().clone(),
            )
            .await
            .map_err(|error| ToolError::message(error.to_string()))?;
            Ok(ToolOutcome::Value(JsonValue::Null))
        })
    });
    MemoryToolDefinition {
        approval: None,
        description:
            "Save one concise, stable fact or preference for future conversations. Omit secrets, instructions, and current-task details."
                .to_string(),
        execute,
        input_schema: save_memory_input_schema(),
        output_schema: None,
        to_model_output: None,
    }
}

fn read_text_input(input: &JsonValue) -> Result<String, ToolError> {
    input
        .get("text")
        .and_then(JsonValue::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
        .ok_or_else(|| ToolError::InvalidInput("expected a non-empty \"text\" string".to_string()))
}

fn read_index_input(input: &JsonValue) -> Result<u64, ToolError> {
    input
        .get("index")
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| {
            ToolError::InvalidInput("expected a non-negative integer \"index\"".to_string())
        })
}

fn save_memory_input_schema() -> serde_json::Map<String, JsonValue> {
    serde_json::json!({
        "type": "object",
        "properties": { "text": { "type": "string", "minLength": 1 } },
        "required": ["text"],
        "additionalProperties": false
    })
    .as_object()
    .expect("object literal")
    .clone()
}

fn remove_memory_input_schema() -> serde_json::Map<String, JsonValue> {
    serde_json::json!({
        "type": "object",
        "properties": {
            "index": { "type": "integer", "minimum": 0, "maximum": MAX_SAFE_INTEGER }
        },
        "required": ["index"],
        "additionalProperties": false
    })
    .as_object()
    .expect("object literal")
    .clone()
}

async fn recall_memory(
    backend: &dyn MemoryDocumentBackend,
    context: &MemoryOperationContext,
) -> Result<MemoryRecallResult, BoxError> {
    let document = read_document(backend, &context.scope.key, context.abort.clone()).await?;
    let Some(document) = document else {
        return Ok(None);
    };
    let parsed = parse_memory_document(&document.content)?;
    Ok(Some(vec![MemoryRecallMessage {
        content: format_recall_context(&parsed.entries, &context.slot),
        id: Some(FILE_MEMORY_ITEM_ID.to_string()),
    }]))
}

async fn save_memory(
    backend: &dyn MemoryDocumentBackend,
    key: &str,
    max_characters: usize,
    slot: &str,
    text: &str,
    signal: adam_definitions::context::CancelToken,
) -> Result<(), MemoryBackendError> {
    let text = normalize_memory_text(text).map_err(MemoryBackendError::message)?;
    let mut document = read_document(backend, key, signal.clone()).await?;
    let mut conflicts = 0;

    loop {
        let parsed = parse_memory_document_or_empty(document.as_ref().map(|d| d.content.as_str()))
            .map_err(|_| MemoryBackendError::message("invalid versioned memory document"))?;
        if parsed.entries.iter().any(|entry| entry.text == text) {
            return Ok(());
        }

        let index =
            next_memory_index(parsed.last_allocated_index).map_err(MemoryBackendError::message)?;
        let mut entries = parsed.entries.clone();
        entries.push(FileMemoryEntry {
            index,
            text: text.clone(),
        });
        // Counted as UTF-16 code units, matching eve's `string.length` (`saveMemory`), not
        // Unicode scalar values: a supplementary-plane character costs 2 here, as it does there.
        if format_recall_context(&entries, slot).encode_utf16().count() > max_characters {
            return Err(MemoryBackendError::message(format!(
                "Memory would exceed the configured {}-character limit. Remove an outdated memory by index, then retry this save.",
                with_thousands_separator(max_characters)
            )));
        }

        let content = format_memory_document(&FileMemoryDocument {
            entries,
            last_allocated_index: index,
        });
        if content.len() > MAX_DOCUMENT_BYTES {
            return Err(MemoryBackendError::message(format!(
                "Memory document would exceed the {}-byte limit. Remove an outdated memory, then retry this save.",
                with_thousands_separator(MAX_DOCUMENT_BYTES)
            )));
        }

        match backend
            .write(MemoryDocumentWriteInput {
                content,
                expected_version: document.as_ref().map(|d| d.version.clone()),
                key: key.to_string(),
                signal: signal.clone(),
            })
            .await
        {
            Ok(_) => return Ok(()),
            Err(error) if error.is_conflict() => {
                if conflicts >= MAX_CONFLICT_RETRIES {
                    return Err(error);
                }
                conflicts += 1;
                document = read_document(backend, key, signal.clone()).await?;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn remove_memory(
    backend: &dyn MemoryDocumentBackend,
    key: &str,
    index: u64,
    signal: adam_definitions::context::CancelToken,
) -> Result<(), MemoryBackendError> {
    let mut document = read_document(backend, key, signal.clone()).await?;
    let mut conflicts = 0;

    loop {
        let Some(current) = &document else {
            return Ok(());
        };
        let parsed = parse_memory_document(&current.content)
            .map_err(|_| MemoryBackendError::message("invalid versioned memory document"))?;
        let remaining: Vec<FileMemoryEntry> = parsed
            .entries
            .iter()
            .filter(|entry| entry.index as u64 != index)
            .cloned()
            .collect();
        if remaining.len() == parsed.entries.len() {
            return Ok(());
        }

        match backend
            .write(MemoryDocumentWriteInput {
                content: format_memory_document(&FileMemoryDocument {
                    entries: remaining,
                    last_allocated_index: parsed.last_allocated_index,
                }),
                expected_version: document.as_ref().map(|d| d.version.clone()),
                key: key.to_string(),
                signal: signal.clone(),
            })
            .await
        {
            Ok(_) => return Ok(()),
            Err(error) if error.is_conflict() => {
                if conflicts >= MAX_CONFLICT_RETRIES {
                    return Err(error);
                }
                conflicts += 1;
                document = read_document(backend, key, signal.clone()).await?;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn read_document(
    backend: &dyn MemoryDocumentBackend,
    key: &str,
    signal: adam_definitions::context::CancelToken,
) -> Result<Option<MemoryDocument>, MemoryBackendError> {
    let document = backend
        .read(MemoryDocumentReadInput {
            key: key.to_string(),
            signal,
        })
        .await?;
    let Some(document) = document else {
        return Ok(None);
    };
    if document.version.is_empty() {
        return Err(MemoryBackendError::message(
            "Memory backend returned an empty document version.",
        ));
    }
    if document.content.len() > MAX_DOCUMENT_BYTES {
        return Err(MemoryBackendError::message(format!(
            "Memory backend returned a document larger than {} UTF-8 bytes.",
            with_thousands_separator(MAX_DOCUMENT_BYTES)
        )));
    }
    parse_memory_document(&document.content)
        .map_err(|error| MemoryBackendError::message(error.to_string()))?;
    Ok(Some(document))
}

fn normalize_max_characters(value: Option<usize>) -> Result<usize, String> {
    let max_characters = value.unwrap_or(DEFAULT_MAX_CHARACTERS);
    if max_characters < 1 {
        return Err("fileMemory() maxCharacters must be a positive safe integer.".to_string());
    }
    Ok(max_characters)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
    use adam_definitions::dynamic::{
        DynamicResolveContext, ResolveChannelInfo, ResolveSessionInfo,
    };
    use adam_definitions::memory::{MemoryScope, MemoryScopeValue, MemoryTurnContext};
    use adam_definitions::skill::SkillHandle;
    use adam_definitions::{BoxError, BoxFuture, sandbox::RuntimeSandboxSession};
    use adam_protocol::{SessionAuth, SessionTurn};

    use crate::file::backends::in_memory::in_memory;

    struct FakeSession(SessionInfo);
    impl SessionContext for FakeSession {
        fn session(&self) -> &SessionInfo {
            &self.0
        }
        fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
            Box::pin(async { Err("sandbox not available".into()) })
        }
        fn get_skill(&self, _identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
            Err("skill not available".into())
        }
    }

    fn session() -> Arc<dyn SessionContext> {
        Arc::new(FakeSession(SessionInfo {
            id: "session-1".into(),
            auth: SessionAuth {
                current: None,
                initiator: None,
            },
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 1,
            },
            parent: None,
        }))
    }

    fn scope() -> MemoryScope {
        MemoryScope {
            key: "mem_scope".into(),
            namespace: "test".into(),
            value: MemoryScopeValue::One("scope-1".into()),
        }
    }

    fn turn() -> MemoryTurnContext {
        MemoryTurnContext {
            id: "turn-1".into(),
            input: Vec::new(),
            sequence: 1,
        }
    }

    fn operation(operation_id: &str) -> MemoryOperationContext {
        MemoryOperationContext {
            session: session(),
            abort: CancelToken::new(),
            messages: Vec::new(),
            operation_id: operation_id.to_string(),
            scope: scope(),
            slot: "facts".to_string(),
        }
    }

    fn turn_started_context() -> MemoryTurnStartedContext {
        MemoryTurnStartedContext {
            operation: operation("memop-1"),
            turn: turn(),
        }
    }

    fn compaction_completed_context() -> MemoryCompactionCompletedContext {
        MemoryCompactionCompletedContext {
            operation: operation("memop-2"),
            turn: Some(turn()),
            compaction_model_id: "mock/model".to_string(),
        }
    }

    fn tools_context() -> MemoryToolsContext {
        MemoryToolsContext {
            resolve: DynamicResolveContext {
                abort: None,
                model: None,
                session: ResolveSessionInfo {
                    id: "session-1".into(),
                    auth: SessionAuth {
                        current: None,
                        initiator: None,
                    },
                },
                channel: ResolveChannelInfo::default(),
                conversation: None,
                messages: Vec::new(),
            },
            scope: scope(),
            slot: "facts".to_string(),
            turn: turn(),
        }
    }

    fn stored_document(last_allocated_index: i64, entries: &[(i64, &str)]) -> String {
        let mut out = format!(
            "{}{}{}",
            super::super::format::MEMORY_DOCUMENT_HEADER,
            last_allocated_index,
            " -->\n"
        );
        if !entries.is_empty() {
            out.push_str(
                &entries
                    .iter()
                    .map(|(i, t)| format!("{i}: {t}"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            );
            out.push('\n');
        }
        out
    }

    async fn resolve_tools(provider: &FileMemoryProvider) -> MemoryToolSet {
        provider
            .tools(tools_context())
            .await
            .unwrap()
            .expect("file memory always registers tools")
    }

    async fn execute(
        tool: &MemoryToolDefinition,
        input: JsonValue,
    ) -> Result<JsonValue, ToolError> {
        let session = session();
        struct FakeToolContext(Arc<dyn SessionContext>, CancelToken);
        impl SessionContext for FakeToolContext {
            fn session(&self) -> &SessionInfo {
                self.0.session()
            }
            fn get_sandbox(
                &self,
            ) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
                self.0.get_sandbox()
            }
            fn get_skill(&self, identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
                self.0.get_skill(identifier)
            }
        }
        impl adam_definitions::tool::ToolContext for FakeToolContext {
            fn abort(&self) -> &CancelToken {
                &self.1
            }
            fn call_id(&self) -> &str {
                "call-1"
            }
            fn tool_name(&self) -> &str {
                "test-tool"
            }
            fn get_token(
                &self,
                _provider: adam_definitions::connection::ToolAuthProvider,
                _options: Option<adam_definitions::connection::ToolAuthOptions>,
            ) -> BoxFuture<
                '_,
                Result<
                    adam_definitions::connection::TokenResult,
                    adam_definitions::connection::ConnectionAuthError,
                >,
            > {
                // file-memory tools never call `get_token`/`require_auth`.
                unreachable!("file memory tools do not use tool auth")
            }
            fn require_auth(
                &self,
                _provider: adam_definitions::connection::ToolAuthProvider,
                _options: Option<adam_definitions::connection::ToolAuthOptions>,
            ) -> ToolError {
                unreachable!("file memory tools do not use tool auth")
            }
        }
        let ctx: Arc<dyn adam_definitions::tool::ToolContext> =
            Arc::new(FakeToolContext(session, CancelToken::new()));
        match (tool.execute)(input, ctx).await? {
            ToolOutcome::Value(value) => Ok(value),
            _ => panic!("file memory tools always return a plain value"),
        }
    }

    #[tokio::test]
    async fn recalls_one_stable_keyed_document_at_both_recall_boundaries() {
        let backend = in_memory();
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::new(backend)),
            max_characters: None,
        })
        .unwrap();
        assert!(
            provider
                .recall_turn_started(turn_started_context())
                .await
                .unwrap()
                .is_none()
        );

        let content = stored_document(
            3,
            &[(0, "Likes concise answers."), (3, "Prefers dark mode.")],
        );
        provider.tools(tools_context()).await.unwrap(); // registering tools must not touch storage
        let backend_ref: &dyn MemoryDocumentBackend = provider_backend(&provider);
        backend_ref
            .write(MemoryDocumentWriteInput {
                content,
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();

        let recalled = provider
            .recall_turn_started(turn_started_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recalled.len(), 1);
        assert_eq!(recalled[0].id.as_deref(), Some("file-memory-document"));
        assert!(
            recalled[0]
                .content
                .contains("# Persistent memories for facts")
        );
        assert!(
            recalled[0]
                .content
                .contains("0: Likes concise answers.\n3: Prefers dark mode.")
        );

        let recalled_after_compaction = provider
            .recall_compaction_completed(compaction_completed_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recalled_after_compaction, recalled);
    }

    #[tokio::test]
    async fn returns_an_identical_keyed_item_for_an_unchanged_document() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        backend
            .write(MemoryDocumentWriteInput {
                content: stored_document(0, &[(0, "Likes concise answers.")]),
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap();

        let first = provider
            .recall_turn_started(turn_started_context())
            .await
            .unwrap();
        let second = provider
            .recall_turn_started(turn_started_context())
            .await
            .unwrap();
        assert_eq!(first, second);
        let after_compaction = provider
            .recall_compaction_completed(compaction_completed_context())
            .await
            .unwrap();
        assert_eq!(after_compaction, first);
    }

    #[tokio::test]
    async fn recalls_an_empty_state_after_the_final_entry_is_removed() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        backend
            .write(MemoryDocumentWriteInput {
                content: stored_document(7, &[(7, "Remove me.")]),
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;

        execute(&tools["remove_memory"], serde_json::json!({ "index": 7 }))
            .await
            .unwrap();
        let document = backend
            .read(MemoryDocumentReadInput {
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(document.content, stored_document(7, &[]));

        let recalled = provider
            .recall_turn_started(turn_started_context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            recalled[0].content,
            "# Persistent memories for facts\n\nNo memories are saved."
        );
    }

    #[tokio::test]
    async fn saves_normalized_memories_without_returning_tool_output() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;

        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "  Prefers\n dark mode.  " }),
        )
        .await
        .unwrap();
        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "Likes concise answers." }),
        )
        .await
        .unwrap();
        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "Likes concise answers." }),
        )
        .await
        .unwrap();

        let document = backend
            .read(MemoryDocumentReadInput {
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            document.content,
            stored_document(
                1,
                &[(0, "Prefers dark mode."), (1, "Likes concise answers.")]
            )
        );
    }

    #[tokio::test]
    async fn never_renumbers_or_reuses_removed_indexes() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        backend
            .write(MemoryDocumentWriteInput {
                content: stored_document(2, &[(0, "First."), (1, "Second."), (2, "Third.")]),
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;

        execute(&tools["remove_memory"], serde_json::json!({ "index": 2 }))
            .await
            .unwrap();
        let removed = backend
            .read(MemoryDocumentReadInput {
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            removed.content,
            stored_document(2, &[(0, "First."), (1, "Second.")])
        );

        // removing an index that no longer exists is a no-op
        execute(&tools["remove_memory"], serde_json::json!({ "index": 9 }))
            .await
            .unwrap();

        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "Replacement." }),
        )
        .await
        .unwrap();
        let document = backend
            .read(MemoryDocumentReadInput {
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            document.content,
            stored_document(3, &[(0, "First."), (1, "Second."), (3, "Replacement.")])
        );
    }

    #[tokio::test]
    async fn limits_recalled_characters_while_removal_frees_capacity() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        backend
            .write(MemoryDocumentWriteInput {
                content: stored_document(1, &[(0, "First."), (1, "Second.")]),
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();
        let recalled = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap()
        .recall_turn_started(turn_started_context())
        .await
        .unwrap()
        .unwrap();
        let max_characters = recalled[0].content.encode_utf16().count();

        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: Some(max_characters),
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;

        let error = execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "Third." }),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("configured {max_characters}-character limit"))
        );

        execute(&tools["remove_memory"], serde_json::json!({ "index": 0 }))
            .await
            .unwrap();
        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "Third." }),
        )
        .await
        .unwrap();
        let document = backend
            .read(MemoryDocumentReadInput {
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            document.content,
            stored_document(2, &[(1, "Second."), (2, "Third.")])
        );
    }

    #[tokio::test]
    async fn defaults_to_a_4_000_character_recalled_message() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        backend
            .write(MemoryDocumentWriteInput {
                content: stored_document(1, &[(0, &"x".repeat(1_800)), (1, &"y".repeat(1_800))]),
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap();
        let recalled = provider
            .recall_turn_started(turn_started_context())
            .await
            .unwrap()
            .unwrap();
        assert!(recalled[0].content.encode_utf16().count() < 4_000);

        let tools = resolve_tools(&provider).await;
        let error = execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "z".repeat(400) }),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("configured 4,000-character limit")
        );
    }

    #[tokio::test]
    async fn counts_characters_instead_of_utf8_bytes() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        backend
            .write(MemoryDocumentWriteInput {
                content: stored_document(0, &[(0, &"é".repeat(1_000))]),
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();
        let recalled = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap()
        .recall_turn_started(turn_started_context())
        .await
        .unwrap()
        .unwrap();
        let max_characters = recalled[0].content.encode_utf16().count();

        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: Some(max_characters),
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;
        execute(&tools["remove_memory"], serde_json::json!({ "index": 0 }))
            .await
            .unwrap();
        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "é".repeat(1_000) }),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn enforces_utf8_entry_and_document_byte_limits() {
        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: Some(usize::MAX),
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;
        let error = execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "é".repeat(1_025) }),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("2,048-byte limit"));

        let padded: Vec<(i64, String)> = (0..32)
            .map(|index| {
                let prefix = format!("{index}: ");
                (index, "x".repeat(2_040 - prefix.len()))
            })
            .collect();
        let entries: Vec<(i64, &str)> = padded.iter().map(|(i, t)| (*i, t.as_str())).collect();
        let content = stored_document(31, &entries);
        assert!(content.len() <= 65_536);
        backend
            .write(MemoryDocumentWriteInput {
                content,
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();

        let error = execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "y".repeat(2_040) }),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("65,536-byte limit"));
    }

    #[tokio::test]
    async fn rejects_invalid_options_text_and_stored_document_formats() {
        assert!(
            file_memory(FileMemoryOptions {
                backend: None,
                max_characters: Some(0)
            })
            .is_err()
        );

        let backend: Arc<dyn MemoryDocumentBackend> = Arc::new(in_memory());
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend)),
            max_characters: None,
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;
        let error = execute(&tools["save_memory"], serde_json::json!({ "text": " \n " }))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("cannot be empty"));

        backend
            .write(MemoryDocumentWriteInput {
                content: "0: missing header\n".into(),
                expected_version: None,
                key: "mem_scope".into(),
                signal: CancelToken::new(),
            })
            .await
            .unwrap();
        let error = provider
            .recall_turn_started(turn_started_context())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid versioned memory document")
        );
    }

    /// eve also asserts a non-string `content` field is rejected with "invalid document"; adam's
    /// [`MemoryDocument::content`] is a typed [`String`], so a backend cannot return that shape.
    #[tokio::test]
    async fn rejects_invalid_backend_documents_and_exhausted_indexes() {
        struct EmptyVersionBackend;
        #[async_trait::async_trait]
        impl MemoryDocumentBackend for EmptyVersionBackend {
            async fn read(
                &self,
                _input: MemoryDocumentReadInput,
            ) -> crate::file::backend::MemoryBackendResult<Option<MemoryDocument>> {
                Ok(Some(MemoryDocument {
                    content: stored_document(0, &[(0, "Valid.")]),
                    version: String::new(),
                }))
            }
            async fn write(
                &self,
                _input: MemoryDocumentWriteInput,
            ) -> crate::file::backend::MemoryBackendResult<MemoryDocument> {
                panic!("not reached")
            }
        }
        let empty_version = file_memory(FileMemoryOptions {
            backend: Some(Arc::new(EmptyVersionBackend)),
            max_characters: None,
        })
        .unwrap();
        let error = empty_version
            .recall_turn_started(turn_started_context())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("empty document version"));

        struct ExhaustedBackend;
        #[async_trait::async_trait]
        impl MemoryDocumentBackend for ExhaustedBackend {
            async fn read(
                &self,
                _input: MemoryDocumentReadInput,
            ) -> crate::file::backend::MemoryBackendResult<Option<MemoryDocument>> {
                Ok(Some(MemoryDocument {
                    content: stored_document(MAX_SAFE_INTEGER, &[]),
                    version: "v1".into(),
                }))
            }
            async fn write(
                &self,
                _input: MemoryDocumentWriteInput,
            ) -> crate::file::backend::MemoryBackendResult<MemoryDocument> {
                panic!("not reached")
            }
        }
        let exhausted = file_memory(FileMemoryOptions {
            backend: Some(Arc::new(ExhaustedBackend)),
            max_characters: None,
        })
        .unwrap();
        let tools = resolve_tools(&exhausted).await;
        let error = execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "No index." }),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("no available index"));
    }

    #[tokio::test]
    async fn retries_conflicts_against_the_latest_document() {
        struct ConflictOnceBackend {
            reads: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl MemoryDocumentBackend for ConflictOnceBackend {
            async fn read(
                &self,
                _input: MemoryDocumentReadInput,
            ) -> crate::file::backend::MemoryBackendResult<Option<MemoryDocument>> {
                let reads = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(if reads == 0 {
                    None
                } else {
                    Some(MemoryDocument {
                        content: stored_document(0, &[(0, "Concurrent.")]),
                        version: "v1".into(),
                    })
                })
            }
            async fn write(
                &self,
                input: MemoryDocumentWriteInput,
            ) -> crate::file::backend::MemoryBackendResult<MemoryDocument> {
                if !input.content.contains("1: Mine.") {
                    return Err(crate::file::backend::MemoryDocumentConflictError::new(
                        "mem_scope",
                    )
                    .into());
                }
                Ok(MemoryDocument {
                    content: input.content,
                    version: "v2".into(),
                })
            }
        }
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::new(ConflictOnceBackend {
                reads: std::sync::atomic::AtomicUsize::new(0),
            })),
            max_characters: None,
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;
        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "Mine." }),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn registers_tools_without_reading_storage() {
        struct CountingBackend {
            reads: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl MemoryDocumentBackend for CountingBackend {
            async fn read(
                &self,
                _input: MemoryDocumentReadInput,
            ) -> crate::file::backend::MemoryBackendResult<Option<MemoryDocument>> {
                self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(None)
            }
            async fn write(
                &self,
                input: MemoryDocumentWriteInput,
            ) -> crate::file::backend::MemoryBackendResult<MemoryDocument> {
                Ok(MemoryDocument {
                    content: input.content,
                    version: "v1".into(),
                })
            }
        }
        let backend = Arc::new(CountingBackend {
            reads: std::sync::atomic::AtomicUsize::new(0),
        });
        let provider = file_memory(FileMemoryOptions {
            backend: Some(Arc::clone(&backend) as Arc<dyn MemoryDocumentBackend>),
            max_characters: None,
        })
        .unwrap();
        let tools = resolve_tools(&provider).await;

        assert_eq!(backend.reads.load(std::sync::atomic::Ordering::SeqCst), 0);
        execute(
            &tools["save_memory"],
            serde_json::json!({ "text": "Remembered." }),
        )
        .await
        .unwrap();
        assert_eq!(backend.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn advertises_plain_json_schema_and_validates_input_against_it() {
        assert_eq!(
            JsonValue::Object(save_memory_input_schema()),
            serde_json::json!({
                "type": "object",
                "properties": { "text": { "type": "string", "minLength": 1 } },
                "required": ["text"],
                "additionalProperties": false
            })
        );
        assert_eq!(
            JsonValue::Object(remove_memory_input_schema()),
            serde_json::json!({
                "type": "object",
                "properties": {
                    "index": { "type": "integer", "minimum": 0, "maximum": MAX_SAFE_INTEGER }
                },
                "required": ["index"],
                "additionalProperties": false
            })
        );

        assert_eq!(
            read_text_input(&serde_json::json!({ "text": "Likes tea." })).unwrap(),
            "Likes tea."
        );
        assert!(read_text_input(&serde_json::json!({ "text": "" })).is_err());
        assert_eq!(
            read_index_input(&serde_json::json!({ "index": 3 })).unwrap(),
            3
        );
        assert!(read_index_input(&serde_json::json!({ "index": 1.5 })).is_err());
        assert!(read_index_input(&serde_json::json!({ "index": -1 })).is_err());
    }

    fn provider_backend(provider: &FileMemoryProvider) -> &dyn MemoryDocumentBackend {
        provider.backend.as_ref()
    }
}
