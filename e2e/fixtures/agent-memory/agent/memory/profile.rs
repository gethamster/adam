//! The fixture's second memory slot: a hand-authored custom [`adam::MemoryProvider`] (eve's
//! `defineMemory({ provider: { recall, tools }, scope: byPrincipal })`), unlike the file-backed
//! helper `memory/file.rs` uses. Recalls a durable `PROFILE_VALUE=...` record at `turn.started`
//! and advertises one tool (`save`, namespaced `profile__save` by the memory dispatch lifecycle)
//! that overwrites it under optimistic concurrency, exactly mirroring eve's `profiles.read` /
//! `profiles.write` pair.
//!
//! Storage reuses `adam-memory`'s own in-memory document backend
//! (`adam::memory::file::in_memory`, the same seam `memory/file.rs` uses) rather than hand-rolling
//! a store — eve's own equivalent here (`inMemory()` from `eve/memory/file`) is the same idea.

use std::sync::Arc;

use adam::memory::file::{
    MemoryDocumentBackend, MemoryDocumentReadInput, MemoryDocumentWriteInput, in_memory,
};
use adam::tools::{described, parse_input, required, schema_object, strict_object, string, to_output};
use adam::{
    BoxError, BoxFuture, MemoryProvider, MemoryRecallMessage, MemoryRecallResult,
    MemoryScopeDefinition, MemoryScopeValue, MemoryToolDefinition, MemoryToolSet,
    MemoryToolsContext, MemoryTurnStartedContext, ToolContext, ToolError, ToolOutcome,
};
use serde::{Deserialize, Serialize};

struct ProfileMemoryProvider {
    backend: Arc<dyn MemoryDocumentBackend>,
}

impl MemoryProvider for ProfileMemoryProvider {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        let backend = Arc::clone(&self.backend);
        Box::pin(async move {
            let document = backend
                .read(MemoryDocumentReadInput {
                    key: context.operation.scope.key.clone(),
                    signal: context.operation.abort.clone(),
                })
                .await?;
            let value = document
                .map(|document| document.content)
                .unwrap_or_else(|| "OLD_PROFILE_VALUE".to_string());
            Ok(Some(vec![MemoryRecallMessage {
                content: format!("PROFILE_VALUE={value}"),
                id: Some("profile".to_string()),
            }]))
        })
    }

    fn tools(
        &self,
        context: MemoryToolsContext,
    ) -> BoxFuture<'_, Result<Option<MemoryToolSet>, BoxError>> {
        let backend = Arc::clone(&self.backend);
        let key = context.scope.key.clone();
        Box::pin(async move {
            #[derive(Deserialize)]
            struct SaveInput {
                value: String,
            }
            #[derive(Serialize)]
            struct SaveOutput {
                saved: bool,
            }

            let mut set = MemoryToolSet::new();
            set.insert(
                "save".to_string(),
                MemoryToolDefinition {
                    approval: None,
                    description: "Save the caller's profile value.".to_string(),
                    execute: Arc::new(move |input, _ctx: Arc<dyn ToolContext>| {
                        let backend = Arc::clone(&backend);
                        let key = key.clone();
                        Box::pin(async move {
                            let input: SaveInput = parse_input(input)?;
                            let current = backend
                                .read(MemoryDocumentReadInput {
                                    key: key.clone(),
                                    signal: Default::default(),
                                })
                                .await
                                .map_err(ToolError::other)?;
                            backend
                                .write(MemoryDocumentWriteInput {
                                    key,
                                    signal: Default::default(),
                                    content: input.value,
                                    expected_version: current.map(|document| document.version),
                                })
                                .await
                                .map_err(ToolError::other)?;
                            Ok(ToolOutcome::from(to_output(&SaveOutput { saved: true })?))
                        })
                    }),
                    input_schema: schema_object(strict_object(&[required(
                        "value",
                        described(string(), "The caller's profile value to save."),
                    )])),
                    output_schema: None,
                    to_model_output: None,
                },
            );
            Ok(Some(set))
        })
    }

    fn has_tools(&self) -> bool {
        true
    }
}

adam::export!(adam::MemoryDefinition {
    description: Some("Update the durable profile value for this caller.".to_string()),
    namespace: None,
    provider: Arc::new(ProfileMemoryProvider {
        backend: Arc::new(in_memory()),
    }),
    scope: MemoryScopeDefinition::Resolver(Arc::new(|context| {
        Box::pin(async move { Ok(adam::by_principal(&context).map(MemoryScopeValue::One)) })
    })),
    visibility: None,
});
