//! File memory (`adam add memory/file`): one small, model-maintained document per caller,
//! recalled before each turn and after compaction, with `save`/`remove` tools for the model.
//!
//! `FileMemoryOptions::default()` picks its storage backend from the environment; see the File
//! Memory docs page to choose a backend explicitly or widen the recall budget.

adam::export!(adam::MemoryDefinition {
    description: Some("Remember stable facts and preferences about the caller.".to_string()),
    namespace: None,
    provider: std::sync::Arc::new(
        adam::memory::file::file_memory(adam::memory::file::FileMemoryOptions::default())
            .expect("valid file memory options"),
    ),
    scope: adam::MemoryScopeDefinition::Resolver(std::sync::Arc::new(|ctx| {
        let value = adam::by_principal(&ctx).map(adam::MemoryScopeValue::One);
        Box::pin(async move { Ok(value) })
    })),
    visibility: None,
});
