//! The fixture's first memory slot: eve's `fileMemory()` (`adam::memory::file::file_memory`) on
//! the process-local in-memory document backend (`adam::memory::file::in_memory`) — matching
//! eve's local-dev branch (`fileMemory({ backend: inMemory() })`); adam has no Vercel Blob deploy
//! target, so the `process.env.VERCEL` branch has no equivalent to author.
//!
//! `scope` mirrors eve's `() => process.env.VERCEL_DEPLOYMENT_ID || process.env.VERCEL_URL ||
//! "local-file-memory-e2e"`: adam has no such deployment env vars, so the resolver collapses to
//! the static local fallback.

/// Fact the `file-provider` eval saves through this slot's advertised `file__save_memory` tool.
pub const FILE_MEMORY_FACT: &str = "The verification phrase is MEMORY-E2E-MARIGOLD-7F2Q.";
/// The phrase embedded in [`FILE_MEMORY_FACT`], recalled back on a brand-new session.
pub const FILE_MEMORY_PHRASE: &str = "MEMORY-E2E-MARIGOLD-7F2Q";

adam::export!(adam::MemoryDefinition {
    description: Some("Remember stable facts with the bounded file provider.".to_string()),
    namespace: None,
    provider: std::sync::Arc::new(
        adam::memory::file::file_memory(adam::memory::file::FileMemoryOptions {
            backend: Some(std::sync::Arc::new(adam::memory::file::in_memory())),
            max_characters: None,
        })
        .expect("valid file memory options")
    ),
    scope: adam::MemoryScopeDefinition::Static("local-file-memory-e2e".to_string()),
    visibility: None,
});
