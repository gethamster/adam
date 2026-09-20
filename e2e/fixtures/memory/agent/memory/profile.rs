//! The fixture's one memory slot: eve's `fileMemory()` (`adam_memory::file::file_memory`) on
//! adam's self-hosted `fs` backend (`adam_memory::file::backends::FsBackend`), matching the
//! plan's self-hosted deploy target (no Vercel Blob equivalent).
//!
//! The backend's root is a test seam (`ADAM_MEMORY_DIR`), so the e2e test can point every server
//! process it spawns at its own isolated directory instead of writing into this fixture's
//! checked-in tree; it falls back to `.adam/memory` under this fixture when unset, matching where
//! `adam-build`/`adam-discover` already write `.adam/compile/*` and `.adam/discovery/*`.
//!
//! `scope` is a fixed static value rather than [`adam::by_principal`] so the e2e test does not
//! need to authenticate a stable principal across two independently created sessions: both the
//! first (saving) session and the brand-new second (recalling) session resolve to the same
//! memory scope, which is exactly the cross-session recall path this fixture exists to prove.

adam::export!(adam::MemoryDefinition {
    description: Some("Facts remembered about the user.".to_string()),
    namespace: None,
    provider: std::sync::Arc::new(
        adam::memory::file::file_memory(adam::memory::file::FileMemoryOptions {
            backend: Some(std::sync::Arc::new(fs_backend())),
            max_characters: None,
        })
        .expect("valid file memory options")
    ),
    scope: adam::MemoryScopeDefinition::Static("shared".to_string()),
    visibility: None,
});

fn fs_backend() -> adam::memory::file::backends::FsBackend {
    let root = std::env::var("ADAM_MEMORY_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| {
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".adam/memory")
        });
    adam::memory::file::backends::FsBackend::new(root).expect("open the fs memory backend")
}
