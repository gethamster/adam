//! Snippets for `docs/memory/file.md`.

use std::sync::Arc;

use adam_memory::definitions::{
    MemoryDefinition, MemoryScopeDefinition, MemoryScopeValue, by_principal,
};
use adam_memory::file::backend::{
    MemoryBackendError, MemoryBackendResult, MemoryDocument, MemoryDocumentBackend,
    MemoryDocumentConflictError, MemoryDocumentReadInput, MemoryDocumentWriteInput,
};
use adam_memory::file::{FileMemoryOptions, file_memory, in_memory};

fn by_principal_scope() -> MemoryScopeDefinition {
    MemoryScopeDefinition::Resolver(Arc::new(|ctx| {
        let value = by_principal(&ctx).map(MemoryScopeValue::One);
        Box::pin(async move { Ok(value) })
    }))
}

/// `agent/memory/file.rs`: the registry-written slot from the top of the page.
pub mod file_slot {
    use super::*;

    adam::memory!(MemoryDefinition {
        description: Some("Remember stable facts and preferences about the caller.".into()),
        namespace: None,
        provider: Arc::new(file_memory(FileMemoryOptions::default()).expect("valid options")),
        scope: by_principal_scope(),
        visibility: None,
    });
}

/// A wider recall budget, from "One entry" / "Recalled message" limits.
pub fn wide_recall_provider() -> adam_memory::file::FileMemoryProvider {
    file_memory(FileMemoryOptions {
        backend: None,
        max_characters: Some(8_000),
    })
    .expect("valid options")
}

/// A fresh in-memory backend for tests or throwaway environments, from "In-memory".
pub fn test_backend_provider() -> adam_memory::file::FileMemoryProvider {
    file_memory(FileMemoryOptions {
        backend: Some(Arc::new(in_memory())),
        max_characters: None,
    })
    .expect("valid options")
}

/// A filesystem-rooted backend, adam's self-hosted default outside `adam dev` (no Vercel Blob
/// dependency): one file per scope key under a data directory, typically under `.adam/`.
pub fn fs_backend_provider(data_dir: std::path::PathBuf) -> adam_memory::file::FileMemoryProvider {
    use adam_memory::file::backends::FsBackend;

    let backend = FsBackend::new(data_dir).expect("data directory is writable");
    file_memory(FileMemoryOptions {
        backend: Some(Arc::new(backend)),
        max_characters: None,
    })
    .expect("valid options")
}

/// Implements [`MemoryDocumentBackend`] to keep the document in another store, from
/// "Custom backend". `write()` must throw [`MemoryDocumentConflictError`] when
/// `expected_version` no longer matches; `None` means the document must not exist yet.
pub struct KvBackend {
    store: std::sync::Mutex<std::collections::HashMap<String, MemoryDocument>>,
    next_version: std::sync::atomic::AtomicU64,
}

impl KvBackend {
    pub fn new() -> Self {
        Self {
            store: std::sync::Mutex::new(std::collections::HashMap::new()),
            next_version: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

impl Default for KvBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl MemoryDocumentBackend for KvBackend {
    async fn read(
        &self,
        input: MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<MemoryDocument>> {
        Ok(self.store.lock().expect("lock").get(&input.key).cloned())
    }

    async fn write(&self, input: MemoryDocumentWriteInput) -> MemoryBackendResult<MemoryDocument> {
        let mut store = self.store.lock().expect("lock");
        let current_version = store.get(&input.key).map(|doc| doc.version.clone());
        if current_version != input.expected_version {
            return Err(MemoryDocumentConflictError::new(input.key).into());
        }
        let version = self
            .next_version
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .to_string();
        let document = MemoryDocument {
            content: input.content,
            version,
        };
        store.insert(input.key, document.clone());
        Ok(document)
    }
}

/// Silences an unused-import warning for [`MemoryBackendError`], which the doc prose references
/// as the error enum `Conflict`/`Cancelled`/`InvalidDocument`/`Other` narrows into.
#[allow(dead_code)]
fn _uses_memory_backend_error(_: &MemoryBackendError) {}

#[cfg(test)]
mod tests {
    use adam::Export;
    use adam_memory::file::backend::{MemoryDocumentReadInput, MemoryDocumentWriteInput};

    use super::*;

    #[test]
    fn file_slot_builds_a_memory_export() {
        assert!(matches!(
            super::file_slot::__adam_default(),
            Export::Memory(_)
        ));
    }

    #[tokio::test]
    async fn kv_backend_rejects_stale_writes() {
        let backend = KvBackend::new();
        let signal = adam::CancelToken::new();
        let first = backend
            .write(MemoryDocumentWriteInput {
                key: "k".into(),
                signal: signal.clone(),
                content: "one".into(),
                expected_version: None,
            })
            .await
            .unwrap();

        let stale = backend
            .write(MemoryDocumentWriteInput {
                key: "k".into(),
                signal: signal.clone(),
                content: "two".into(),
                expected_version: None,
            })
            .await;
        assert!(matches!(stale, Err(MemoryBackendError::Conflict(_))));

        let updated = backend
            .write(MemoryDocumentWriteInput {
                key: "k".into(),
                signal: signal.clone(),
                content: "two".into(),
                expected_version: Some(first.version),
            })
            .await
            .unwrap();

        let read = backend
            .read(MemoryDocumentReadInput {
                key: "k".into(),
                signal,
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.content, updated.content);
    }
}
