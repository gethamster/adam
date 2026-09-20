//! Process-local document backend for development and tests (`public/memory/file/backends/in-memory.ts`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::file::backend::{
    MemoryBackendResult, MemoryDocument, MemoryDocumentBackend, MemoryDocumentConflictError,
    MemoryDocumentReadInput, MemoryDocumentWriteInput, throw_if_aborted,
};

/// Creates a process-local document backend for development and tests. Contents disappear when
/// the process or backend instance is replaced.
pub fn in_memory() -> InMemoryBackend {
    InMemoryBackend::new()
}

pub struct InMemoryBackend {
    store: Mutex<HashMap<String, MemoryDocument>>,
    instance_id: String,
    revision: AtomicU64,
}

impl InMemoryBackend {
    pub fn new() -> Self {
        Self {
            store: Mutex::new(HashMap::new()),
            instance_id: uuid::Uuid::new_v4().to_string(),
            revision: AtomicU64::new(0),
        }
    }
}

impl Default for InMemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl MemoryDocumentBackend for InMemoryBackend {
    async fn read(
        &self,
        input: MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<MemoryDocument>> {
        throw_if_aborted(&input.signal)?;
        Ok(self.store.lock().get(&input.key).cloned())
    }

    async fn write(&self, input: MemoryDocumentWriteInput) -> MemoryBackendResult<MemoryDocument> {
        throw_if_aborted(&input.signal)?;
        let mut store = self.store.lock();
        let current_version = store.get(&input.key).map(|doc| doc.version.clone());
        if current_version != input.expected_version {
            return Err(MemoryDocumentConflictError::new(input.key).into());
        }
        let revision = self.revision.fetch_add(1, Ordering::SeqCst) + 1;
        let document = MemoryDocument {
            content: input.content,
            version: format!("mem_{}_{revision}", self.instance_id),
        };
        store.insert(input.key, document.clone());
        Ok(document)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signal() -> adam_definitions::context::CancelToken {
        adam_definitions::context::CancelToken::new()
    }

    #[tokio::test]
    async fn reads_and_conditionally_replaces_isolated_documents() {
        let backend = in_memory();

        assert!(
            backend
                .read(MemoryDocumentReadInput {
                    key: "a".into(),
                    signal: signal(),
                })
                .await
                .unwrap()
                .is_none()
        );
        let first = backend
            .write(MemoryDocumentWriteInput {
                content: "first".into(),
                expected_version: None,
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap();
        let second = backend
            .write(MemoryDocumentWriteInput {
                content: "second".into(),
                expected_version: Some(first.version.clone()),
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap();

        assert_ne!(second.version, first.version);
        assert_eq!(
            backend
                .read(MemoryDocumentReadInput {
                    key: "a".into(),
                    signal: signal(),
                })
                .await
                .unwrap(),
            Some(second)
        );
        assert!(
            backend
                .read(MemoryDocumentReadInput {
                    key: "b".into(),
                    signal: signal(),
                })
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn rejects_stale_and_duplicate_create_writes() {
        let backend = in_memory();
        backend
            .write(MemoryDocumentWriteInput {
                content: "first".into(),
                expected_version: None,
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap();

        let duplicate = backend
            .write(MemoryDocumentWriteInput {
                content: "duplicate".into(),
                expected_version: None,
                key: "a".into(),
                signal: signal(),
            })
            .await;
        assert!(duplicate.unwrap_err().is_conflict());

        let stale = backend
            .write(MemoryDocumentWriteInput {
                content: "stale".into(),
                expected_version: Some("old".into()),
                key: "a".into(),
                signal: signal(),
            })
            .await;
        assert!(stale.unwrap_err().is_conflict());
    }

    #[tokio::test]
    async fn honors_cancellation_before_touching_the_store() {
        let cancelled = adam_definitions::context::CancelToken::new();
        cancelled.cancel();
        let backend = in_memory();

        let result = backend
            .read(MemoryDocumentReadInput {
                key: "a".into(),
                signal: cancelled,
            })
            .await;
        assert!(matches!(
            result,
            Err(crate::file::backend::MemoryBackendError::Cancelled)
        ));
    }
}
