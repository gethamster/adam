//! Process-local document backend for development and tests (`public/memory/file/backends/in-memory.ts`).

use std::collections::HashMap;
#[cfg(test)]
use std::sync::Arc;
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

    /// Two real concurrent writers (not a sequential simulation) both read the same version and
    /// race to commit against it. Exactly one must win; the other must see a genuine optimistic
    /// conflict, never a silent overwrite, a panic, or a deadlock on the backend's own lock.
    #[tokio::test]
    async fn concurrent_writers_from_the_same_version_yield_exactly_one_winner() {
        let backend = Arc::new(in_memory());
        let base = backend
            .write(MemoryDocumentWriteInput {
                content: "base".into(),
                expected_version: None,
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap();

        let attempts = 8usize;
        let mut tasks = Vec::with_capacity(attempts);
        for i in 0..attempts {
            let backend = Arc::clone(&backend);
            let expected_version = base.version.clone();
            tasks.push(tokio::spawn(async move {
                backend
                    .write(MemoryDocumentWriteInput {
                        content: format!("writer-{i}"),
                        expected_version: Some(expected_version),
                        key: "a".into(),
                        signal: signal(),
                    })
                    .await
            }));
        }

        let mut wins = 0usize;
        let mut conflicts = 0usize;
        for task in tasks {
            match task.await.expect("task did not panic") {
                Ok(_) => wins += 1,
                Err(error) => {
                    assert!(error.is_conflict(), "unexpected error: {error}");
                    conflicts += 1;
                }
            }
        }
        assert_eq!(wins, 1, "exactly one concurrent writer must win the race");
        assert_eq!(conflicts, attempts - 1);

        // The store holds exactly the winner's content -- never a merge, never the base.
        let final_doc = backend
            .read(MemoryDocumentReadInput {
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap()
            .expect("a document");
        assert_ne!(final_doc.version, base.version);
        assert!(final_doc.content.starts_with("writer-"));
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
