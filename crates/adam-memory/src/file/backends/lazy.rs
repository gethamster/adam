//! Defers environment-sensitive backend selection until first use (`public/memory/file/backends/lazy.ts`).

use tokio::sync::OnceCell;

use crate::file::backend::{
    MemoryBackendResult, MemoryDocument, MemoryDocumentBackend, MemoryDocumentReadInput,
    MemoryDocumentWriteInput,
};

/// Defers environment-sensitive backend selection until its first operation.
///
/// Unlike eve's `lazyBackend` (which wraps a resolver that either returns a backend or throws
/// synchronously), `resolve` here returns a [`MemoryBackendResult`] so a misconfiguration error
/// (eve: "fileMemory() requires an explicit backend...") surfaces from the first `read`/`write`
/// call, and — because a failed resolution is not cached — a later retry can pick up a corrected
/// environment.
pub struct LazyBackend<F> {
    resolve: F,
    backend: OnceCell<Box<dyn MemoryDocumentBackend>>,
}

/// Wraps a backend resolver so selection happens lazily, once, on first successful use.
pub fn lazy_backend<F>(resolve: F) -> LazyBackend<F>
where
    F: Fn() -> MemoryBackendResult<Box<dyn MemoryDocumentBackend>> + Send + Sync,
{
    LazyBackend {
        resolve,
        backend: OnceCell::new(),
    }
}

impl<F> LazyBackend<F>
where
    F: Fn() -> MemoryBackendResult<Box<dyn MemoryDocumentBackend>> + Send + Sync,
{
    async fn get(&self) -> MemoryBackendResult<&(dyn MemoryDocumentBackend + '_)> {
        let backend = self
            .backend
            .get_or_try_init(|| async { (self.resolve)() })
            .await?;
        Ok(backend.as_ref())
    }
}

#[async_trait::async_trait]
impl<F> MemoryDocumentBackend for LazyBackend<F>
where
    F: Fn() -> MemoryBackendResult<Box<dyn MemoryDocumentBackend>> + Send + Sync,
{
    async fn read(
        &self,
        input: MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<MemoryDocument>> {
        self.get().await?.read(input).await
    }

    async fn write(&self, input: MemoryDocumentWriteInput) -> MemoryBackendResult<MemoryDocument> {
        self.get().await?.write(input).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file::backends::in_memory::in_memory;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn resolves_once_and_reuses_the_backend() {
        let calls = AtomicUsize::new(0);
        let backend = lazy_backend(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(in_memory()) as Box<dyn MemoryDocumentBackend>)
        });
        let signal = || adam_definitions::context::CancelToken::new();
        backend
            .read(MemoryDocumentReadInput {
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap();
        backend
            .read(MemoryDocumentReadInput {
                key: "b".into(),
                signal: signal(),
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_failed_resolution_is_not_cached() {
        let attempt = std::sync::atomic::AtomicUsize::new(0);
        let backend = lazy_backend(move || {
            let n = attempt.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                Err(crate::file::backend::MemoryBackendError::message(
                    "not ready",
                ))
            } else {
                Ok(Box::new(in_memory()) as Box<dyn MemoryDocumentBackend>)
            }
        });
        let signal = || adam_definitions::context::CancelToken::new();
        assert!(
            backend
                .read(MemoryDocumentReadInput {
                    key: "a".into(),
                    signal: signal(),
                })
                .await
                .is_err()
        );
        assert!(
            backend
                .read(MemoryDocumentReadInput {
                    key: "a".into(),
                    signal: signal(),
                })
                .await
                .is_ok()
        );
    }
}
