//! Filesystem-rooted document backend.
//!
//! eve has no filesystem backend for bounded memory files: outside a Vercel deployment or
//! `eve dev`, `fileMemory()` requires an explicit backend (`public/memory/file/backends/default.ts`).
//! adam has no Vercel Blob equivalent, so `fs` is the self-hosted default (backed by a data
//! directory, typically under `.adam/`), matching plan decision 5 ("self-hosted single static
//! binary + SQLite ... for durability"). One file per scope key under `root`; writes are
//! content-hash versioned and serialized per key through an in-process lock table, which is
//! sufficient for adam's single-process deploy target. Concurrent writers from another OS process
//! against the same file are not serialized (no cross-process advisory lock); `sqlite` is the
//! backend to reach for when several processes share one memory store.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex as AsyncMutex;

use crate::file::backend::{
    MemoryBackendError, MemoryBackendResult, MemoryDocument, MemoryDocumentBackend,
    MemoryDocumentConflictError, MemoryDocumentReadInput, MemoryDocumentWriteInput,
    throw_if_aborted,
};

/// Filesystem-rooted [`MemoryDocumentBackend`]. Every scope key is one file under `root`.
pub struct FsBackend {
    root: PathBuf,
    key_locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

impl FsBackend {
    /// Opens (creating if needed) a filesystem backend rooted at `root`. Directory creation is a
    /// one-time, synchronous startup cost so this constructor can be used from
    /// [`lazy_backend`](super::lazy::lazy_backend)'s synchronous resolver (`super::lazy`).
    pub fn new(root: impl Into<PathBuf>) -> MemoryBackendResult<Self> {
        let root = root.into();
        std::fs::create_dir_all(&root).map_err(MemoryBackendError::other)?;
        Ok(Self {
            root,
            key_locks: Mutex::new(HashMap::new()),
        })
    }

    fn document_path(&self, key: &str) -> PathBuf {
        self.root.join(format!("{}.md", encode_key(key)))
    }

    fn key_lock(&self, key: &str) -> Arc<AsyncMutex<()>> {
        Arc::clone(
            self.key_locks
                .lock()
                .entry(key.to_string())
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }
}

fn encode_key(key: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key.as_bytes())
}

fn content_version(content: &str) -> String {
    format!(
        "fs1_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(content.as_bytes()))
    )
}

async fn read_document(path: &Path) -> MemoryBackendResult<Option<MemoryDocument>> {
    match fs::read_to_string(path).await {
        Ok(content) => {
            let version = content_version(&content);
            Ok(Some(MemoryDocument { content, version }))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(MemoryBackendError::other(error)),
    }
}

async fn write_document_atomically(path: &Path, content: &str) -> MemoryBackendResult<()> {
    let tmp_path = path.with_file_name(format!(
        "{}.tmp-{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("memory"),
        uuid::Uuid::new_v4()
    ));
    let mut file = fs::File::create(&tmp_path)
        .await
        .map_err(MemoryBackendError::other)?;
    file.write_all(content.as_bytes())
        .await
        .map_err(MemoryBackendError::other)?;
    file.sync_all().await.map_err(MemoryBackendError::other)?;
    fs::rename(&tmp_path, path)
        .await
        .map_err(MemoryBackendError::other)
}

#[async_trait::async_trait]
impl MemoryDocumentBackend for FsBackend {
    async fn read(
        &self,
        input: MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<MemoryDocument>> {
        throw_if_aborted(&input.signal)?;
        read_document(&self.document_path(&input.key)).await
    }

    async fn write(&self, input: MemoryDocumentWriteInput) -> MemoryBackendResult<MemoryDocument> {
        throw_if_aborted(&input.signal)?;
        let lock = self.key_lock(&input.key);
        let _guard = lock.lock().await;

        let document_path = self.document_path(&input.key);
        let current_version = read_document(&document_path).await?.map(|doc| doc.version);
        if current_version != input.expected_version {
            return Err(MemoryDocumentConflictError::new(input.key).into());
        }

        write_document_atomically(&document_path, &input.content).await?;
        Ok(MemoryDocument {
            version: content_version(&input.content),
            content: input.content,
        })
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
        let dir = tempfile::tempdir().unwrap();
        let backend = FsBackend::new(dir.path()).unwrap();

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
                key: "a".into(),
                signal: signal(),
                content: "first".into(),
                expected_version: None,
            })
            .await
            .unwrap();
        let second = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "second".into(),
                expected_version: Some(first.version.clone()),
            })
            .await
            .unwrap();

        assert_ne!(second.version, first.version);
        let read_back = backend
            .read(MemoryDocumentReadInput {
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap();
        assert_eq!(read_back, Some(second));
    }

    #[tokio::test]
    async fn rejects_stale_and_duplicate_create_writes() {
        let dir = tempfile::tempdir().unwrap();
        let backend = FsBackend::new(dir.path()).unwrap();
        backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "first".into(),
                expected_version: None,
            })
            .await
            .unwrap();

        let duplicate = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "duplicate".into(),
                expected_version: None,
            })
            .await;
        assert!(duplicate.unwrap_err().is_conflict());

        let stale = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "stale".into(),
                expected_version: Some("old".into()),
            })
            .await;
        assert!(stale.unwrap_err().is_conflict());
    }
}
