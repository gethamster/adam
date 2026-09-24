//! `object_store`-rooted document backend for S3, R2, and GCS.
//!
//! eve's equivalent (`public/memory/file/backends/vercel-blob.ts`) talks to Vercel Blob directly.
//! adam has no Vercel dependency, so this backend talks to any store the `object_store` crate
//! supports (built with the `aws`/`gcp` features: S3, Cloudflare R2 via the S3-compatible AWS
//! builder with a custom endpoint, and Google Cloud Storage) through one conditional-write API,
//! mirroring `vercelBlob`'s private, deterministic-pathname, ETag-conditioned design.

use std::sync::Arc;

use object_store::path::Path as ObjectPath;
use object_store::{
    Error as ObjectStoreError, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion,
};

use crate::file::backend::{
    MemoryBackendError, MemoryBackendResult, MemoryDocument, MemoryDocumentBackend,
    MemoryDocumentConflictError, MemoryDocumentReadInput, MemoryDocumentWriteInput,
    throw_if_aborted,
};

const DEFAULT_PREFIX: &str = "adam/memory/file";

/// An `object_store`-rooted [`MemoryDocumentBackend`].
pub struct ObjectStoreBackend {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ObjectStoreBackend {
    /// Wraps any [`ObjectStore`] (S3, R2, GCS, or a local/in-memory store for tests) as a bounded
    /// memory-file backend. `prefix` defaults to `adam/memory/file`, mirroring eve's
    /// `eve/memory/file` default in `vercelBlob`.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Option<String>) -> MemoryBackendResult<Self> {
        let prefix = normalize_prefix(prefix.as_deref().unwrap_or(DEFAULT_PREFIX))?;
        Ok(Self { store, prefix })
    }

    fn object_path(&self, key: &str) -> ObjectPath {
        ObjectPath::from(format!(
            "{}/{}/MEMORY.md",
            self.prefix,
            percent_encode_key(key)
        ))
    }
}

fn normalize_prefix(value: &str) -> MemoryBackendResult<String> {
    let prefix = value.trim_matches('/');
    if prefix.is_empty() {
        return Err(MemoryBackendError::message(
            "object_store memory prefix cannot be empty.",
        ));
    }
    Ok(prefix.to_string())
}

/// `encodeURIComponent`-equivalent for a scope key inside an object path segment: every byte
/// except the unreserved ASCII set is percent-encoded, so the key can never introduce an extra
/// path segment.
fn percent_encode_key(key: &str) -> String {
    let mut encoded = String::with_capacity(key.len());
    for byte in key.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(*byte as char);
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

#[async_trait::async_trait]
impl MemoryDocumentBackend for ObjectStoreBackend {
    async fn read(
        &self,
        input: MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<MemoryDocument>> {
        throw_if_aborted(&input.signal)?;
        let path = self.object_path(&input.key);
        match self.store.get(&path).await {
            Ok(result) => {
                let e_tag = result.meta.e_tag.clone();
                let bytes = result.bytes().await.map_err(MemoryBackendError::other)?;
                let content = String::from_utf8(bytes.to_vec()).map_err(|_| {
                    MemoryBackendError::InvalidDocument(
                        "object_store returned non-UTF-8 memory document content.".to_string(),
                    )
                })?;
                let version = e_tag.ok_or_else(|| {
                    MemoryBackendError::InvalidDocument(
                        "object_store returned a memory document without an ETag.".to_string(),
                    )
                })?;
                Ok(Some(MemoryDocument { content, version }))
            }
            Err(ObjectStoreError::NotFound { .. }) => Ok(None),
            Err(error) => Err(MemoryBackendError::other(error)),
        }
    }

    async fn write(&self, input: MemoryDocumentWriteInput) -> MemoryBackendResult<MemoryDocument> {
        throw_if_aborted(&input.signal)?;
        let path = self.object_path(&input.key);
        let mode = match &input.expected_version {
            None => PutMode::Create,
            Some(expected) => PutMode::Update(UpdateVersion {
                e_tag: Some(expected.clone()),
                version: None,
            }),
        };
        let payload =
            PutPayload::from_bytes(bytes::Bytes::from(input.content.clone().into_bytes()));
        let result = self
            .store
            .put_opts(
                &path,
                payload,
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(result) => {
                let version = result.e_tag.ok_or_else(|| {
                    MemoryBackendError::InvalidDocument(
                        "object_store did not return an ETag for the written memory document."
                            .to_string(),
                    )
                })?;
                Ok(MemoryDocument {
                    content: input.content,
                    version,
                })
            }
            Err(ObjectStoreError::AlreadyExists { .. } | ObjectStoreError::Precondition { .. }) => {
                Err(MemoryDocumentConflictError::new(input.key).into())
            }
            Err(error) => Err(MemoryBackendError::other(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn signal() -> adam_definitions::context::CancelToken {
        adam_definitions::context::CancelToken::new()
    }

    fn backend() -> ObjectStoreBackend {
        ObjectStoreBackend::new(Arc::new(InMemory::new()), None).unwrap()
    }

    /// Behavioral port of eve's "reads private uncached Markdown by stable pathname" and
    /// "creates and conditionally replaces deterministic private objects": adam has no Vercel
    /// Blob dependency (see this module's doc), so the exact Vercel Blob SDK call-shape
    /// assertions (`access: "private"`, `useCache: false`, `addRandomSuffix: false`,
    /// `oidcToken`/`storeId`/`token` passthrough) are not portable and are adapted; the read/
    /// conditional-replace/deterministic-pathname behavior they exist to prove is ported here
    /// against `object_store`'s equivalent conditional-write API.
    #[tokio::test]
    async fn reads_and_conditionally_replaces_isolated_documents() {
        let backend = backend();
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
        let read_back = backend
            .read(MemoryDocumentReadInput {
                key: "a".into(),
                signal: signal(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read_back.content, "first");
        assert_eq!(read_back.version, first.version);
        let second = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "second".into(),
                expected_version: Some(first.version.clone()),
            })
            .await
            .unwrap();
        assert_ne!(first.version, second.version);
    }

    /// Behavioral port of eve's "normalizes conditional and duplicate-create failures", adapted
    /// the same way as `reads_and_conditionally_replaces_isolated_documents` above (the
    /// `BlobPreconditionFailedError`/generic-"already exists" distinction eve normalizes doesn't
    /// apply here: `object_store`'s `PutMode` already reports both as one conflict kind).
    #[tokio::test]
    async fn rejects_stale_and_duplicate_create_writes() {
        let backend = backend();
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

    /// "rejects an empty object prefix"
    #[test]
    fn rejects_an_empty_object_prefix() {
        assert!(ObjectStoreBackend::new(Arc::new(InMemory::new()), Some("///".into())).is_err());
    }
}
