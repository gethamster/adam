//! Storage seam for bounded memory files (`public/memory/file/backend.ts`).

use adam_definitions::context::CancelToken;

/// One versioned text document loaded from a memory backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryDocument {
    /// Complete UTF-8 document contents.
    pub content: String,
    /// Opaque backend version used for optimistic writes.
    pub version: String,
}

/// Input shared by document reads.
pub struct MemoryDocumentReadInput {
    /// Stable eve scope key for the authored memory slot.
    pub key: String,
    pub signal: CancelToken,
}

/// Input for a conditional document replacement.
pub struct MemoryDocumentWriteInput {
    pub key: String,
    pub signal: CancelToken,
    pub content: String,
    /// Version returned by [`MemoryDocumentBackend::read`], or `None` for create-only.
    pub expected_version: Option<String>,
}

/// Raised when a document changed between read and conditional write.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Memory document \"{key}\" changed before it could be updated.")]
pub struct MemoryDocumentConflictError {
    pub key: String,
}

impl MemoryDocumentConflictError {
    pub fn new(key: impl Into<String>) -> Self {
        Self { key: key.into() }
    }
}

/// Every failure a [`MemoryDocumentBackend`] operation can raise.
#[derive(Debug, thiserror::Error)]
pub enum MemoryBackendError {
    /// A conditional write lost the race; narrows across the provider boundary (`.is()` in eve).
    #[error(transparent)]
    Conflict(#[from] MemoryDocumentConflictError),
    /// The `signal` was already cancelled before the operation touched the store.
    #[error("memory backend operation was cancelled")]
    Cancelled,
    /// The backend returned a malformed document (invalid type, empty version, oversized).
    #[error("{0}")]
    InvalidDocument(String),
    #[error(transparent)]
    Other(#[from] adam_definitions::BoxError),
}

impl MemoryBackendError {
    pub fn is_conflict(&self) -> bool {
        matches!(self, MemoryBackendError::Conflict(_))
    }

    pub fn other(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        MemoryBackendError::Other(Box::new(error))
    }

    pub fn message(message: impl Into<String>) -> Self {
        MemoryBackendError::Other(message.into().into())
    }
}

pub type MemoryBackendResult<T> = Result<T, MemoryBackendError>;

/// Storage seam for one bounded memory file per eve scope key.
///
/// Implementations may map the key to a KV entry, blob object, database row, or another durable
/// store. Writes must reject stale `expected_version` values with
/// [`MemoryDocumentConflictError`].
#[async_trait::async_trait]
pub trait MemoryDocumentBackend: Send + Sync {
    async fn read(
        &self,
        input: MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<MemoryDocument>>;
    async fn write(&self, input: MemoryDocumentWriteInput) -> MemoryBackendResult<MemoryDocument>;
}

/// Checks `signal` before an operation touches the store (`signal.throwIfAborted()`).
pub(crate) fn throw_if_aborted(signal: &CancelToken) -> MemoryBackendResult<()> {
    if signal.is_cancelled() {
        return Err(MemoryBackendError::Cancelled);
    }
    Ok(())
}
