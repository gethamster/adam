//! Bounded memory files: storage seam, backends, format v1, and the file-backed provider
//! (`public/memory/file/*.ts`).

pub mod backend;
pub mod backends;
pub mod format;
pub mod provider;

pub use backend::{
    MemoryBackendError, MemoryBackendResult, MemoryDocument, MemoryDocumentBackend,
    MemoryDocumentConflictError, MemoryDocumentReadInput, MemoryDocumentWriteInput,
};
pub use backends::in_memory::in_memory;
pub use backends::lazy::lazy_backend;
pub use provider::{FileMemoryOptions, FileMemoryProvider, file_memory};
