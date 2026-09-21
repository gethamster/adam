---
title: "File Memory"
description: "Configure the built-in file_memory() provider: a bounded, model-maintained document per scope with save and remove tools."
---

`file_memory()` from `adam_memory::file` is the memory provider built into
adam. It keeps one small document per resolved scope, recalls that document
before each turn and after compaction, and gives the model two tools to
maintain it. Use it when a short list of durable facts and preferences is
enough; use [your own provider](./overview#choose-a-provider) when you need
semantic retrieval or automatic capture.

`agent/memory/file.rs` declares the slot:

```rust
adam::memory!(MemoryDefinition {
    description: Some("Remember stable facts and preferences about the caller.".into()),
    namespace: None,
    provider: Arc::new(file_memory(FileMemoryOptions::default()).expect("valid options")),
    scope: by_principal_scope(),
    visibility: None,
});
```

eve provisions its equivalent (`eve add memory/file`) by creating a private
Vercel Blob store and wiring `EVE_MEMORY_BLOB_STORE_ID`/OIDC into the
project. adam has no Vercel dependency and no provisioning step for file
memory: pick a [storage backend](#storage-backends) explicitly, or rely on the
environment-based default described below.

## How it behaves

The provider implements recall and tools but no automatic capture. The model
decides when to call `save_memory` and `remove_memory`, qualified by the slot
name as `<slot>__save_memory` and `<slot>__remove_memory` (for example
`file__save_memory`). The slot `description` is prepended to both tool
descriptions.

Each saved entry receives a permanent numeric index that the model uses to
remove it later. The provider recalls the whole document as one message with a
stable ID, so an updated or emptied document replaces the earlier recalled copy
rather than accumulating beside it.

The provider rejects writes that exceed its limits instead of truncating or
evicting older entries:

| Limit            | Value                                            |
| ---------------- | ------------------------------------------------ |
| Recalled message | `max_characters`, default 4,000                  |
| One entry        | 2,048 UTF-8 bytes after whitespace normalization  |
| Stored document   | 65,536 bytes                                      |

`max_characters` caps the exact recalled message, including its heading and
removal guidance:

```rust
pub fn wide_recall_provider() -> adam_memory::file::FileMemoryProvider {
    file_memory(FileMemoryOptions {
        backend: None,
        max_characters: Some(8_000),
    })
    .expect("valid options")
}
```

Saving text identical to an existing entry is a no-op. Concurrent writes to the
same document use optimistic versioning and retry on conflict (up to 8 times
before the write fails).

## Storage backends

The document lives in a backend, not in the agent's sandbox filesystem. With no
`backend` option, `file_memory()` selects one lazily on first use
(`FileMemoryOptions::backend: None`), matching eve's own lazy `defaultFileMemoryBackend()`
but with a self-hosted selection order (plan decision: single static binary +
SQLite/object storage, no Vercel dependency):

| Environment                                                  | Backend                                                                                    |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `adam dev` (or `ADAM_DEV=1`/`EVE_DEV=1`)                       | Shared process-local in-memory storage                                                        |
| `ADAM_MEMORY_DATA_DIR` set (or an explicit data directory)      | Filesystem-rooted storage under that directory                                                |
| Every other environment                                        | Error asking for an explicit backend (`FileMemoryOptions::backend`, or the sqlite/object_store backend directly) |

eve additionally auto-selects Vercel Blob when deployed to Vercel with Blob
credentials configured. adam has no Vercel Blob backend; the self-hosted
equivalents are the filesystem backend below (adam's default outside
`adam dev`), the SQLite backend (for several `adam` processes sharing one
database), and the `object_store`-rooted backend (for S3, Cloudflare R2, or
Google Cloud Storage).

### In-memory

Pass a fresh in-memory backend for tests or throwaway environments. It loses
its contents when the backend instance or process is replaced:

```rust
pub fn test_backend_provider() -> adam_memory::file::FileMemoryProvider {
    file_memory(FileMemoryOptions {
        backend: Some(Arc::new(in_memory())),
        max_characters: None,
    })
    .expect("valid options")
}
```

### Filesystem

`adam-memory`'s self-hosted default outside `adam dev`: one file per scope key
under a data directory, typically under `.adam/`. Writes are content-hash
versioned and serialized per key through an in-process lock table, which is
sufficient for adam's single-process deploy target; a concurrent writer from
another OS process against the same file is not serialized — reach for the
SQLite backend when several `adam` processes share one memory store.

```rust
pub fn fs_backend_provider(data_dir: std::path::PathBuf) -> adam_memory::file::FileMemoryProvider {
    use adam_memory::file::backends::FsBackend;

    let backend = FsBackend::new(data_dir).expect("data directory is writable");
    file_memory(FileMemoryOptions {
        backend: Some(Arc::new(backend)),
        max_characters: None,
    })
    .expect("valid options")
}
```

### SQLite

`adam_memory::file::backends::sqlite::SqliteBackend::new(pool: sqlx::SqlitePool)` opens the
backend against a shared connection pool, creating its table
(`adam_memory_documents`) if absent. One row per scope key; the conditional
write is one atomic SQL statement, so concurrency is correct across processes
without any additional locking — reach for this backend when several `adam`
processes share one database.

### Object storage (S3, R2, GCS)

`adam_memory::file::backends::object_store_backend::ObjectStoreBackend::new(store: Arc<dyn object_store::ObjectStore>, prefix: Option<String>)`
wraps any store the [`object_store`](https://docs.rs/object_store) crate
supports — built with its `aws`/`gcp` features, this covers S3, Cloudflare R2
(via the S3-compatible builder with a custom endpoint), and Google Cloud
Storage — behind one conditional-write API. `prefix` defaults to
`adam/memory/file`; documents are stored privately under
`<prefix>/<percent-encoded scope key>/MEMORY.md`. This is the closest
self-hosted equivalent to eve's `vercelBlob()` backend (private,
deterministic-pathname, ETag-conditioned), without the Vercel dependency.

### Custom backend

Implement `MemoryDocumentBackend` from `adam_memory::file::backend` to keep the
document in another store:

```rust
pub struct KvBackend {
    store: std::sync::Mutex<std::collections::HashMap<String, MemoryDocument>>,
    next_version: std::sync::atomic::AtomicU64,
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
```

`write()` must return `MemoryDocumentConflictError` when `expected_version` no
longer matches the document's current version. An `expected_version` of `None`
means the document must not exist yet.

A backend changes only where the document is stored. It does not change file
memory's recall format or tools. When you need different retrieval, capture, or
tools, [build a memory provider](./custom-provider) instead.
