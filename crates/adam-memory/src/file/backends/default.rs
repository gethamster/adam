//! Default backend selection (`public/memory/file/backends/default.ts`).
//!
//! eve selects private Vercel Blob storage on a Vercel deployment, a shared process-local backend
//! during `eve dev`, and otherwise requires an explicit backend. adam has no Vercel deployment
//! target, so the self-hosted equivalent (plan decision 5) is: a shared process-local backend
//! during `adam dev`, a filesystem backend rooted at a configured data directory otherwise, and a
//! required-explicit-backend error when neither applies. Selection is deferred and cached per
//! provider instance, exactly like eve's `lazyBackend` wrapping.

use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

use super::fs::FsBackend;
use super::in_memory::{InMemoryBackend, in_memory};
use super::lazy::{LazyBackend, lazy_backend};
use crate::file::backend::{MemoryBackendError, MemoryBackendResult, MemoryDocumentBackend};

/// `ADAM_DEV`/`EVE_DEV` flag recognized by [`DefaultFileMemoryBackendProbes::is_adam_dev_environment`] (`internal/application/dev-environment.ts`).
pub const ADAM_DEV_ENV_FLAG: &str = "ADAM_DEV";
const EVE_DEV_ENV_FLAG: &str = "EVE_DEV";
/// Data directory used by the filesystem fallback outside `adam dev`, when no explicit directory
/// is passed to [`default_file_memory_backend`].
pub const ADAM_MEMORY_DATA_DIR_ENV: &str = "ADAM_MEMORY_DATA_DIR";

/// Environment probes behind default backend selection, injectable for tests
/// (`DefaultFileMemoryBackendProbes` in eve).
pub trait DefaultFileMemoryBackendProbes: Send + Sync {
    fn is_adam_dev_environment(&self) -> bool;
    fn data_dir(&self) -> Option<PathBuf>;
}

#[allow(clippy::disallowed_methods)] // read once at process startup, not inside a workflow body
struct EnvironmentProbes;

impl DefaultFileMemoryBackendProbes for EnvironmentProbes {
    fn is_adam_dev_environment(&self) -> bool {
        flag_set(ADAM_DEV_ENV_FLAG) || flag_set(EVE_DEV_ENV_FLAG)
    }

    #[allow(clippy::disallowed_methods)]
    fn data_dir(&self) -> Option<PathBuf> {
        std::env::var(ADAM_MEMORY_DATA_DIR_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from)
    }
}

#[allow(clippy::disallowed_methods)]
fn flag_set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| value == "1")
}

/// One shared in-process backend reused across every provider instance during `adam dev`,
/// mirroring eve's single `DEVELOPMENT_BACKEND`.
static DEVELOPMENT_BACKEND: LazyLock<Arc<InMemoryBackend>> =
    LazyLock::new(|| Arc::new(in_memory()));

fn select_default_file_memory_backend(
    probes: &dyn DefaultFileMemoryBackendProbes,
    explicit_data_dir: Option<&PathBuf>,
) -> MemoryBackendResult<Box<dyn MemoryDocumentBackend>> {
    if probes.is_adam_dev_environment() {
        return Ok(Box::new(SharedBackend(Arc::clone(&DEVELOPMENT_BACKEND))));
    }
    let data_dir = explicit_data_dir.cloned().or_else(|| probes.data_dir());
    if let Some(data_dir) = data_dir {
        return Ok(Box::new(FsBackend::new(data_dir)?));
    }
    Err(MemoryBackendError::message(
        "fileMemory() requires an explicit backend outside adam dev. Pass a data directory \
         (ADAM_MEMORY_DATA_DIR, or FileMemoryOptions::backend), or configure the sqlite/object_store backend directly.",
    ))
}

/// Selects the default bounded memory-file backend for the current environment. Deferred and
/// cached on first use (`defaultFileMemoryBackend()` in eve).
pub fn default_file_memory_backend()
-> LazyBackend<impl Fn() -> MemoryBackendResult<Box<dyn MemoryDocumentBackend>>> {
    default_file_memory_backend_with_data_dir(None)
}

/// As [`default_file_memory_backend`], with an explicit filesystem data directory to use outside
/// `adam dev` instead of reading [`ADAM_MEMORY_DATA_DIR_ENV`].
pub fn default_file_memory_backend_with_data_dir(
    data_dir: Option<PathBuf>,
) -> LazyBackend<impl Fn() -> MemoryBackendResult<Box<dyn MemoryDocumentBackend>>> {
    lazy_backend(move || select_default_file_memory_backend(&EnvironmentProbes, data_dir.as_ref()))
}

/// A [`MemoryDocumentBackend`] wrapping a shared `Arc`, so every provider that resolves the dev
/// backend shares the same underlying store.
struct SharedBackend(Arc<InMemoryBackend>);

#[async_trait::async_trait]
impl MemoryDocumentBackend for SharedBackend {
    async fn read(
        &self,
        input: crate::file::backend::MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<crate::file::backend::MemoryDocument>> {
        self.0.read(input).await
    }
    async fn write(
        &self,
        input: crate::file::backend::MemoryDocumentWriteInput,
    ) -> MemoryBackendResult<crate::file::backend::MemoryDocument> {
        self.0.write(input).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file::backend::{MemoryDocumentReadInput, MemoryDocumentWriteInput};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct FakeProbes {
        dev: bool,
        data_dir: Option<PathBuf>,
    }
    impl DefaultFileMemoryBackendProbes for FakeProbes {
        fn is_adam_dev_environment(&self) -> bool {
            self.dev
        }
        fn data_dir(&self) -> Option<PathBuf> {
            self.data_dir.clone()
        }
    }

    fn signal() -> adam_definitions::context::CancelToken {
        adam_definitions::context::CancelToken::new()
    }

    #[tokio::test]
    async fn uses_shared_process_local_storage_during_adam_dev() {
        let probes = FakeProbes {
            dev: true,
            data_dir: None,
        };
        let backend = select_default_file_memory_backend(&probes, None).unwrap();
        let key = format!("mem_{}", uuid::Uuid::new_v4());
        backend
            .write(MemoryDocumentWriteInput {
                key: key.clone(),
                signal: signal(),
                content: "local".into(),
                expected_version: None,
            })
            .await
            .unwrap();
        let other_instance = select_default_file_memory_backend(&probes, None).unwrap();
        let document = other_instance
            .read(MemoryDocumentReadInput {
                key,
                signal: signal(),
            })
            .await
            .unwrap();
        assert_eq!(document.unwrap().content, "local");
    }

    #[tokio::test]
    async fn uses_a_filesystem_backend_rooted_at_the_data_directory_outside_dev() {
        let dir = tempfile::tempdir().unwrap();
        let probes = FakeProbes {
            dev: false,
            data_dir: Some(dir.path().to_path_buf()),
        };
        let backend = select_default_file_memory_backend(&probes, None).unwrap();
        backend
            .write(MemoryDocumentWriteInput {
                key: "mem_a".into(),
                signal: signal(),
                content: "on disk".into(),
                expected_version: None,
            })
            .await
            .unwrap();
        assert!(dir.path().read_dir().unwrap().next().is_some());
    }

    /// Probes whose answers can change after the provider is built.
    #[derive(Default)]
    struct SwitchableProbes {
        dev: AtomicBool,
        data_dir: std::sync::Mutex<Option<PathBuf>>,
        calls: AtomicUsize,
    }
    impl DefaultFileMemoryBackendProbes for SwitchableProbes {
        fn is_adam_dev_environment(&self) -> bool {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.dev.load(Ordering::SeqCst)
        }
        fn data_dir(&self) -> Option<PathBuf> {
            self.data_dir.lock().unwrap().clone()
        }
    }

    fn switchable_backend(
        probes: Arc<SwitchableProbes>,
    ) -> LazyBackend<impl Fn() -> MemoryBackendResult<Box<dyn MemoryDocumentBackend>>> {
        lazy_backend(move || select_default_file_memory_backend(&*probes, None))
    }

    fn read_input(key: &str) -> MemoryDocumentReadInput {
        MemoryDocumentReadInput {
            key: key.into(),
            signal: signal(),
        }
    }

    // eve: "caches the lazily selected backend for one provider"
    #[tokio::test]
    async fn caches_the_lazily_selected_backend_for_one_provider() {
        let probes = Arc::new(SwitchableProbes::default());
        probes.dev.store(true, Ordering::SeqCst);
        let backend = switchable_backend(probes.clone());
        let key = format!("mem_{}", uuid::Uuid::new_v4());
        backend
            .write(MemoryDocumentWriteInput {
                key: key.clone(),
                signal: signal(),
                content: "local".into(),
                expected_version: None,
            })
            .await
            .unwrap();
        // The environment changes after selection; the provider keeps its first backend.
        let dir = tempfile::tempdir().unwrap();
        probes.dev.store(false, Ordering::SeqCst);
        *probes.data_dir.lock().unwrap() = Some(dir.path().to_path_buf());
        let document = backend.read(read_input(&key)).await.unwrap();
        assert_eq!(document.unwrap().content, "local");
        assert!(dir.path().read_dir().unwrap().next().is_none());
    }

    // eve: "defers Vercel Blob selection until the first operation". adam has no Vercel target;
    // selection is deferred the same way, with the filesystem backend in Blob's place.
    #[tokio::test]
    async fn defers_backend_selection_until_the_first_operation() {
        let probes = Arc::new(SwitchableProbes::default());
        let backend = switchable_backend(probes.clone());
        assert_eq!(probes.calls.load(Ordering::SeqCst), 0);
        let dir = tempfile::tempdir().unwrap();
        *probes.data_dir.lock().unwrap() = Some(dir.path().to_path_buf());
        assert!(backend.read(read_input("mem_a")).await.unwrap().is_none());
        assert_eq!(probes.calls.load(Ordering::SeqCst), 1);
        backend
            .write(MemoryDocumentWriteInput {
                key: "mem_a".into(),
                signal: signal(),
                content: "on disk".into(),
                expected_version: None,
            })
            .await
            .unwrap();
        assert!(dir.path().read_dir().unwrap().next().is_some());
    }

    // eve: "requires an explicit backend outside Vercel and eve dev with NODE_ENV=%s". adam reads
    // no NODE_ENV, so one case covers every value.
    #[tokio::test]
    async fn requires_an_explicit_backend_outside_vercel_and_eve_dev() {
        let backend = switchable_backend(Arc::new(SwitchableProbes::default()));
        let error = match backend.read(read_input("mem_a")).await {
            Err(error) => error,
            Ok(_) => panic!("expected an error"),
        };
        assert!(format!("{error}").contains("requires an explicit backend outside adam dev"));
    }

    #[tokio::test]
    async fn requires_an_explicit_backend_outside_dev_without_a_data_directory() {
        let probes = FakeProbes {
            dev: false,
            data_dir: None,
        };
        let error = match select_default_file_memory_backend(&probes, None) {
            Err(error) => error,
            Ok(_) => panic!("expected an error"),
        };
        assert!(format!("{error}").contains("requires an explicit backend outside adam dev"));
    }
}
